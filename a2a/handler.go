// Package a2a exposes synchronous, structured skills over A2A 1.0 HTTP+JSON.
// The caller owns authentication and transport. Handlers must be concurrency-safe.
package a2a

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

const (
	CardPath          = "/.well-known/agent-card.json"
	SendPath          = "/message:send"
	mediaType         = "application/a2a+json"
	errorInfoType     = "type.googleapis.com/google.rpc.ErrorInfo"
	resultLimitReason = "RESULT_LIMIT_EXCEEDED"
	resultLimitDomain = "kairosflux"
)

// ErrInvalidInput distinguishes invalid skill arguments from private backend errors.
var ErrInvalidInput = errors.New("invalid skill input")

// ErrResultLimit means the configured skill cannot return a complete result.
// Retrying the same selection on the same data will not fix it.
var ErrResultLimit = errors.New("a2a: skill result exceeds limit")

type errorInfo struct {
	Type   string `json:"@type"`
	Domain string `json:"domain"`
	Reason string `json:"reason"`
}

// Skill accepts one JSON object and returns a JSON-encodable result.
// Examples should document the skill-specific input fields.
type Skill struct {
	ID          string                                              `json:"id"`
	Name        string                                              `json:"name"`
	Description string                                              `json:"description"`
	Tags        []string                                            `json:"tags"`
	Examples    []string                                            `json:"examples,omitempty"`
	Run         func(context.Context, json.RawMessage) (any, error) `json:"-"`
}

// The wire fields are common to both directions. Incoming parts keep
// their original JSON until routing and validation have succeeded.
type message = wireMessage[part]

type wireMessage[P any] struct {
	ID        string `json:"messageId"`
	ContextID string `json:"contextId,omitempty"`
	TaskID    string `json:"taskId,omitempty"`
	Role      string `json:"role"`
	Parts     []P    `json:"parts"`
}

type part struct {
	MediaType string          `json:"mediaType,omitempty"`
	Data      json.RawMessage `json:"data,omitempty"`
	Text      *string         `json:"text,omitempty"`
	Raw       json.RawMessage `json:"raw,omitempty"`
	URL       json.RawMessage `json:"url,omitempty"`
}

type invocation struct {
	Input json.RawMessage `json:"input"`
	Skill string          `json:"skill"`
}

type dataPart struct {
	MediaType string `json:"mediaType"`
	Data      any    `json:"data"`
}

// Encode the envelope and its single structured part in one pass. Keep
// result encoding errors local until the entire response is available.
func encodeMessage(id, contextID, role string, data any) ([]byte, error) {
	msg := wireMessage[dataPart]{ID: id, ContextID: contextID, Role: role,
		Parts: []dataPart{{MediaType: "application/json", Data: data}}}
	return json.Marshal(struct {
		Message wireMessage[dataPart] `json:"message"`
	}{msg})
}

type request struct {
	Message       message `json:"message"`
	Configuration struct {
		Modes []string        `json:"acceptedOutputModes"`
		Push  json.RawMessage `json:"taskPushNotificationConfig"`
	} `json:"configuration"`
}

// NewHandler binds a fixed skill set. The advertised URL is supplied by the
// operator, never inferred from the incoming Host header.
func NewHandler(baseURL, name, description string, skills ...Skill) (http.Handler, error) {
	u, err := url.Parse(baseURL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || name == "" || description == "" || len(skills) == 0 {
		return nil, errors.New("invalid A2A agent configuration")
	}
	registry := make(map[string]Skill, len(skills))
	for _, s := range skills {
		if s.ID == "" || s.Name == "" || s.Description == "" || len(s.Tags) == 0 || s.Run == nil || registry[s.ID].Run != nil {
			return nil, fmt.Errorf("invalid or duplicate skill %q", s.ID)
		}
		registry[s.ID] = s
	}
	card, err := json.Marshal(map[string]any{
		"name": name, "description": description, "version": "0.1.0",
		"supportedInterfaces": []any{map[string]string{"url": strings.TrimRight(baseURL, "/"), "protocolBinding": "HTTP+JSON", "protocolVersion": "1.0"}},
		"capabilities":        struct{}{}, "defaultInputModes": []string{"application/json"}, "defaultOutputModes": []string{"application/json"}, "skills": skills,
	})
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+CardPath, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(card)
	})
	mux.HandleFunc("POST "+SendPath, func(w http.ResponseWriter, r *http.Request) {
		send(w, r, registry)
	})
	unsupported := func(w http.ResponseWriter, r *http.Request) {
		fail(w, 400, "UNSUPPORTED_OPERATION", "operation not supported")
	}
	mux.HandleFunc("POST /message:stream", unsupported)
	mux.HandleFunc("GET /extendedAgentCard", unsupported)
	return mux, nil
}

func send(w http.ResponseWriter, r *http.Request, skills map[string]Skill) {
	w.Header().Set("Cache-Control", "no-store")
	version := r.Header.Get("A2A-Version")
	if version == "" {
		version = r.URL.Query().Get("A2A-Version")
	}
	if version != "1.0" {
		fail(w, 400, "VERSION_NOT_SUPPORTED", "send A2A-Version: 1.0")
		return
	}
	typ, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || (typ != mediaType && typ != "application/json") {
		fail(w, 415, "", "expected application/a2a+json")
		return
	}
	var req request
	if err := decodeBody(w, r, &req); err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			fail(w, 413, "", "request exceeds 64 KiB")
		} else {
			fail(w, 400, "", "invalid JSON request")
		}
		return
	}
	msg := req.Message
	if msg.ID == "" || msg.Role != "ROLE_USER" || len(msg.Parts) != 1 {
		fail(w, 400, "", "expected a ROLE_USER message with messageId and one part")
		return
	}
	if msg.TaskID != "" {
		fail(w, 400, "UNSUPPORTED_OPERATION", "task continuation not supported")
		return
	}
	if len(req.Configuration.Push) > 0 {
		fail(w, 400, "PUSH_NOTIFICATION_NOT_SUPPORTED", "push not supported")
		return
	}
	p := msg.Parts[0]
	modes := req.Configuration.Modes
	if p.Text != nil || p.Raw != nil || p.URL != nil || (p.MediaType != "" && p.MediaType != "application/json") || (len(modes) > 0 && !slices.Contains(modes, "application/json")) {
		fail(w, 400, "CONTENT_TYPE_NOT_SUPPORTED", "skill requires application/json")
		return
	}
	// Skill selection is a KairosFlux convention inside the standard DataPart.
	var call invocation
	if json.Unmarshal(p.Data, &call) != nil || len(call.Input) == 0 || call.Input[0] != '{' {
		fail(w, 400, "", "expected data with skill and input object")
		return
	}
	skill, ok := skills[call.Skill]
	if !ok {
		fail(w, 400, "", "unknown skill")
		return
	}
	result, err := skill.Run(r.Context(), call.Input)
	if errors.Is(err, ErrBusy) {
		fail(w, http.StatusTooManyRequests, "", "skill busy")
		return
	}
	if errors.Is(err, ErrResultLimit) {
		fail(w, http.StatusUnprocessableEntity, resultLimitReason, "skill result exceeds limit")
		return
	}
	if errors.Is(err, ErrInvalidInput) {
		fail(w, 400, "", "invalid skill arguments; see agent card")
		return
	}
	if err != nil {
		fail(w, 500, "", "skill execution failed")
		return
	}
	if msg.ContextID == "" {
		msg.ContextID = rand.Text()
	}
	body, err := encodeMessage(rand.Text(), msg.ContextID, "ROLE_AGENT", result)
	if err != nil {
		fail(w, 500, "", "invalid skill result")
		return
	}
	w.Header().Set("Content-Type", mediaType)
	body = append(body, '\n')
	// net/http automatically sizes small buffered replies. A large page
	// can also advertise its exact length before the first write.
	if len(body) >= 2048 && w.Header().Get("Content-Encoding") == "" && w.Header().Get("Transfer-Encoding") == "" {
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	}
	_, _ = w.Write(body)
}

func fail(w http.ResponseWriter, code int, reason, detail string) {
	status := map[int]string{400: "INVALID_ARGUMENT", 413: "RESOURCE_EXHAUSTED", 415: "INVALID_ARGUMENT", 429: "RESOURCE_EXHAUSTED", 500: "INTERNAL"}[code]
	body := map[string]any{"code": code, "message": detail}
	if reason != "" {
		if reason != "CONTENT_TYPE_NOT_SUPPORTED" {
			status = "FAILED_PRECONDITION"
		}
		domain := "a2a-protocol.org"
		if reason == resultLimitReason {
			domain = resultLimitDomain
		}
		body["details"] = []errorInfo{{Type: errorInfoType, Domain: domain, Reason: reason}}
	}
	body["status"] = status
	w.Header().Set("Content-Type", mediaType)
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]any{"error": body})
}

func decodeBody(w http.ResponseWriter, r *http.Request, out *request) error {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil {
		return err
	}
	return json.Unmarshal(body, out)
}

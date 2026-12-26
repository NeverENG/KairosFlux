// Package quant supplies read-only research skills for the A2A adapter.
package quant

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/internal/aiplane"
)

// Reader needs only the two as-of operations, never a write credential.
type Reader interface {
	aiplane.AsOfReader
	aiplane.PrefixLister
}

// FactorEvidence reports linked experiments, not a recommendation or a verdict.
func FactorEvidence(reader Reader) a2a.Skill {
	return a2a.Skill{
		ID: "factor.evidence", Name: "Factor evidence",
		Description: "Read experiments linked to a factor. input: factor (string), asOfNanos (optional positive decimal string, defaults to now). Returns up to 32 links, ordered by fingerprint.",
		Tags:        []string{"quant", "evidence", "as-of"},
		Examples:    []string{`{"skill":"factor.evidence","input":{"factor":"momentum_20d"}}`},
		Run: func(ctx context.Context, raw json.RawMessage) (any, error) {
			var in struct {
				Factor string          `json:"factor"`
				AsOf   json.RawMessage `json:"asOfNanos"`
			}
			d := json.NewDecoder(bytes.NewReader(raw))
			d.DisallowUnknownFields()
			if d.Decode(&in) != nil || !validID(in.Factor) {
				return nil, a2a.ErrInvalidInput
			}
			cutoff := time.Now().UnixNano()
			if in.AsOf != nil {
				var value string
				if json.Unmarshal(in.AsOf, &value) != nil {
					return nil, a2a.ErrInvalidInput
				}
				n, err := strconv.ParseInt(value, 10, 64)
				if err != nil || n <= 0 || n > cutoff {
					return nil, a2a.ErrInvalidInput
				}
				cutoff = n
			}
			return describe(ctx, reader, in.Factor, cutoff)
		},
	}
}

func validID(s string) bool {
	return s != "" && len(s) <= 256 && strings.TrimSpace(s) == s && !strings.ContainsAny(s, ":\x00\r\n")
}

type report struct {
	Factor      string       `json:"factor"`
	AsOf        int64        `json:"asOfNanos,string"`
	Coverage    string       `json:"coverage"`
	LinkCount   int          `json:"linkCount"`
	Truncated   bool         `json:"truncated"`
	Experiments []experiment `json:"experiments"`
}

type experiment struct {
	Fingerprint string `json:"fingerprint"`
	Found       bool   `json:"found"`
	Hypothesis  string `json:"hypothesis,omitempty"`
	Level       string `json:"level,omitempty"`
	AsOf        string `json:"experimentAsOf,omitempty"`
}

func describe(ctx context.Context, r Reader, factor string, cutoff int64) (report, error) {
	out := report{Factor: factor, AsOf: cutoff, Coverage: "unknown", Experiments: []experiment{}}
	prefix := aiplane.FactorEvidencePrefix(factor)
	entries, err := r.ListPrefix(prefix, cutoff)
	if err != nil {
		return report{}, err
	}
	links := aiplane.LatestPerLogicalKey(entries)
	if len(links) == 0 {
		return out, nil
	}
	out.LinkCount = len(links)
	out.Coverage = "linked"
	if len(links) > 32 {
		links = links[:32]
		out.Truncated = true
		out.Coverage = "partial"
	}
	for _, link := range links {
		if err := ctx.Err(); err != nil {
			return report{}, err
		}
		var edge struct{ From, To string }
		if !link.HashOK || json.Unmarshal(link.Payload, &edge) != nil || edge.From != factor || !validID(edge.To) || prefix+edge.To != link.LogicalKey {
			return report{}, errors.New("invalid factor link")
		}
		rec, found, err := aiplane.LookupExperiment(r, edge.To, cutoff)
		if err != nil {
			return report{}, err
		}
		if found && rec.Fingerprint != edge.To {
			return report{}, errors.New("experiment fingerprint mismatch")
		}
		if !found {
			out.Coverage = "partial"
		}
		out.Experiments = append(out.Experiments, experiment{Fingerprint: edge.To, Found: found, Hypothesis: rec.HypothesisSummary, Level: rec.Level, AsOf: rec.AsOf})
	}
	return out, nil
}

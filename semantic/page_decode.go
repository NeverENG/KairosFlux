package semantic

import (
	"encoding/json"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

// The page writer emits compact JSON. Borrow strings from one immutable
// copy for unescaped pages. Escaped keys and legacy encodings stay with
// encoding/json. Both paths use the same semantic validators.
func plainJSONString(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == '"' || s[i] == '\\' || s[i] < ' ' {
			return false
		}
	}
	return utf8.ValidString(s)
}

func directoryTags(raw []byte) ([]string, error) {
	s := string(raw)
	if strings.HasPrefix(s, `["`) && strings.HasSuffix(s, `"]`) && len(s) >= 4 {
		tags := strings.SplitN(s[2:len(s)-2], `","`, 128)
		clean := true
		for _, tag := range tags {
			if !plainJSONString(tag) {
				clean = false
				break
			}
		}
		if clean {
			return tags, nil
		}
	}
	var tags []string
	if json.Unmarshal(raw, &tags) != nil {
		return nil, evidence.ErrEvidence
	}
	return tags, nil
}

func plainCounts(s string) map[string]int {
	if len(s) < 3 || s[0] != '{' || s[len(s)-1] != '}' {
		return nil
	}
	s = s[1 : len(s)-1]
	counts := make(map[string]int, min(pageCapacity, 1+strings.Count(s, `":`)))
	for {
		if len(s) < 4 || s[0] != '"' {
			return nil
		}
		key, tail, ok := strings.Cut(s[1:], `":`)
		if !ok || !plainJSONString(key) {
			return nil
		}
		digits, next, more := strings.Cut(tail, ",")
		if len(digits) == 0 || digits[0] < '1' || digits[0] > '9' {
			return nil
		}
		n, err := strconv.Atoi(digits)
		if err != nil {
			return nil
		}
		counts[key] = n
		if len(counts) > pageCapacity {
			return nil
		}
		if !more {
			return counts
		}
		s = next
	}
}

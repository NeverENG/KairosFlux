package evidence

import (
	"encoding/hex"
	"strings"
	"testing"
)

func TestCanonicalDigest(t *testing.T) {
	valid := strings.Repeat("0123456789abcdef", 4)
	if !digest(valid) || digest(valid[:63]) || digest(valid+"a") {
		t.Fatal("digest length")
	}
	// Preserve exact spelling accepted by the previous decode/encode check.
	for j := 0; j < len(valid); j++ {
		b := []byte(valid)
		for c := 0; c < 256; c++ {
			b[j] = byte(c)
			s := string(b)
			raw, err := hex.DecodeString(s)
			want := err == nil && hex.EncodeToString(raw) == s
			if digest(s) != want {
				t.Fatalf("position %d byte %x", j, c)
			}
		}
	}
}

package did

import (
	"strings"
	"testing"
)

func TestValid(t *testing.T) {
	t.Parallel()
	for s, want := range map[string]bool{
		"did:dimo:7f3c9a":       true,
		"did:dimo:org.fleet-1":  true,
		"did:web:relay.example": true,
		"did:erc721:137:0xbA5738a18d83D41847dfFbDC6101d37C69c9B0cF:42": true,

		"":                        false,
		"did:dimo:":               false,
		"dimo:7f3c9a":             false,
		"did:DIMO:7f3c9a":         false,
		"did:dimo:7f3c9a#signing": false,
		"did:dimo:7f3c9a/path":    false,
		"did:dimo:7f3c9a?x=1":     false,
		"did:dimo:a b":            false,
		"did:dimo:abc:":           false,
		"0x00112233445566778899aabbccddeeff00112233":        false,
		"legacy:0x00112233445566778899aabbccddeeff00112233": false,
		"did:dimo:" + strings.Repeat("a", MaxLen):           false,
	} {
		if got := Valid(s); got != want {
			t.Errorf("Valid(%q) = %v, want %v", s, got, want)
		}
	}
}

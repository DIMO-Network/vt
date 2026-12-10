package triggerstate

import (
	"testing"
)

func TestKey(t *testing.T) {
	did := "did:dimo:veh42"
	got := Key("abc-123-uuid", did)
	// triggerID kept as-is, DID's colons replaced.
	want := "abc-123-uuid.did_dimo_veh42"
	if got != want {
		t.Fatalf("Key = %q, want %q", got, want)
	}
}

func TestSanitize(t *testing.T) {
	cases := map[string]string{
		"plain":          "plain",
		"with:colons":    "with_colons",
		"spaces here":    "spaces_here",
		"wild*card":      "wild_card",
		"angle>brackets": "angle_brackets",
	}
	for in, want := range cases {
		if got := sanitize(in); got != want {
			t.Errorf("sanitize(%q) = %q, want %q", in, got, want)
		}
	}
}

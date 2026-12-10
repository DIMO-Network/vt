// Package did checks that a string has the form of a DID.
//
// vt names vehicles and webhook owners by their DIDs and never resolves one:
// the org host says what an owner may read of a vehicle. A DID here is
// therefore any DID in form, and one the org host does not know is simply
// never authorized.
package did

import "regexp"

// MaxLen bounds a DID vt will store. A DID becomes part of database keys and
// NATS KV keys, so it has to be bounded somewhere.
const MaxLen = 256

// syntax is a DID with no path, query or fragment and no percent-encoding:
// the same form din accepts as an event subject.
var syntax = regexp.MustCompile(`^did:[a-z0-9]+:[A-Za-z0-9._:-]*[A-Za-z0-9._-]$`)

// Valid reports whether s has the form of a DID and is at most MaxLen long.
func Valid(s string) bool {
	return len(s) <= MaxLen && syntax.MatchString(s)
}

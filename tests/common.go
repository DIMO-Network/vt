package tests

import (
	"crypto/rand"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
)

// RandomDID returns a new did:dimo DID, for a webhook owner or a vehicle.
func RandomDID(t *testing.T) string {
	t.Helper()
	id := make([]byte, 16)
	_, err := rand.Read(id)
	require.NoError(t, err)
	return "did:dimo:" + hex.EncodeToString(id)
}

package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"strings"
)

// MCPTokenPrefix starts every MCP token: an opaque bearer credential naming no signing key, held
// by the backend only as its SHA-256 (L1_SCOPE.md §3.4.16; L1 🔶21 2a; spec L1-M7-B21 D8).
const MCPTokenPrefix = "obs_mcp_" //nolint:gosec // G101: the public token prefix, not a credential

const (
	mcpTokenRandomBytes = 32
	mcpTokenBytes       = len(MCPTokenPrefix) + 43 // 32 bytes in unpadded base64url
)

// NewMCPToken returns a fresh token (obs_mcp_ + base64url of 32 crypto/rand bytes, no padding) and
// its SHA-256. The token is shown to the caller once and never stored (🔶21 2a; D8).
func NewMCPToken() (token string, sum [32]byte) {
	var b [mcpTokenRandomBytes]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never returns an error (spec L1-M7-B21 §7)
	token = MCPTokenPrefix + b64.EncodeToString(b[:])
	return token, sha256.Sum256([]byte(token))
}

// HashMCPToken returns sha256.Sum256([]byte(token)) and true when token is well-formed (51 bytes,
// the prefix, and RawURLEncoding.Strict decoding the rest to 32 bytes), else false (D8). Strict
// refuses non-zero trailing bits, so a token has exactly one spelling; the decoder's skipping of
// CR and LF only shortens the decoded bytes, which the length check refuses.
func HashMCPToken(token string) (sum [32]byte, ok bool) {
	if len(token) != mcpTokenBytes || !strings.HasPrefix(token, MCPTokenPrefix) {
		return sum, false
	}
	raw, err := b64.Strict().DecodeString(token[len(MCPTokenPrefix):])
	if err != nil || len(raw) != mcpTokenRandomBytes {
		return sum, false
	}
	return sha256.Sum256([]byte(token)), true
}

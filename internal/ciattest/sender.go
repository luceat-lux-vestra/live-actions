package ciattest

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gateixeira/live-actions/handlers"
)

const signatureDomain = "EP-CI-COMPLETION-HANDOFF-V1\n"

var senderDenied = errors.New("CI private sender unavailable")

type envelope struct {
	Schema    int                            `json:"schema"`
	Audience  string                         `json:"audience"`
	IssuedAt  string                         `json:"issued_at"`
	Candidate handlers.CICompletionCandidate `json:"candidate"`
	Signature string                         `json:"signature"`
}

// JSON.stringify parity: preserve Unicode including U+2028/U+2029 and HTML,
// while escaping quotes, backslashes and exact JSON control codes. Go's
// default JSON encoder differs for these characters; receiver reserializes.
func jsString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	const hex = "0123456789abcdef"
	for _, r := range s {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 32 {
				b.WriteString(`\u00`)
				b.WriteByte(hex[r>>4])
				b.WriteByte(hex[r&15])
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}
func canonicalEnvelope(e envelope) []byte {
	c := e.Candidate
	keys := []string{"tag", "repositoryId", "repository", "runId", "attempt", "workflowName", "head", "conclusion", "completedAt", "receivedAt", "validUntil", "url"}
	values := []string{c.Tag, c.RepositoryID, c.Repository, c.RunID, c.Attempt, c.WorkflowName, c.Head, c.Conclusion, c.CompletedAt, c.ReceivedAt, c.ValidUntil, c.URL}
	var b strings.Builder
	b.WriteString(signatureDomain + `{"schema":1,"audience":` + jsString(e.Audience) + `,"issued_at":` + jsString(e.IssuedAt) + `,"candidate":{`)
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(jsString(k))
		b.WriteByte(':')
		b.WriteString(jsString(values[i]))
	}
	b.WriteString("}}")
	return []byte(b.String())
}
func signedFrame(c handlers.CICompletionCandidate, audience string, activated, timeNow time.Time, key ed25519.PrivateKey, policy handlers.CICompletionClockPolicy) ([]byte, error) {
	if len(key) != ed25519.PrivateKeySize || !utf8.ValidString(c.WorkflowName) || timeNow.Before(activated) {
		return nil, senderDenied
	}
	completed, e1 := time.Parse(time.RFC3339Nano, c.CompletedAt)
	received, e2 := time.Parse(time.RFC3339Nano, c.ReceivedAt)
	expiry, e3 := time.Parse(time.RFC3339Nano, c.ValidUntil)
	if e1 != nil || e2 != nil || e3 != nil {
		return nil, senderDenied
	}
	wantExpiry, ok := handlers.CICompletionExpiry(completed, received, activated, timeNow, policy)
	if !ok || !expiry.Equal(wantExpiry) {
		return nil, senderDenied
	}
	e := envelope{1, audience, timeNow.UTC().Format("2006-01-02T15:04:05.000Z"), c, ""}
	e.Signature = base64.RawURLEncoding.EncodeToString(ed25519.Sign(key, canonicalEnvelope(e)))
	frame, err := json.Marshal(e)
	if err != nil || len(frame) > 8191 {
		return nil, senderDenied
	}
	return append(frame, '\n'), nil
}

// Both option loading and actual handoff require this fixed private socket
// name. The caller rechecks the filesystem at send time.
func privateSocketPath(path string) bool {
	return filepath.Base(path) == "ep-ci.sock" && privateParent(path)
}

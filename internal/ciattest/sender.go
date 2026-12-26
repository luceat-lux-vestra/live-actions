package ciattest

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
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
func signedFrame(c handlers.CICompletionCandidate, audience string, activated, timeNow time.Time, key ed25519.PrivateKey) ([]byte, error) {
	if len(key) != ed25519.PrivateKeySize || !utf8.ValidString(c.WorkflowName) || timeNow.Before(activated) {
		return nil, senderDenied
	}
	completed, e1 := time.Parse(time.RFC3339Nano, c.CompletedAt)
	received, e2 := time.Parse(time.RFC3339Nano, c.ReceivedAt)
	expiry, e3 := time.Parse(time.RFC3339Nano, c.ValidUntil)
	if e1 != nil || e2 != nil || e3 != nil || completed.Before(activated) || received.Before(completed) || received.After(timeNow) || !timeNow.Before(expiry) || !expiry.Equal(completed.Add(5*time.Minute)) {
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
func privateOwned(info os.FileInfo) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && int(st.Uid) == os.Getuid() && info.Mode().Perm()&0o077 == 0
}
func privateParent(path string) bool {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return false
	}
	dir := filepath.Dir(path)
	canonical, e := filepath.EvalSymlinks(dir)
	if e != nil || canonical != dir {
		return false
	}
	info, e := os.Lstat(dir)
	return e == nil && info.IsDir() && privateOwned(info)
}
func privateRead(path string, max int64) ([]byte, error) {
	if !privateParent(path) {
		return nil, senderDenied
	}
	fd, e := syscall.Open(path, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if e != nil {
		return nil, senderDenied
	}
	f := os.NewFile(uintptr(fd), "private-ci-input")
	defer f.Close()
	st, e := f.Stat()
	if e != nil || !st.Mode().IsRegular() || !privateOwned(st) || st.Size() > max {
		return nil, senderDenied
	}
	b, e := io.ReadAll(io.LimitReader(f, max+1))
	if e != nil || int64(len(b)) > max {
		return nil, senderDenied
	}
	return b, nil
}
func sendFrame(ctx context.Context, path string, frame []byte) error {
	deadline, ok := ctx.Deadline()
	if !ok || ctx.Err() != nil || len(frame) == 0 || len(frame) > 8192 || !privateParent(path) || filepath.Base(path) != "ep-ci.sock" {
		return senderDenied
	}
	st, e := os.Lstat(path)
	if e != nil || st.Mode()&os.ModeSocket == 0 || !privateOwned(st) {
		return senderDenied
	}
	conn, e := (&net.Dialer{}).DialContext(ctx, "unix", path)
	if e != nil {
		return senderDenied
	}
	defer conn.Close()
	u, ok := conn.(*net.UnixConn)
	if !ok {
		return senderDenied
	}
	if e = u.SetDeadline(deadline); e != nil {
		return senderDenied
	}
	stop := context.AfterFunc(ctx, func() { _ = u.Close() })
	defer stop()
	n, e := u.Write(frame)
	if e != nil || n != len(frame) || ctx.Err() != nil {
		return senderDenied
	}
	if e = u.CloseWrite(); e != nil {
		return senderDenied
	}
	b, e := io.ReadAll(io.LimitReader(u, 4097))
	if e != nil || len(b) > 4096 || ctx.Err() != nil {
		return senderDenied
	}
	var ack struct {
		Ok     bool `json:"ok"`
		Result struct {
			Status string `json:"status"`
		} `json:"result"`
	}
	if json.Unmarshal(b, &ack) != nil || !ack.Ok {
		return senderDenied
	}
	switch ack.Result.Status {
	case "claimed", "duplicate", "expired", "full", "membership_refused", "stale", "conflict":
		return nil
	default:
		return senderDenied
	}
}

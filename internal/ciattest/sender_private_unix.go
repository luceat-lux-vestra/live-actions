//go:build linux || (darwin && !ios)

package ciattest

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"syscall"
)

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
	if !ok || ctx.Err() != nil || len(frame) == 0 || len(frame) > 8192 || !privateSocketPath(path) {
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

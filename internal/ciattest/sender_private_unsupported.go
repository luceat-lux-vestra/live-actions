//go:build !linux && (!darwin || ios)

package ciattest

import "context"

// Optional private CI source activation is unsupported on this platform.
// Fail closed without reading credential files or attempting any network or
// local transport, while the portable native server remains usable.
func privateParent(string) bool                       { return false }
func privateRead(string, int64) ([]byte, error)       { return nil, senderDenied }
func sendFrame(context.Context, string, []byte) error { return senderDenied }

//go:build !linux && (!darwin || ios)

package ciattest

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestUnsupportedPrivateSourceFailsClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ep-ci.sock")
	require.NoError(t, os.WriteFile(path, []byte("{}"), 0600))
	require.False(t, privateParent(path))
	require.False(t, privateSocketPath(path))
	_, err := privateRead(path, 1024)
	require.ErrorIs(t, err, senderDenied)
	require.ErrorIs(t, sendFrame(context.Background(), path, []byte("{}")), senderDenied)
	_, err = LoadOptions(path, time.Now, nil)
	require.ErrorIs(t, err, senderDenied)
}

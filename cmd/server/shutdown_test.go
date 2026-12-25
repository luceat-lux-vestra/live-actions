package server

import (
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/require"
)

func TestGracefulShutdownWaitsForActualHTTPHandler(t *testing.T) {
	logger.InitLogger("error")
	in, release := make(chan struct{}), make(chan struct{})
	var admissionClosed atomic.Bool
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(in)
		<-release
		w.WriteHeader(http.StatusAccepted)
	})}
	listen, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listen.Close()
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(listen) }()
	defer srv.Close()
	clientDone := make(chan int, 1)
	go func() {
		resp, err := http.Get("http://" + listen.Addr().String())
		if err != nil {
			clientDone <- 0
			return
		}
		defer resp.Body.Close()
		clientDone <- resp.StatusCode
	}()
	select {
	case <-in:
	case <-time.After(time.Second):
		t.Fatal("request never reached handler")
	}
	gs := NewGracefulShutdown(srv, 3*time.Second, func() { admissionClosed.Store(true) })
	go gs.shutdown()
	require.Eventually(t, func() bool { return gs.IsShuttingDown() }, time.Second, time.Millisecond)
	require.True(t, admissionClosed.Load())
	require.True(t, gs.IsShuttingDown()) // observation is non-consuming
	done := make(chan struct{})
	go func() { gs.Wait(); close(done) }()
	select {
	case <-done:
		t.Fatal("shutdown completion signalled while request was in progress")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	require.Equal(t, http.StatusAccepted, <-clientDone)
	select {
	case err := <-serveDone:
		require.True(t, errors.Is(err, http.ErrServerClosed))
	case <-time.After(time.Second):
		t.Fatal("listener did not stop")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("shutdown completion not signalled")
	}
}

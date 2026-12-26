package server

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gateixeira/live-actions/pkg/logger"
	"go.uber.org/zap"
)

// GracefulShutdown separates the admission-close boundary from completed
// HTTP shutdown. Workers can be stopped only after the latter.
type GracefulShutdown struct {
	server  *http.Server
	timeout time.Duration
	before  func()
	started chan struct{}
	done    chan struct{}
	once    sync.Once
}

func NewGracefulShutdown(server *http.Server, timeout time.Duration, closeAdmission func()) *GracefulShutdown {
	return &GracefulShutdown{
		server: server, timeout: timeout, before: closeAdmission,
		started: make(chan struct{}), done: make(chan struct{}),
	}
}

// Start installs the signal watcher synchronously, then waits in a goroutine.
func (gs *GracefulShutdown) Start() {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT)
	go func() {
		defer signal.Stop(sigChan)
		select {
		case sig := <-sigChan:
			logger.Logger.Info("Received shutdown signal", zap.String("signal", sig.String()))
			gs.shutdown()
		case <-gs.done:
		}
	}()
}

func (gs *GracefulShutdown) shutdown() {
	gs.once.Do(func() {
		defer close(gs.done)
		if gs.before != nil {
			gs.before()
		}
		close(gs.started)
		ctx, cancel := context.WithTimeout(context.Background(), gs.timeout)
		defer cancel()
		logger.Logger.Info("Starting graceful shutdown", zap.Duration("timeout", gs.timeout))
		if err := gs.server.Shutdown(ctx); err != nil {
			logger.Logger.Error("Graceful HTTP shutdown deadline reached", zap.Error(err))
			// Close active connections, including SSE, so callers see that
			// the connection ended; ingress reservations are drained before
			// the ordering worker is stopped and the database is closed.
			if err := gs.server.Close(); err != nil {
				logger.Logger.Error("HTTP close failed", zap.Error(err))
			}
		} else {
			logger.Logger.Info("Server gracefully stopped")
		}
	})
}

// Wait blocks until HTTP shutdown has completed, not merely begun.
func (gs *GracefulShutdown) Wait() { <-gs.done }

// ShutdownStarted closes after admission is closed, before HTTP drain begins.
// Long-lived dashboard streams can use it to exit without canceling ordinary
// requests that still need to finish.
func (gs *GracefulShutdown) ShutdownStarted() <-chan struct{} { return gs.started }

func (gs *GracefulShutdown) IsShuttingDown() bool {
	select {
	case <-gs.started:
		return true
	default:
		return false
	}
}

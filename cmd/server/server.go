package server

import (
	"context"
	"embed"
	"errors"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gateixeira/live-actions/handlers"
	"github.com/gateixeira/live-actions/internal/ciattest"
	"github.com/gateixeira/live-actions/internal/config"
	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/internal/middleware"
	"github.com/gateixeira/live-actions/internal/services"
	"github.com/gateixeira/live-actions/internal/services/ghws"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	pkgmetrics "github.com/gateixeira/live-actions/pkg/metrics"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

// ingestAdapter bridges the *handlers.WebhookHandler.Ingest signature into
// the ghws.Ingester interface so the ghws package has no compile-time
// dependency on the handlers package.
type ingestAdapter struct{ h *handlers.WebhookHandler }

func (a ingestAdapter) Ingest(ctx context.Context, eventType, deliveryID string, body []byte) ghws.IngestResult {
	r := a.h.Ingest(ctx, eventType, deliveryID, body)
	return ghws.IngestResult{Status: r.Status, Message: r.Message, QueueFull: r.QueueFull}
}

// reconciliationNotifier is invoked only after a repaired run/job has committed.
// It signals the same coalesced current-count refresh used by webhook writes;
// it does not sample or append history itself.
func reconciliationNotifier(refreshCounts func(), notify func(models.WorkflowUpdateEvent)) func(models.WorkflowUpdateEvent) {
	return func(update models.WorkflowUpdateEvent) {
		refreshCounts()
		notify(update)
	}
}

// SetupAndRun configures the router and starts the server
func SetupAndRun(staticFS embed.FS) {
	cfg, err := config.NewConfig()
	if err != nil {
		logger.InitLogger("error")
		logger.Logger.Fatal("Failed to load configuration", zap.Error(err))
	}

	logger.InitLogger(cfg.Vars.LogLevel)
	defer logger.SyncLogger()

	if cfg.IsProduction() {
		gin.SetMode(gin.ReleaseMode)
	}

	classifier, err := models.LoadReviewClassifier(cfg.Vars.ReviewActivityRulesFile)
	if err != nil {
		logger.Logger.Fatal("Invalid review activity rules", zap.Error(err))
	}

	// Reserve an explicitly configured listener before opening/migrating the
	// database. A bind failure must not migrate data, retry on another address,
	// or fall back to the historical wildcard. Reuse the same socket to avoid
	// a check-then-bind race. Unset BIND_ADDRESS keeps the previous lifecycle.
	var listener net.Listener
	if cfg.Vars.BindAddress != "" {
		listener, err = net.Listen("tcp", cfg.GetListenAddress())
		if err != nil {
			logger.Logger.Fatal("Failed to bind explicit listen address", zap.Error(err))
		}
		defer func() { _ = listener.Close() }()
	}

	// Ensure data directory exists for SQLite
	dbPath := cfg.GetDatabasePath()
	if dir := filepath.Dir(dbPath); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0700); err != nil {
			logger.Logger.Error("Failed to create data directory", zap.String("dir", dir), zap.Error(err))
		}
	}

	writeDB, readDB, err := database.InitDB(dbPath)
	if err != nil {
		logger.Logger.Error("Failed to initialize database", zap.Error(err))
		os.Exit(1)
	}

	defer func() {
		if err := writeDB.Close(); err != nil {
			logger.Logger.Error("Failed to close database write connection", zap.Error(err))
		}
		if err := readDB.Close(); err != nil {
			logger.Logger.Error("Failed to close database read connection", zap.Error(err))
		}
	}()

	db := database.NewDBWrapper(writeDB, readDB)
	defer db.StopExternalQueries()

	ctx := context.Background()

	cleanupService := services.NewCleanupService(cfg, db, ctx)
	metricsService := services.NewMetricsUpdateService(db, 2*time.Second, ctx, handlers.SendMetricsUpdate)

	handlers.InitSSEHandler()
	sseHandler := handlers.GetSSEHandler()
	requestCountRefresh := func() {
		// Without a connected viewer the periodic sample is sufficient.
		if sseHandler.SubscriberCount() > 0 {
			metricsService.RequestCountRefresh()
		}
	}
	var webhookHandler *handlers.WebhookHandler
	if privateCIConfig := os.Getenv("CI_COMPLETION_CONFIG_FILE"); privateCIConfig != "" {
		options, ciErr := ciattest.LoadOptions(privateCIConfig, time.Now, func(ok bool) {
			logger.Logger.Info("CI completion no-send provider attestation result", zap.Bool("proved", ok))
		})
		if ciErr == nil {
			webhookHandler, ciErr = handlers.NewWebhookHandlerWithCICompletion(cfg, db, classifier, requestCountRefresh, options)
		}
		if ciErr != nil {
			logger.Logger.Warn("CI completion prerequisites refused; native ingestion remains enabled")
		}
	}
	if webhookHandler == nil {
		webhookHandler = handlers.NewWebhookHandlerWithCountRefresh(cfg, db, classifier, requestCountRefresh)
	}
	apiHandler := handlers.NewAPIHandler(cfg, db)
	metricsHandler := handlers.NewMetricsHandler()

	reconcileCtx, stopReconcile := context.WithCancel(ctx)
	defer stopReconcile()
	var reconcileWG sync.WaitGroup
	if cfg.Vars.RunReconciliationToken != "" {
		reconciler, err := services.NewRunReconciler(
			db, cfg.Vars.GitHubHost, cfg.Vars.RunReconciliationToken,
			time.Duration(cfg.Vars.RunReconciliationIntervalMinutes)*time.Minute,
			time.Duration(cfg.Vars.RunReconciliationMinAgeMinutes)*time.Minute,
			reconciliationNotifier(requestCountRefresh, handlers.SendWorkflowUpdate),
		)
		if err != nil {
			logger.Logger.Fatal("Invalid workflow run reconciliation configuration", zap.Error(err))
		}
		if cfg.Vars.ExternalCheckReconciliationEnabled {
			if err := reconciler.EnableExternalCheckVerification(db, handlers.SendExternalChecksUpdate); err != nil {
				logger.Logger.Fatal("Invalid external check verification configuration", zap.Error(err))
			}
		}
		if cfg.Vars.ExternalCurrentPRGraphQLEnabled {
			store, ok := db.(services.CurrentPRStore)
			if !ok {
				logger.Logger.Fatal("Current PR inventory store unavailable")
			}
			configured := append([]string{cfg.Vars.GitHubRepo}, strings.Split(cfg.Vars.GitHubRepos, ",")...)
			projection, err := services.NewCurrentPRProjection(store, configured, time.Now, cfg.GetExternalCheckVerificationFreshness(), cfg.GetExternalCheckStaleThreshold())
			if err != nil {
				logger.Logger.Fatal("Invalid current PR projection configuration", zap.Error(err))
			}
			if err := reconciler.EnableCurrentPRProjection(projection); err != nil {
				logger.Logger.Fatal("Invalid current PR GraphQL enablement", zap.Error(err))
			}
			apiHandler.SetCurrentPRProjection(projection)
		}
		reconcileWG.Add(1)
		go func() {
			defer reconcileWG.Done()
			reconciler.Run(reconcileCtx)
		}()
	}

	// Register dynamic Prometheus collectors now that pools and services exist.
	pmReg := pkgmetrics.GetRegistry()
	pmReg.RegisterDBStats("write", writeDB)
	pmReg.RegisterDBStats("read", readDB)
	if os := webhookHandler.OrderingService(); os != nil {
		pmReg.IngestQueueCapacity.Set(float64(os.IngestQueueCap()))
		pmReg.RegisterIngestQueueDepth(func() float64 {
			return float64(os.IngestQueueLen())
		})
	}
	if err := pmReg.RegisterWebhookAdmissionUsage(func(ctx context.Context) (pkgmetrics.WebhookAdmissionSample, error) {
		diagnostic, err := db.WebhookAdmissionDiagnostics(ctx)
		if err != nil {
			return pkgmetrics.WebhookAdmissionSample{}, err
		}
		usage := diagnostic.Usage
		sample := pkgmetrics.WebhookAdmissionSample{
			PendingRows: usage.PendingRows, PendingPayloadBytes: usage.PendingPayloadBytes,
			FailedRows: usage.FailedRows, FailedPayloadBytes: usage.FailedPayloadBytes,
			ManagedFailedPayloadBytes:     usage.ManagedFailedPayloadBytes,
			LegacyFailedPayloadBytes:      usage.LegacyFailedPayloadBytes(),
			ManagedFailedPayloadByteLimit: usage.ManagedFailedPayloadByteLimit,
		}
		for _, f := range diagnostic.Failures {
			sample.Failures = append(sample.Failures, pkgmetrics.WebhookFailureSample{Reason: f.Reason, Disposition: f.Disposition, Rows: f.Rows})
		}
		return sample, nil
	}); err != nil {
		logger.Logger.Fatal("Failed to register durable webhook admission metrics", zap.Error(err))
	}
	pmReg.RegisterSSESubscribers(func() float64 {
		return float64(sseHandler.SubscriberCount())
	})

	r := gin.New()

	r.Use(middleware.ErrorHandler())
	r.Use(middleware.RequestLogger())
	r.Use(middleware.SecurityLogger())
	r.Use(middleware.SecurityHeaders(cfg))
	r.Use(middleware.InputValidator())

	// Serve static assets from embedded FS
	distFS, err := fs.Sub(staticFS, "frontend/dist")
	if err != nil {
		logger.Logger.Fatal("Failed to load embedded frontend/dist", zap.Error(err))
	}
	assetsFS, err := fs.Sub(staticFS, "frontend/dist/assets")
	if err != nil {
		logger.Logger.Fatal("Failed to load embedded frontend/dist/assets", zap.Error(err))
	}
	r.StaticFS("/static", http.FS(distFS))
	r.StaticFS("/assets", http.FS(assetsFS))

	// Create HTTP server
	srv := &http.Server{
		Addr:         cfg.GetListenAddress(),
		Handler:      r,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Setup graceful shutdown
	gracefulShutdown := NewGracefulShutdown(srv, 30*time.Second, webhookHandler.CloseAdmission)

	// Routes
	r.POST("/webhook", handlers.ValidateGitHubWebhook(cfg), webhookHandler.Handle())
	r.GET("/api/csrf", apiHandler.GetCSRFToken())
	r.GET("/api/workflow-runs", handlers.ValidateOrigin(), apiHandler.GetWorkflowRuns())
	r.GET("/api/external-checks", handlers.ValidateOrigin(), apiHandler.ListCheckRunStates())
	r.GET("/api/review-activity/summary", handlers.ValidateOrigin(), apiHandler.GetReviewActivitySummary())
	r.GET("/api/commit-statuses/summary", handlers.ValidateOrigin(), apiHandler.GetCommitStatusSummary())
	r.GET("/api/review-activity", handlers.ValidateOrigin(), apiHandler.ListReviewActivity())
	r.GET("/api/commit-statuses", handlers.ValidateOrigin(), apiHandler.ListCommitStatusStates())
	r.GET("/api/external-checks/summary", handlers.ValidateOrigin(), apiHandler.GetExternalCheckSummary())
	r.GET("/api/external-checks/current-prs", handlers.ValidateOrigin(), apiHandler.GetCurrentPRSummary())
	r.GET("/api/external-checks/history", handlers.ValidateOrigin(), apiHandler.GetExternalCheckHistory())
	r.GET("/api/external-checks/options", handlers.ValidateOrigin(), apiHandler.GetCheckRunOptions())
	r.GET("/api/external-checks/:repository_id/:check_run_id", handlers.ValidateOrigin(), apiHandler.GetCheckRunState())
	r.GET("/api/external-checks/:repository_id/:check_run_id/verification", handlers.ValidateOrigin(), apiHandler.GetExternalCheckVerification())
	r.GET("/api/workflow-jobs/:run_id", handlers.ValidateOrigin(), apiHandler.GetWorkflowJobsByRunID())
	r.GET("/api/metrics/query_range", handlers.ValidateOrigin(), apiHandler.GetCurrentMetrics())
	r.GET("/api/analytics/failures", handlers.ValidateOrigin(), apiHandler.GetFailureAnalytics())
	r.GET("/api/analytics/labels", handlers.ValidateOrigin(), apiHandler.GetLabelDemand())
	r.GET("/api/repositories", handlers.ValidateOrigin(), apiHandler.GetRepositories())
	r.GET("/events", handlers.ValidateSSEOrigin(), sseHandler.HandleSSEUntil(gracefulShutdown.ShutdownStarted(), metricsService.RequestCountRefresh))
	r.GET("/metrics", metricsHandler.Metrics())
	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	r.GET("/readyz", handlers.ReadyzHandler(writeDB, readDB, webhookHandler.OrderingService()))

	// Serve the React SPA for all other routes
	indexHTML, err := fs.ReadFile(staticFS, "frontend/dist/index.html")
	if err != nil {
		logger.Logger.Fatal("Failed to load embedded index.html", zap.Error(err))
	}
	r.NoRoute(spaFallbackHandler(indexHTML))

	go cleanupService.Start()
	go metricsService.Start()
	gracefulShutdown.Start()

	// Optional: open a WebSocket relay subscription so deliveries can flow
	// without a publicly reachable HTTP endpoint.
	var (
		wsCancel context.CancelFunc
		wsDone   = make(chan struct{})
	)
	if cfg.Vars.WebhookTransport == "websocket" {
		subscriberConfigs := websocketSubscriberConfigs(cfg.Vars)
		subscribers := make([]*ghws.Subscriber, 0, len(subscriberConfigs))
		for _, subscriberConfig := range subscriberConfigs {
			sub, err := ghws.NewSubscriber(subscriberConfig, ingestAdapter{h: webhookHandler})
			if err != nil {
				logger.Logger.Fatal("Invalid WebSocket subscriber config", zap.String("repo", subscriberConfig.Repo), zap.Error(err))
			}
			subscribers = append(subscribers, sub)
		}

		var wsCtx context.Context
		wsCtx, wsCancel = context.WithCancel(context.Background())
		var wsWG sync.WaitGroup
		for _, sub := range subscribers {
			wsWG.Add(1)
			go func(sub *ghws.Subscriber) {
				defer wsWG.Done()
				if err := sub.Run(wsCtx); err != nil && !errors.Is(err, context.Canceled) {
					logger.Logger.Error("WebSocket subscriber exited with error", zap.Error(err))
				}
			}(sub)
		}
		go func() {
			wsWG.Wait()
			close(wsDone)
		}()
		logger.Logger.Info("WebSocket transport enabled",
			zap.Int("subscription_count", len(subscriberConfigs)),
			zap.String("repo", cfg.Vars.GitHubRepo),
			zap.String("org", cfg.Vars.GitHubOrg),
			zap.String("enterprise", cfg.Vars.GitHubEnterprise),
			zap.String("events", cfg.Vars.GitHubEvents))
	} else {
		close(wsDone)
	}

	listenAddress := srv.Addr
	if listener != nil {
		listenAddress = listener.Addr().String()
	}
	logger.Logger.Info("Starting server",
		zap.String("port", cfg.Vars.Port),
		zap.String("listen_address", listenAddress),
		zap.String("environment", cfg.Vars.Environment),
		zap.Bool("tls_enabled", cfg.Vars.TLSEnabled),
		zap.Int("data_retention_days", cfg.Vars.DataRetentionDays),
		zap.Int("cleanup_interval_hours", cfg.Vars.CleanupIntervalHours),
		zap.String("log_level", cfg.Vars.LogLevel),
	)

	// Start server
	if listener != nil {
		err = srv.Serve(listener)
	} else {
		err = srv.ListenAndServe()
	}
	if err != nil && err != http.ErrServerClosed {
		logger.Logger.Error("Failed to start server", zap.Error(err))
		os.Exit(1)
	}

	// Wait for graceful shutdown
	gracefulShutdown.Wait()

	// Stop services
	if wsCancel != nil {
		wsCancel()
		<-wsDone
	}
	stopReconcile()
	reconcileWG.Wait()
	webhookHandler.Shutdown()
	cleanupService.Stop()
	metricsService.Stop()

	logger.Logger.Info("Server shutdown complete")
}

func spaFallbackHandler(indexHTML []byte) gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request.Method != http.MethodGet && c.Request.Method != http.MethodHead {
			c.JSON(http.StatusNotFound, gin.H{"error": "route not found"})
			return
		}

		c.Data(http.StatusOK, "text/html; charset=utf-8", indexHTML)
	}
}

// splitEvents parses a comma-separated GITHUB_EVENTS value into a slice
// suitable for ghws.Config. Whitespace is trimmed and empty entries are
// dropped so trailing/duplicate commas are forgiving.
func splitEvents(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func websocketSubscriberConfigs(vars config.Vars) []ghws.Config {
	base := ghws.Config{
		Token:  vars.GitHubToken,
		Host:   vars.GitHubHost,
		Events: splitEvents(vars.GitHubEvents),
		Secret: vars.WebhookSecret,
	}

	if vars.GitHubRepos != "" {
		repos := strings.Split(vars.GitHubRepos, ",")
		configs := make([]ghws.Config, 0, len(repos))
		for _, repo := range repos {
			repoConfig := base
			repoConfig.Repo = strings.TrimSpace(repo)
			configs = append(configs, repoConfig)
		}
		return configs
	}

	if vars.GitHubRepo != "" {
		base.Repo = vars.GitHubRepo
		return []ghws.Config{base}
	}

	base.Org = vars.GitHubOrg
	base.Enterprise = vars.GitHubEnterprise
	return []ghws.Config{base}
}

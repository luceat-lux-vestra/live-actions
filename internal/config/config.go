package config

import (
	"fmt"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"
)

const defaultExternalCheckStaleHours = 24

type Vars struct {
	ReviewActivityRulesFile string
	ExternalCheckStaleHours int
	WebhookSecret           string
	Port                    string
	BindAddress             string // empty means legacy wildcard listening; explicit values are validated IP literals
	DatabasePath            string
	LogLevel                string
	TLSEnabled              bool
	Environment             string
	DataRetentionDays       int
	CleanupIntervalHours    int
	StaleJobThresholdHours  int

	// RunReconciliationToken authorizes read-only Actions API requests; empty disables reconciliation.
	// RunReconciliationIntervalMinutes sets the sweep interval.
	// RunReconciliationMinAgeMinutes sets the minimum age for eligible runs.
	RunReconciliationToken             string
	RunReconciliationIntervalMinutes   int
	RunReconciliationMinAgeMinutes     int
	ExternalCheckReconciliationEnabled bool
	ExternalCurrentPRGraphQLEnabled    bool

	// WebhookTransport selects how GitHub deliveries reach this server.
	// "http"      (default): the server only listens on POST /webhook and
	//                        relies on GitHub being able to reach it.
	// "websocket":           additionally opens a long-lived WebSocket
	//                        relay (see internal/services/ghws). The HTTP
	//                        endpoint stays registered either way.
	WebhookTransport string
	GitHubToken      string
	GitHubHost       string
	GitHubRepo       string // owner/repo
	GitHubRepos      string // comma-separated owner/repo list
	GitHubOrg        string
	GitHubEnterprise string // enterprise slug
	GitHubEvents     string // comma-separated list, default "workflow_job,workflow_run"
}

type Config struct {
	Vars Vars
}

// NewConfig creates and initializes a new application config.
func NewConfig() (*Config, error) {
	bindAddress, port, err := getBindConfiguration()
	if err != nil {
		return nil, err
	}
	dataRetentionDays, err := getPositiveDurationEnvOrDefault("DATA_RETENTION_DAYS", 30, 24*time.Hour)
	if err != nil {
		return nil, err
	}
	cleanupIntervalHours, err := getPositiveDurationEnvOrDefault("CLEANUP_INTERVAL_HOURS", 24, time.Hour)
	if err != nil {
		return nil, err
	}
	staleJobThresholdHours, err := getPositiveDurationEnvOrDefault("STALE_JOB_THRESHOLD_HOURS", 24, time.Hour)
	if err != nil {
		return nil, err
	}

	externalCheckStaleHours, err := getPositiveDurationEnvOrDefault("EXTERNAL_CHECK_STALE_HOURS", defaultExternalCheckStaleHours, time.Hour)
	if err != nil {
		return nil, err
	}

	// Reconciliation is optional; an inactive feature must not prevent
	// webhook-only startup because of unused interval settings.
	runReconciliationToken := os.Getenv("RUN_RECONCILIATION_TOKEN")
	externalCheckReconciliation, err := strconv.ParseBool(getEnvOrDefault("EXTERNAL_CHECK_RECONCILIATION_ENABLED", "false"))
	if err != nil {
		return nil, fmt.Errorf("EXTERNAL_CHECK_RECONCILIATION_ENABLED must be boolean")
	}
	if externalCheckReconciliation && runReconciliationToken == "" {
		return nil, fmt.Errorf("external check verification requires an explicitly configured read-only reconciliation token with Checks and Pull requests read access")
	}
	externalCurrentPR, err := strconv.ParseBool(getEnvOrDefault("EXTERNAL_CURRENT_PR_GRAPHQL_ENABLED", "false"))
	if err != nil {
		return nil, fmt.Errorf("EXTERNAL_CURRENT_PR_GRAPHQL_ENABLED must be boolean")
	}
	if externalCurrentPR && (!externalCheckReconciliation || getEnvOrDefault("GITHUB_HOST", "github.com") != "github.com") {
		return nil, fmt.Errorf("current PR GraphQL requires explicit public-GitHub external reconciliation")
	}

	runReconciliationInterval, runReconciliationMinAge := 15, 60
	if runReconciliationToken != "" {
		runReconciliationInterval, err = getPositiveDurationEnvOrDefault("RUN_RECONCILIATION_INTERVAL_MINUTES", 15, time.Minute)
		if err != nil {
			return nil, err
		}
		if externalCheckReconciliation && int64(runReconciliationInterval) > int64((1<<63-1)/(2*time.Minute)) {
			return nil, fmt.Errorf("RUN_RECONCILIATION_INTERVAL_MINUTES too large for external verification freshness")
		}
		runReconciliationMinAge, err = getPositiveDurationEnvOrDefault("RUN_RECONCILIATION_MIN_AGE_MINUTES", 60, time.Minute)
		if err != nil {
			return nil, err
		}
	}

	vars := Vars{
		ReviewActivityRulesFile: os.Getenv("REVIEW_ACTIVITY_RULES_FILE"),
		ExternalCheckStaleHours: externalCheckStaleHours,
		WebhookSecret:           os.Getenv("WEBHOOK_SECRET"),
		Port:                    port,
		BindAddress:             bindAddress,
		DatabasePath:            getEnvOrDefault("DATABASE_PATH", "./data/live-actions.db"),
		LogLevel:                getEnvOrDefault("LOG_LEVEL", "info"),
		TLSEnabled:              getEnvOrDefault("TLS_ENABLED", "false") == "true",
		Environment:             getEnvOrDefault("ENVIRONMENT", "development"),
		DataRetentionDays:       dataRetentionDays,      // Default 1 month
		CleanupIntervalHours:    cleanupIntervalHours,   // Daily cleanup
		StaleJobThresholdHours:  staleJobThresholdHours, // Jobs queued/in_progress longer than this are considered stale

		RunReconciliationToken:             runReconciliationToken,
		RunReconciliationIntervalMinutes:   runReconciliationInterval,
		RunReconciliationMinAgeMinutes:     runReconciliationMinAge,
		ExternalCheckReconciliationEnabled: externalCheckReconciliation,
		ExternalCurrentPRGraphQLEnabled:    externalCurrentPR,

		WebhookTransport: getEnvOrDefault("WEBHOOK_TRANSPORT", "http"),
		GitHubToken:      os.Getenv("GITHUB_TOKEN"),
		GitHubHost:       getEnvOrDefault("GITHUB_HOST", "github.com"),
		GitHubRepo:       os.Getenv("GITHUB_REPO"),
		GitHubRepos:      os.Getenv("GITHUB_REPOS"),
		GitHubOrg:        os.Getenv("GITHUB_ORG"),
		GitHubEnterprise: os.Getenv("GITHUB_ENTERPRISE"),
		GitHubEvents:     getEnvOrDefault("GITHUB_EVENTS", "workflow_job,workflow_run"),
	}

	config := &Config{Vars: vars}

	// Validate critical configuration in production
	if config.IsProduction() {
		if vars.WebhookSecret == "" {
			return nil, fmt.Errorf("WEBHOOK_SECRET is required in production")
		}
	}

	switch vars.WebhookTransport {
	case "http", "websocket":
	default:
		return nil, fmt.Errorf("WEBHOOK_TRANSPORT must be \"http\" or \"websocket\", got %q", vars.WebhookTransport)
	}

	if vars.WebhookTransport == "websocket" {
		if vars.GitHubToken == "" {
			return nil, fmt.Errorf("GITHUB_TOKEN is required when WEBHOOK_TRANSPORT=websocket")
		}
		set := 0
		if vars.GitHubRepo != "" {
			set++
		}
		if vars.GitHubRepos != "" {
			set++
			seenRepos := make(map[string]struct{})
			for _, repo := range strings.Split(vars.GitHubRepos, ",") {
				repo = strings.TrimSpace(repo)
				parts := strings.Split(repo, "/")
				if len(parts) != 2 || parts[0] == "" || parts[0] != strings.TrimSpace(parts[0]) || parts[1] == "" || parts[1] != strings.TrimSpace(parts[1]) {
					return nil, fmt.Errorf("GITHUB_REPOS must be a comma-separated list of owner/repo values")
				}
				repoKey := strings.ToLower(repo)
				if _, exists := seenRepos[repoKey]; exists {
					return nil, fmt.Errorf("GITHUB_REPOS must not contain duplicate repositories")
				}
				seenRepos[repoKey] = struct{}{}
			}
		}
		if vars.GitHubOrg != "" {
			set++
		}
		if vars.GitHubEnterprise != "" {
			set++
		}
		if set == 0 {
			return nil, fmt.Errorf("one of GITHUB_REPO, GITHUB_REPOS, GITHUB_ORG, or GITHUB_ENTERPRISE is required when WEBHOOK_TRANSPORT=websocket")
		}
		if set > 1 {
			return nil, fmt.Errorf("set only one of GITHUB_REPO, GITHUB_REPOS, GITHUB_ORG, and GITHUB_ENTERPRISE")
		}
	}

	return config, nil
}

// getBindConfiguration preserves the historical unset behavior. An explicit
// value never falls back to wildcard listening when it is invalid or empty.
func getBindConfiguration() (string, string, error) {
	port := getEnvOrDefault("PORT", "8080")
	raw, explicit := os.LookupEnv("BIND_ADDRESS")
	if !explicit {
		return "", port, nil
	}
	addr, err := netip.ParseAddr(raw)
	if err != nil || addr.Zone() != "" || addr.Is4In6() || (!addr.IsLoopback() && !addr.IsGlobalUnicast()) {
		return "", "", fmt.Errorf("BIND_ADDRESS must be an unzoned IPv4 or IPv6 loopback or global-unicast literal, not a hostname, wildcard, link-local, mapped address, or endpoint")
	}
	if rawPort, set := os.LookupEnv("PORT"); set && rawPort == "" {
		return "", "", fmt.Errorf("PORT must not be empty when BIND_ADDRESS is set")
	}
	p, err := strconv.ParseUint(port, 10, 16)
	if err != nil || (p == 0 && os.Getenv("ENVIRONMENT") == "production") {
		return "", "", fmt.Errorf("PORT must be a decimal TCP port (1-65535 in production) when BIND_ADDRESS is set")
	}
	return addr.String(), port, nil
}

// GetListenAddress builds an unambiguous HTTP listener endpoint for IPv4,
// IPv6 and the backwards-compatible wildcard default.
func (c *Config) GetListenAddress() string {
	return net.JoinHostPort(c.Vars.BindAddress, c.Vars.Port)
}

func getEnvOrDefault(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

// getPositiveDurationEnvOrDefault parses a positive integer duration and checks
// that converting it to time.Duration cannot overflow. An unset variable uses
// the supplied default.
func getPositiveDurationEnvOrDefault(key string, defaultValue int, unit time.Duration) (int, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return defaultValue, nil
	}

	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", key, raw)
	}

	maxValue := int64((1<<63 - 1) / int64(unit))
	if int64(value) > maxValue {
		return 0, fmt.Errorf("%s exceeds the maximum duration value of %d", key, maxValue)
	}
	return value, nil
}

func (c *Config) GetDatabasePath() string {
	return c.Vars.DatabasePath
}

// IsProduction returns true if running in production environment
func (c *Config) IsProduction() bool {
	return c.Vars.Environment == "production"
}

// IsHTTPS returns true if TLS is enabled
func (c *Config) IsHTTPS() bool {
	return c.Vars.TLSEnabled
}

// GetDataRetentionDuration returns the data retention period as a time.Duration
func (c *Config) GetDataRetentionDuration() time.Duration {
	return time.Duration(c.Vars.DataRetentionDays) * 24 * time.Hour
}

// GetCleanupInterval returns the cleanup interval as a time.Duration
func (c *Config) GetCleanupInterval() time.Duration {
	return time.Duration(c.Vars.CleanupIntervalHours) * time.Hour
}

// GetStaleJobThreshold returns the stale job threshold as a time.Duration
func (c *Config) GetStaleJobThreshold() time.Duration {
	return time.Duration(c.Vars.StaleJobThresholdHours) * time.Hour
}

// GetExternalCheckStaleThreshold is an observation freshness policy, independent of runner cleanup.
func (c *Config) GetExternalCheckStaleThreshold() time.Duration {
	hours := defaultExternalCheckStaleHours
	if c != nil && c.Vars.ExternalCheckStaleHours > 0 {
		hours = c.Vars.ExternalCheckStaleHours
	}
	return time.Duration(hours) * time.Hour
}

// External snapshots retain old terminal/obsolete evidence separately from
// fresh current scope. Rechecking those older categories need not displace
// the current/open-head check cadence.
const ExternalCheckTerminalRecheck = 24 * time.Hour
const ExternalCheckObsoleteRecheck = time.Hour

// GetExternalCheckVerificationFreshness returns two intervals without overflow.
// NewConfig rejects excessive enabled intervals; the bound also protects
// directly constructed config fixtures/consumers.
func (c *Config) GetExternalCheckVerificationFreshness() time.Duration {
	n := int64(c.Vars.RunReconciliationIntervalMinutes)
	if n <= 0 {
		return 30 * time.Minute
	}
	const maxMinutes = int64((1<<63 - 1) / (2 * time.Minute))
	if n > maxMinutes {
		n = maxMinutes
	}
	return 2 * time.Duration(n) * time.Minute
}

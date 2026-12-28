package ciattest

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/gateixeira/live-actions/handlers"
)

type sourceConfig struct {
	Mode               string `json:"mode"`
	Owner              string `json:"owner"`
	WebhookURL         string `json:"webhookURL"`
	ActivatedAt        string `json:"activatedAt"`
	WebhookTokenFile   string `json:"webhookTokenFile"`
	CanaryRepositoryID string `json:"canaryRepositoryId,omitempty"`
	Audience           string `json:"audience,omitempty"`
	SigningKeyFile     string `json:"signingKeyFile,omitempty"`
	SocketPath         string `json:"socketPath,omitempty"`
}

// The caller chooses a private config path explicitly. A missing or invalid
// configuration must leave CI notifications off, independent of native intake.
func LoadOptions(configFile string, now func() time.Time, canaryResult func(bool)) (handlers.CICompletionOptions, error) {
	var zero handlers.CICompletionOptions
	cfg, activated, err := loadSourceConfig(configFile, now)
	if err != nil {
		return zero, err
	}
	opts := handlers.CICompletionOptions{Owner: cfg.Owner, ActivatedAt: activated}
	if err := configureReceipt(&opts, cfg, now, canaryResult); err != nil {
		return zero, err
	}
	if err := configureDelivery(&opts, cfg, activated, now); err != nil {
		return zero, err
	}
	return opts, nil
}

// Decode the private configuration and validate activation before selecting
// a receipt policy or opening a mode-specific local adapter.
func loadSourceConfig(configFile string, now func() time.Time) (sourceConfig, time.Time, error) {
	var cfg sourceConfig
	if now == nil {
		return sourceConfig{}, time.Time{}, senderDenied
	}
	raw, e := privateRead(configFile, 16384)
	if e != nil {
		return sourceConfig{}, time.Time{}, senderDenied
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&cfg) != nil || d.Decode(new(any)) != io.EOF {
		return sourceConfig{}, time.Time{}, senderDenied
	}
	activated, e := time.Parse(time.RFC3339Nano, cfg.ActivatedAt)
	if e != nil || activated.After(now()) || activated.UnixMilli() < 0 {
		return sourceConfig{}, time.Time{}, senderDenied
	}
	return cfg, activated, nil
}

func configureReceipt(opts *handlers.CICompletionOptions, cfg sourceConfig, now func() time.Time, canaryResult func(bool)) error {
	switch cfg.Mode {
	case "native-attest", "native-enabled":
		// Explicitly a different trust policy. A provider credential or
		// endpoint in this mode is a configuration error, never a fallback.
		if !ownerRE.MatchString(cfg.Owner) || cfg.WebhookURL != "" || cfg.WebhookTokenFile != "" {
			return senderDenied
		}
		opts.NativeReceiptOnly = true
		return nil
	case "attest", "enabled":
		return configureProviderReceipt(opts, cfg, now, canaryResult)
	default:
		return senderDenied
	}
}

func configureProviderReceipt(opts *handlers.CICompletionOptions, cfg sourceConfig, now func() time.Time, canaryResult func(bool)) error {
	rawToken, e := privateRead(cfg.WebhookTokenFile, 1024)
	if e != nil {
		return senderDenied
	}
	token := strings.TrimSuffix(string(rawToken), "\n")
	v, e := New(cfg.Owner, cfg.WebhookURL, token, nil, now)
	if e != nil {
		return senderDenied
	}
	opts.RequireProviderReceipt = true
	opts.ProveLiveDelivery = func(ctx context.Context, o handlers.CICompletionOrigin) bool {
		received, re := time.Parse(time.RFC3339Nano, o.Candidate.ReceivedAt)
		expires, ex := time.Parse(time.RFC3339Nano, o.Candidate.ValidUntil)
		ok := re == nil && ex == nil && v.Verify(ctx, Origin{cfg.Owner, o.Candidate.Repository, o.Candidate.RepositoryID, o.HookID, o.DeliveryID, o.ReceiptNonce, received, expires})
		if cfg.Mode == "attest" && canaryResult != nil {
			canaryResult(ok)
		}
		return ok
	}
	return nil
}

func configureDelivery(opts *handlers.CICompletionOptions, cfg sourceConfig, activated time.Time, now func() time.Time) error {
	switch cfg.Mode {
	case "attest", "native-attest":
		return configureCanary(opts, cfg)
	case "enabled", "native-enabled":
		return configureEnabledDelivery(opts, cfg, activated, now)
	default:
		return senderDenied
	}
}

func configureCanary(opts *handlers.CICompletionOptions, cfg sourceConfig) error {
	if _, ok := numeric(cfg.CanaryRepositoryID); !ok || cfg.SigningKeyFile != "" || cfg.SocketPath != "" || cfg.Audience != "" {
		return senderDenied
	}
	opts.CanaryRepositoryID = cfg.CanaryRepositoryID
	if !opts.NativeReceiptOnly {
		opts.Deliver = func(context.Context, handlers.CICompletionCandidate) error { return nil }
	}
	return nil
}

func configureEnabledDelivery(opts *handlers.CICompletionOptions, cfg sourceConfig, activated time.Time, now func() time.Time) error {
	if cfg.CanaryRepositoryID != "" || !privateSocketPath(cfg.SocketPath) {
		return senderDenied
	}
	if !validHandoffAudience(cfg.Audience) {
		return senderDenied
	}
	key, e := loadSigningKey(cfg.SigningKeyFile)
	if e != nil {
		return senderDenied
	}
	opts.Deliver = func(ctx context.Context, c handlers.CICompletionCandidate) error {
		frame, e := signedFrame(c, cfg.Audience, activated, now(), key, opts.ClockPolicy())
		if e != nil {
			return e
		}
		return sendFrame(ctx, cfg.SocketPath, frame)
	}
	return nil
}

func validHandoffAudience(audience string) bool {
	a, e := url.Parse(audience)
	if e != nil || a.Scheme != "https" || a.Host == "" || a.User != nil || a.Path != "" || a.RawQuery != "" || a.Fragment != "" {
		return false
	}
	return true
}

func loadSigningKey(path string) (ed25519.PrivateKey, error) {
	keyRaw, e := privateRead(path, 2048)
	if e != nil {
		return nil, senderDenied
	}
	der, e := base64.RawURLEncoding.DecodeString(strings.TrimSuffix(string(keyRaw), "\n"))
	if e != nil {
		return nil, senderDenied
	}
	parsed, e := x509.ParsePKCS8PrivateKey(der)
	if e != nil {
		return nil, senderDenied
	}
	key, ok := parsed.(ed25519.PrivateKey)
	if !ok {
		return nil, senderDenied
	}
	return key, nil
}

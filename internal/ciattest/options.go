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
	if now == nil {
		return zero, senderDenied
	}
	raw, e := privateRead(configFile, 16384)
	if e != nil {
		return zero, senderDenied
	}
	var cfg sourceConfig
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&cfg) != nil || d.Decode(new(any)) != io.EOF {
		return zero, senderDenied
	}
	activated, e := time.Parse(time.RFC3339Nano, cfg.ActivatedAt)
	if e != nil || activated.After(now()) || activated.UnixMilli() < 0 {
		return zero, senderDenied
	}
	opts := handlers.CICompletionOptions{Owner: cfg.Owner, ActivatedAt: activated}
	switch cfg.Mode {
	case "native-attest", "native-enabled":
		// Explicitly a different trust policy. A provider credential or
		// endpoint in this mode is a configuration error, never a fallback.
		if !ownerRE.MatchString(cfg.Owner) || cfg.WebhookURL != "" || cfg.WebhookTokenFile != "" {
			return zero, senderDenied
		}
		opts.NativeReceiptOnly = true
	case "attest", "enabled":
		rawToken, e := privateRead(cfg.WebhookTokenFile, 1024)
		if e != nil {
			return zero, senderDenied
		}
		token := strings.TrimSuffix(string(rawToken), "\n")
		v, e := New(cfg.Owner, cfg.WebhookURL, token, nil, now)
		if e != nil {
			return zero, senderDenied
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
	default:
		return zero, senderDenied
	}
	switch cfg.Mode {
	case "attest", "native-attest":
		if _, ok := numeric(cfg.CanaryRepositoryID); !ok || cfg.SigningKeyFile != "" || cfg.SocketPath != "" || cfg.Audience != "" {
			return zero, senderDenied
		}
		opts.CanaryRepositoryID = cfg.CanaryRepositoryID
		if !opts.NativeReceiptOnly {
			opts.Deliver = func(context.Context, handlers.CICompletionCandidate) error { return nil }
		}
	case "enabled", "native-enabled":
		if cfg.CanaryRepositoryID != "" || !privateSocketPath(cfg.SocketPath) {
			return zero, senderDenied
		}
		a, e := url.Parse(cfg.Audience)
		if e != nil || a.Scheme != "https" || a.Host == "" || a.User != nil || a.Path != "" || a.RawQuery != "" || a.Fragment != "" {
			return zero, senderDenied
		}
		keyRaw, e := privateRead(cfg.SigningKeyFile, 2048)
		if e != nil {
			return zero, senderDenied
		}
		der, e := base64.RawURLEncoding.DecodeString(strings.TrimSuffix(string(keyRaw), "\n"))
		if e != nil {
			return zero, senderDenied
		}
		parsed, e := x509.ParsePKCS8PrivateKey(der)
		if e != nil {
			return zero, senderDenied
		}
		key, ok := parsed.(ed25519.PrivateKey)
		if !ok {
			return zero, senderDenied
		}
		opts.Deliver = func(ctx context.Context, c handlers.CICompletionCandidate) error {
			frame, e := signedFrame(c, cfg.Audience, activated, now(), key, opts.NativeReceiptOnly)
			if e != nil {
				return e
			}
			return sendFrame(ctx, cfg.SocketPath, frame)
		}
	default:
		return zero, senderDenied
	}
	return opts, nil
}

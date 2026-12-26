package config

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExplicitBindConfiguration(t *testing.T) {
	t.Setenv("ENVIRONMENT", "development")
	t.Setenv("WEBHOOK_TRANSPORT", "http")
	t.Setenv("RUN_RECONCILIATION_TOKEN", "")
	t.Setenv("EXTERNAL_CHECK_RECONCILIATION_ENABLED", "false")
	tests := []struct {
		name, address, port, want string
		unsetAddress, unsetPort   bool
		production, invalid       bool
	}{
		{name: "unset preserves legacy default", unsetAddress: true, unsetPort: true, want: ":8080"},
		{name: "unset preserves custom port", unsetAddress: true, port: "18080", want: ":18080"},
		{name: "unset preserves legacy port validation", unsetAddress: true, port: "invalid", want: ":invalid"},
		{name: "IPv4 loopback", address: "127.0.0.1", port: "18080", want: "127.0.0.1:18080", production: true},
		{name: "IPv6 loopback", address: "::1", port: "18080", want: "[::1]:18080"},
		{name: "concrete IPv4", address: "192.0.2.1", unsetPort: true, want: "192.0.2.1:8080"},
		{name: "concrete IPv6", address: "2001:db8::1", port: "8080", want: "[2001:db8::1]:8080"},
		{name: "private IPv4 unicast", address: "192.168.50.1", port: "8080", want: "192.168.50.1:8080"},
		{name: "unique-local IPv6 unicast", address: "fd12::1", port: "8080", want: "[fd12::1]:8080"},
		{name: "ephemeral development port", address: "127.0.0.1", port: "0", want: "127.0.0.1:0"},
		{name: "empty explicit address", address: "", port: "8080", invalid: true},
		{name: "IPv4 wildcard", address: "0.0.0.0", port: "8080", invalid: true},
		{name: "IPv6 wildcard", address: "::", port: "8080", invalid: true},
		{name: "mapped wildcard", address: "::ffff:0.0.0.0", port: "8080", invalid: true},
		{name: "mapped address", address: "::ffff:127.0.0.1", port: "8080", invalid: true},
		{name: "hostname", address: "localhost", port: "8080", invalid: true},
		{name: "IPv4 port suffix", address: "127.0.0.1:8080", port: "8080", invalid: true},
		{name: "bracketed IPv6", address: "[::1]", port: "8080", invalid: true},
		{name: "zone", address: "fe80::1%wlan0", port: "8080", invalid: true},
		{name: "IPv4 link-local", address: "169.254.10.1", port: "8080", invalid: true},
		{name: "IPv6 link-local without zone", address: "fe80::1", port: "8080", invalid: true},
		{name: "whitespace", address: " 127.0.0.1", port: "8080", invalid: true},
		{name: "multicast", address: "224.0.0.1", port: "8080", invalid: true},
		{name: "broadcast", address: "255.255.255.255", port: "8080", invalid: true},
		{name: "empty explicit port", address: "127.0.0.1", port: "", invalid: true},
		{name: "negative port", address: "127.0.0.1", port: "-1", invalid: true},
		{name: "out-of-range port", address: "127.0.0.1", port: "65536", invalid: true},
		{name: "service-name port", address: "127.0.0.1", port: "http", invalid: true},
		{name: "ephemeral production port", address: "127.0.0.1", port: "0", production: true, invalid: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("BIND_ADDRESS", tt.address)
			if tt.unsetAddress {
				require.NoError(t, os.Unsetenv("BIND_ADDRESS"))
			}
			t.Setenv("PORT", tt.port)
			if tt.unsetPort {
				require.NoError(t, os.Unsetenv("PORT"))
			}
			if tt.production {
				t.Setenv("ENVIRONMENT", "production")
				t.Setenv("WEBHOOK_SECRET", "local-test-only")
			}
			cfg, err := NewConfig()
			if tt.invalid {
				require.Error(t, err)
				require.Nil(t, cfg)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, cfg.GetListenAddress())
		})
	}
}

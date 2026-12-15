package models

import (
	"strings"
	"testing"
)

const commitStatusPayload = `{"id":41,"repository":{"id":12,"full_name":"owner/repo"},"sha":"ABCDEF0123456789012345678901234567890123","context":"ci/quality","state":"pending","created_at":"2026-12-11T12:00:00Z","description":null,"target_url":null,"sender":null}`

func TestDecodeCommitStatusEvent(t *testing.T) {
	event, err := DecodeCommitStatusEvent([]byte(commitStatusPayload))
	if err != nil {
		t.Fatal(err)
	}
	if event.ID != 41 || event.SHA != strings.ToLower(event.SHA) ||
		event.Context != "ci/quality" || event.State != "pending" || event.Sender != nil {
		t.Fatalf("unexpected event: %+v", event)
	}
	for _, payload := range []string{
		"{",
		strings.Replace(commitStatusPayload, `"id":41`, `"id":0`, 1),
		strings.Replace(commitStatusPayload, `"ci/quality"`, `""`, 1),
		strings.Replace(commitStatusPayload, `"2026-12-11T12:00:00Z"`, "null", 1),
		strings.Replace(commitStatusPayload, "2026-12-11T12:00:00Z", "9999-12-31T23:59:59-01:00", 1),
		strings.Replace(commitStatusPayload, "2026-12-11T12:00:00Z", "2026-12-11T12:00:00+24:00", 1),
		strings.Replace(commitStatusPayload, `"ABCDEF0123456789012345678901234567890123"`, `"bad"`, 1),
	} {
		if _, err := DecodeCommitStatusEvent([]byte(payload)); err == nil {
			t.Fatalf("accepted invalid payload: %s", payload)
		}
	}
}

func TestStoredStatusTimestampOutsideOrderingDomainRemainsReadable(t *testing.T) {
	data := []byte(`{"id":41,"repository":{"id":12,"full_name":"owner/repo"},"sha":"0123456789012345678901234567890123456789","context":"legacy","state":"success","created_at":"2026-12-12T00:00:00Z","updated_at":"9999-12-31T23:59:59-01:00"}`)
	if _, err := DecodeCommitStatusEvent(data); err == nil {
		t.Fatal("new ingestion must reject the invalid UTC ordering year")
	}
	event, err := DecodeStoredCommitStatusEvent(data)
	if err != nil || event.UpdatedAt == nil || event.UpdatedAt.UTC().Year() != 10000 {
		t.Fatalf("historical timestamp not readable: %+v, %v", event, err)
	}
}

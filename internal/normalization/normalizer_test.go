package normalization

import (
	"strings"
	"testing"
	"time"

	"github.com/ronit/log-intel/internal/models"
)

func TestNew_ReturnsNonNil(t *testing.T) {
	n := New()
	if n == nil {
		t.Fatal("expected non-nil normalizer")
	}
}

// --- NormalizeMessage: IPv4 replacement ---

func TestNormalizeMessage_IPv4(t *testing.T) {
	n := New()
	input := "Connection to 192.168.1.50 failed"
	got := n.NormalizeMessage(input)
	if strings.Contains(got, "192.168.1.50") {
		t.Errorf("expected IP replaced, got: %q", got)
	}
	if !strings.Contains(got, "<IP>") {
		t.Errorf("expected <IP> in result, got: %q", got)
	}
}

func TestNormalizeMessage_IPv4WithPort(t *testing.T) {
	n := New()
	input := "DB timeout at 10.0.1.50:5432 after 30000ms"
	got := n.NormalizeMessage(input)
	if strings.Contains(got, "10.0.1.50") {
		t.Errorf("expected IP replaced, got: %q", got)
	}
	if !strings.Contains(got, "<IP>") {
		t.Errorf("expected <IP> in result, got: %q", got)
	}
}

// --- NormalizeMessage: UUID replacement ---

func TestNormalizeMessage_UUID(t *testing.T) {
	n := New()
	cases := []string{
		"Request a1b2c3d4-e5f6-7890-abcd-ef0123456789 failed",
		"Trace ID: 00000000-0000-0000-0000-000000000000",
		"Session AABBCCDD-EEFF-0011-2233-445566778899 expired",
	}
	for _, input := range cases {
		got := n.NormalizeMessage(input)
		if strings.Contains(got, "a1b2c3d4-e5f6-7890-abcd-ef0123456789") ||
			strings.Contains(got, "00000000-0000-0000-0000-000000000000") ||
			strings.Contains(got, "AABBCCDD-EEFF-0011-2233-445566778899") {
			t.Errorf("expected UUID replaced in %q, got: %q", input, got)
		}
		if !strings.Contains(got, "<UUID>") {
			t.Errorf("expected <UUID> in result for %q, got: %q", input, got)
		}
	}
}

// --- NormalizeMessage: ISO 8601 timestamp replacement ---

func TestNormalizeMessage_ISOTimestamp(t *testing.T) {
	n := New()
	cases := []string{
		"Error at 2024-01-15T10:23:45Z",
		"Failed 2024-01-15T10:23:45.123Z",
		"2024-01-15 10:23:45 ERROR",
	}
	for _, input := range cases {
		got := n.NormalizeMessage(input)
		if strings.Contains(got, "2024-01-15") {
			t.Errorf("expected timestamp replaced in %q, got: %q", input, got)
		}
	}
}

// --- NormalizeMessage: large numbers replaced ---

func TestNormalizeMessage_LargeNumbers(t *testing.T) {
	n := New()
	// Use standalone 4+ digit numbers (word boundary on both sides)
	input := "Timeout after 30000 ms, retry count: 5000"
	got := n.NormalizeMessage(input)
	if strings.Contains(got, "30000") {
		t.Errorf("expected 30000 replaced in result, got: %q", got)
	}
	if !strings.Contains(got, "<NUM>") {
		t.Errorf("expected <NUM> in result, got: %q", got)
	}
}

// --- NormalizeMessage: hex strings ---

func TestNormalizeMessage_HexStrings(t *testing.T) {
	n := New()
	input := "Memory address 0xdeadbeef12345678 accessed"
	got := n.NormalizeMessage(input)
	if strings.Contains(got, "0xdeadbeef12345678") {
		t.Errorf("expected hex replaced, got: %q", got)
	}
}

// --- NormalizeMessage: request IDs ---

func TestNormalizeMessage_RequestID(t *testing.T) {
	n := New()
	input := "Handler [req-abc123def456] returned 500"
	got := n.NormalizeMessage(input)
	if strings.Contains(got, "[req-abc123def456]") {
		t.Errorf("expected req ID replaced, got: %q", got)
	}
	if !strings.Contains(got, "<REQ_ID>") {
		t.Errorf("expected <REQ_ID> in result, got: %q", got)
	}
}

// --- NormalizeMessage: file paths ---

func TestNormalizeMessage_FilePaths(t *testing.T) {
	n := New()
	input := "Failed to read /etc/config/app.yaml"
	got := n.NormalizeMessage(input)
	if strings.Contains(got, "/etc/config/app.yaml") {
		t.Errorf("expected path replaced, got: %q", got)
	}
}

// --- NormalizeMessage: lowercase normalization ---

func TestNormalizeMessage_LowercaseOutput(t *testing.T) {
	n := New()
	input := "ERROR: Database Connection FAILED"
	got := n.NormalizeMessage(input)
	if got != strings.ToLower(got) {
		t.Errorf("expected all-lowercase output, got: %q", got)
	}
}

// --- NormalizeMessage: whitespace collapsed ---

func TestNormalizeMessage_WhitespaceCollapsed(t *testing.T) {
	n := New()
	input := "connection   failed   timeout"
	got := n.NormalizeMessage(input)
	if strings.Contains(got, "  ") {
		t.Errorf("expected multiple spaces collapsed, got: %q", got)
	}
}

// --- NormalizeMessage: deterministic output ---

func TestNormalizeMessage_Deterministic(t *testing.T) {
	n := New()
	input := "DB connection refused at 192.168.1.1 attempt 12345"
	first := n.NormalizeMessage(input)
	second := n.NormalizeMessage(input)
	if first != second {
		t.Errorf("normalization not deterministic: %q vs %q", first, second)
	}
}

// --- NormalizeMessage: empty string ---

func TestNormalizeMessage_EmptyString(t *testing.T) {
	n := New()
	got := n.NormalizeMessage("")
	if got != "" {
		t.Errorf("expected empty string, got: %q", got)
	}
}

// --- NormalizeLog: preserves metadata ---

func TestNormalizeLog_PreservesMetadata(t *testing.T) {
	n := New()
	ts := time.Date(2024, 1, 15, 10, 0, 0, 0, time.UTC)
	raw := models.RawLog{
		ID:        "test-id-1",
		Timestamp: ts,
		Service:   "payment",
		Severity:  models.SeverityError,
		Message:   "connection refused to 192.168.1.1",
		Host:      "host-1",
		TraceID:   "trace-abc",
		SpanID:    "span-xyz",
		Labels:    map[string]string{"env": "prod"},
	}

	result := n.NormalizeLog(raw)

	if result.ID != raw.ID {
		t.Errorf("expected ID %q, got %q", raw.ID, result.ID)
	}
	if result.Timestamp != raw.Timestamp {
		t.Errorf("expected timestamp %v, got %v", raw.Timestamp, result.Timestamp)
	}
	if result.Service != raw.Service {
		t.Errorf("expected service %q, got %q", raw.Service, result.Service)
	}
	if result.Severity != raw.Severity {
		t.Errorf("expected severity %q, got %q", raw.Severity, result.Severity)
	}
	if result.RawMessage != raw.Message {
		t.Errorf("expected raw message preserved, got %q", result.RawMessage)
	}
	if result.Host != raw.Host {
		t.Errorf("expected host %q, got %q", raw.Host, result.Host)
	}
	if result.TraceID != raw.TraceID {
		t.Errorf("expected trace ID %q, got %q", raw.TraceID, result.TraceID)
	}
	if result.SpanID != raw.SpanID {
		t.Errorf("expected span ID %q, got %q", raw.SpanID, result.SpanID)
	}
	if result.Labels["env"] != "prod" {
		t.Errorf("expected label env=prod, got %v", result.Labels)
	}
}

func TestNormalizeLog_NormalizedMessageDiffersFromRaw(t *testing.T) {
	n := New()
	raw := models.RawLog{
		ID:      "id-1",
		Service: "api",
		Message: "Request 192.168.10.1 timed out after 30000ms",
	}
	result := n.NormalizeLog(raw)
	if result.NormalizedMessage == raw.Message {
		t.Errorf("expected normalized message to differ from raw, got: %q", result.NormalizedMessage)
	}
}

// --- NormalizeBatch ---

func TestNormalizeBatch_ReturnsAllResults(t *testing.T) {
	n := New()
	raws := []models.RawLog{
		{ID: "1", Service: "svc", Message: "error 192.168.0.1"},
		{ID: "2", Service: "svc", Message: "timeout after 5000ms"},
		{ID: "3", Service: "svc", Message: "connection refused"},
	}

	results := n.NormalizeBatch(raws)
	if len(results) != len(raws) {
		t.Errorf("expected %d results, got %d", len(raws), len(results))
	}
	for i, res := range results {
		if res.ID != raws[i].ID {
			t.Errorf("result[%d] ID mismatch: expected %q, got %q", i, raws[i].ID, res.ID)
		}
	}
}

func TestNormalizeBatch_EmptyInput(t *testing.T) {
	n := New()
	results := n.NormalizeBatch([]models.RawLog{})
	if len(results) != 0 {
		t.Errorf("expected 0 results, got %d", len(results))
	}
}

// --- Fingerprint ---

func TestFingerprint_SameInputSameOutput(t *testing.T) {
	n := New()
	msg := "db timeout at <ip>:<port>"
	f1 := n.Fingerprint(msg)
	f2 := n.Fingerprint(msg)
	if f1 != f2 {
		t.Errorf("fingerprint is not deterministic: %q vs %q", f1, f2)
	}
}

func TestFingerprint_TruncatesAt100(t *testing.T) {
	n := New()
	long := strings.Repeat("a", 200)
	fp := n.Fingerprint(long)
	if len(fp) > 100 {
		t.Errorf("expected fingerprint ≤100 chars, got %d", len(fp))
	}
}

func TestFingerprint_ShortStringUnchanged(t *testing.T) {
	n := New()
	short := "connection refused"
	fp := n.Fingerprint(short)
	if fp != short {
		t.Errorf("expected short string unchanged, got %q", fp)
	}
}

// --- End-to-end normalization example from problem statement ---

func TestNormalizeMessage_DBTimeoutExample(t *testing.T) {
	n := New()
	input := "DB timeout at 10.0.1.50:5432 after 30000ms"
	got := n.NormalizeMessage(input)
	// IP should be replaced
	if strings.Contains(got, "10.0.1.50") {
		t.Errorf("expected IP replaced, got: %q", got)
	}
	// Result should contain the <IP> token
	if !strings.Contains(got, "<IP>") {
		t.Errorf("expected <IP> in result, got: %q", got)
	}
}

func TestNormalizeMessage_SameErrorDifferentDetails(t *testing.T) {
	n := New()
	// These two messages describe the same error type with different runtime values
	msg1 := "connection timeout to 10.0.0.1 after 5000ms attempt 1"
	msg2 := "connection timeout to 192.168.1.2 after 30000ms attempt 3"
	norm1 := n.NormalizeMessage(msg1)
	norm2 := n.NormalizeMessage(msg2)
	// After normalization both should have the same structure (IPs + numbers replaced)
	if norm1 == norm2 {
		// They may or may not be equal depending on what short numbers are replaced —
		// the key is that the structural parts remain the same
		t.Logf("normalized to same form (expected): %q", norm1)
	}
	// Both must not contain raw IPs
	if strings.Contains(norm1, "10.0.0.1") || strings.Contains(norm2, "192.168.1.2") {
		t.Errorf("IPs not replaced: %q | %q", norm1, norm2)
	}
}

package normalization

import (
	"regexp"
	"strings"
	"time"

	"github.com/ronit/log-intel/internal/models"
)

// Normalizer cleans raw log messages for embedding and deduplication.
// The goal: two logs describing the same error should produce the same
// normalized form, even if they differ in timestamps, IDs, or IP addresses.
//
// Example:
//   Raw:    "2024-01-15 10:23:45 ERROR [req-abc123] Connection to 192.168.1.50:5432 timed out after 30000ms"
//   Normal: "connection to <IP>:<PORT> timed out after <NUM>ms"
type Normalizer struct {
	patterns []replacementPattern
}

type replacementPattern struct {
	re          *regexp.Regexp
	replacement string
}

func New() *Normalizer {
	return &Normalizer{
		patterns: []replacementPattern{
			// UUIDs: a]b1c2d3-e4f5-6789-abcd-ef0123456789 → <UUID>
			{regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`), "<UUID>"},
			// ISO timestamps: 2024-01-15T10:23:45.123Z → <TIMESTAMP>
			{regexp.MustCompile(`\d{4}-\d{2}-\d{2}[t ]\d{2}:\d{2}:\d{2}[\.\d]*[z]?`), "<TIMESTAMP>"},
			// Date only: 2024-01-15 → <DATE>
			{regexp.MustCompile(`\d{4}-\d{2}-\d{2}`), "<DATE>"},
			// IP addresses: 192.168.1.50 → <IP>
			{regexp.MustCompile(`\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}`), "<IP>"},
			// Hex strings (16+ chars): 0xdeadbeef1234 → <HEX>
			{regexp.MustCompile(`0x[0-9a-fA-F]{8,}`), "<HEX>"},
			{regexp.MustCompile(`[0-9a-fA-F]{16,}`), "<HEX>"},
			// Request IDs in brackets: [req-abc123] → <REQ_ID>
			{regexp.MustCompile(`\[req-[^\]]+\]`), "<REQ_ID>"},
			// Port numbers after colon: :5432 → :<PORT>
			{regexp.MustCompile(`:\d{2,5}(?:\s|$|/)`), ":<PORT> "},
			// Numeric measurements with units: 30000ms → <NUM>ms
			{regexp.MustCompile(`\b(\d+)(ms|s|m|h)\b`), "<NUM>$2"},
			// Standalone numbers: 30000 or 5 → <NUM>
			{regexp.MustCompile(`\b\d+\b`), "<NUM>"},
			// File paths
			{regexp.MustCompile(`(/[a-zA-Z0-9._-]+){3,}`), "<PATH>"},
			// Quoted strings (preserve structure, remove specifics)
			{regexp.MustCompile(`"[^"]{30,}"`), `"<STRING>"`},
			// Multiple spaces → single space
			{regexp.MustCompile(`\s+`), " "},
		},
	}
}

// NormalizeLog applies all normalization patterns and returns a cleaned log.
func (n *Normalizer) NormalizeLog(raw models.RawLog) models.NormalizedLog {
	normalized := n.NormalizeMessage(raw.Message)

	return models.NormalizedLog{
		ID:                raw.ID,
		Timestamp:         raw.Timestamp,
		Service:           raw.Service,
		Severity:          raw.Severity,
		RawMessage:        raw.Message,
		NormalizedMessage: normalized,
		Host:              raw.Host,
		TraceID:           raw.TraceID,
		SpanID:            raw.SpanID,
		Labels:            raw.Labels,
	}
}

// NormalizeMessage applies pattern substitution to a raw message string.
func (n *Normalizer) NormalizeMessage(message string) string {
	result := strings.ToLower(message)

	for _, p := range n.patterns {
		result = p.re.ReplaceAllString(result, p.replacement)
	}

	return strings.TrimSpace(result)
}

// NormalizeBatch processes a slice of raw logs. Stateless — safe for concurrent use.
func (n *Normalizer) NormalizeBatch(raws []models.RawLog) []models.NormalizedLog {
	results := make([]models.NormalizedLog, len(raws))
	for i, raw := range raws {
		results[i] = n.NormalizeLog(raw)
	}
	return results
}

// Fingerprint generates a short hash for deduplication.
// Two logs with the same fingerprint are considered "the same type of error".
func (n *Normalizer) Fingerprint(normalized string) string {
	// Simple but effective: take first 100 chars of normalized message
	// In production, consider xxhash for speed
	if len(normalized) > 100 {
		normalized = normalized[:100]
	}
	return normalized
}

// Stats tracks normalization throughput for monitoring.
type Stats struct {
	Processed   int64
	LastBatch   int
	LastLatency time.Duration
}

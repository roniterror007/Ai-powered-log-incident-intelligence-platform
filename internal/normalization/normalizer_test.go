package normalization

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNormalizeIPv4(t *testing.T) {
	n := New()
	input := "Connection from 192.168.1.50 failed"
	expected := "connection from <IP> failed"

	result := n.NormalizeMessage(input)
	assert.Equal(t, expected, result)
}

func TestNormalizeTimestamp(t *testing.T) {
	n := New()
	input := "Error at 2024-04-04T10:30:00Z"
	expected := "error at <TIMESTAMP>"

	result := n.NormalizeMessage(input)
	assert.Equal(t, expected, result)
}

func TestNormalizeNumbers(t *testing.T) {
	n := New()
	input := "Timeout after 30000ms and 5 retries"
	expected := "timeout after <NUM>ms and <NUM> retries"

	result := n.NormalizeMessage(input)
	assert.Equal(t, expected, result)
}
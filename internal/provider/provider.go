// Package provider adapts upstream LLM APIs to the gateway's OpenAI-compatible types.
package provider

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/jatin4114/llm-gateway/internal/types"
)

// Provider is one upstream API. Implementations must be safe for concurrent use.
type Provider interface {
	Name() string
	Chat(ctx context.Context, req *types.ChatRequest) (*types.ChatResponse, error)
	ChatStream(ctx context.Context, req *types.ChatRequest) (Stream, error)
}

// Stream yields chunks until Recv returns io.EOF.
type Stream interface {
	Recv() (*types.StreamChunk, error)
	Close() error
}

// Error is an upstream failure. Retriable errors trigger fallback to the next
// target and count against the circuit breaker; non-retriable ones (bad request,
// auth) are returned to the client as-is because another provider won't help.
type Error struct {
	Provider   string
	StatusCode int
	Message    string
	Retriable  bool
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s: upstream status %d: %s", e.Provider, e.StatusCode, e.Message)
}

// IsRetriable reports whether trying another target could succeed.
func IsRetriable(err error) bool {
	if err == nil {
		return false
	}
	var pe *Error
	if errors.As(err, &pe) {
		return pe.Retriable
	}
	if errors.Is(err, context.Canceled) {
		return false // client went away; don't burn other providers
	}
	// Network errors, timeouts, truncated bodies: another target may well work.
	return true
}

func retriableStatus(code int) bool {
	return code == http.StatusTooManyRequests || code == http.StatusRequestTimeout || code >= 500
}

func errorFromResponse(provider string, resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	return &Error{
		Provider:   provider,
		StatusCode: resp.StatusCode,
		Message:    strings.TrimSpace(string(body)),
		Retriable:  retriableStatus(resp.StatusCode),
	}
}

// sseReader reads "data:" payloads from a server-sent-events body.
type sseReader struct {
	r *bufio.Reader
}

func newSSEReader(r io.Reader) *sseReader {
	return &sseReader{r: bufio.NewReaderSize(r, 64<<10)}
}

// Next returns the next data payload, skipping comments, event names and blank lines.
func (s *sseReader) Next() ([]byte, error) {
	for {
		line, err := s.r.ReadBytes('\n')
		if len(line) == 0 && err != nil {
			return nil, err
		}
		line = bytes.TrimRight(line, "\r\n")
		if bytes.HasPrefix(line, []byte("data:")) {
			return bytes.TrimSpace(line[len("data:"):]), nil
		}
		if err != nil {
			return nil, err
		}
	}
}

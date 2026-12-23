package provider

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jatin4114/llm-gateway/internal/types"
)

// Mock is an in-process provider for local demos, tests and load testing the
// gateway itself without paying for (or being rate limited by) real upstreams.
// It echoes the last user message back.
type Mock struct {
	name        string
	latency     time.Duration
	failureRate float64
	calls       atomic.Int64
	// FailNext forces the next N calls to fail with a retriable 503 (tests).
	FailNext atomic.Int64
}

func NewMock(name string, latency time.Duration, failureRate float64) *Mock {
	return &Mock{name: name, latency: latency, failureRate: failureRate}
}

func (m *Mock) Name() string { return m.name }
func (m *Mock) Calls() int64 { return m.calls.Load() }

func (m *Mock) maybeFail(ctx context.Context) error {
	m.calls.Add(1)
	if m.latency > 0 {
		select {
		case <-time.After(m.latency):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if m.FailNext.Load() > 0 {
		m.FailNext.Add(-1)
		return &Error{Provider: m.name, StatusCode: 503, Message: "mock forced failure", Retriable: true}
	}
	if m.failureRate > 0 && rand.Float64() < m.failureRate {
		return &Error{Provider: m.name, StatusCode: 503, Message: "mock random failure", Retriable: true}
	}
	return nil
}

func reply(req *types.ChatRequest) string {
	last := ""
	for _, msg := range req.Messages {
		if msg.Role == "user" {
			last = msg.Content
		}
	}
	return "echo: " + last
}

func approxTokens(s string) int { return len(s)/4 + 1 }

func promptTokens(req *types.ChatRequest) int {
	n := 0
	for _, msg := range req.Messages {
		n += approxTokens(msg.Content) + 4
	}
	return n
}

func (m *Mock) Chat(ctx context.Context, req *types.ChatRequest) (*types.ChatResponse, error) {
	if err := m.maybeFail(ctx); err != nil {
		return nil, err
	}
	text := reply(req)
	pt, ct := promptTokens(req), approxTokens(text)
	return &types.ChatResponse{
		ID:      fmt.Sprintf("mock-%d", m.calls.Load()),
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   req.Model,
		Choices: []types.Choice{{Message: types.ChatMessage{Role: "assistant", Content: text}, FinishReason: "stop"}},
		Usage:   types.Usage{PromptTokens: pt, CompletionTokens: ct, TotalTokens: pt + ct},
	}, nil
}

func (m *Mock) ChatStream(ctx context.Context, req *types.ChatRequest) (Stream, error) {
	if err := m.maybeFail(ctx); err != nil {
		return nil, err
	}
	text := reply(req)
	words := strings.SplitAfter(text, " ")
	return &mockStream{
		ctx:   ctx,
		id:    fmt.Sprintf("mock-%d", m.calls.Load()),
		model: req.Model,
		words: words,
		usage: types.Usage{PromptTokens: promptTokens(req), CompletionTokens: approxTokens(text)},
	}, nil
}

type mockStream struct {
	ctx   context.Context
	id    string
	model string
	words []string
	i     int
	usage types.Usage
}

func (s *mockStream) Recv() (*types.StreamChunk, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	c := &types.StreamChunk{ID: s.id, Object: "chat.completion.chunk", Created: time.Now().Unix(), Model: s.model}
	switch {
	case s.i == 0:
		c.Choices = []types.StreamChoice{{Delta: types.Delta{Role: "assistant"}}}
	case s.i <= len(s.words):
		c.Choices = []types.StreamChoice{{Delta: types.Delta{Content: s.words[s.i-1]}}}
	case s.i == len(s.words)+1:
		stop := "stop"
		c.Choices = []types.StreamChoice{{FinishReason: &stop}}
	case s.i == len(s.words)+2:
		u := s.usage
		u.TotalTokens = u.PromptTokens + u.CompletionTokens
		c.Choices = []types.StreamChoice{}
		c.Usage = &u
	default:
		return nil, io.EOF
	}
	s.i++
	return c, nil
}

func (s *mockStream) Close() error { return nil }

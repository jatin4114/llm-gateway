package provider

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jatin4114/llm-gateway/internal/types"
)

func collect(t *testing.T, s Stream) (string, *types.Usage, string) {
	t.Helper()
	var text strings.Builder
	var usage *types.Usage
	finish := ""
	for {
		c, err := s.Recv()
		if err == io.EOF {
			return text.String(), usage, finish
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, ch := range c.Choices {
			text.WriteString(ch.Delta.Content)
			if ch.FinishReason != nil {
				finish = *ch.FinishReason
			}
		}
		if c.Usage != nil {
			usage = c.Usage
		}
	}
}

func TestAnthropicTranslation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-api-key") != "secret" || r.Header.Get("anthropic-version") == "" {
			w.WriteHeader(401)
			return
		}
		var body anthropicRequest
		json.NewDecoder(r.Body).Decode(&body)
		if body.System != "be brief" || len(body.Messages) != 1 || body.MaxTokens != anthropicDefaultMaxTk {
			t.Errorf("bad translation: %+v", body)
		}
		if body.Stream {
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, `event: message_start
data: {"type":"message_start","message":{"id":"msg_1","model":"claude-test","usage":{"input_tokens":12}}}

event: ping
data: {"type":"ping"}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hel"}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"lo"}}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":{"output_tokens":3}}

event: message_stop
data: {"type":"message_stop"}

`)
			return
		}
		io.WriteString(w, `{"id":"msg_1","model":"claude-test","content":[{"type":"text","text":"Hello"}],"stop_reason":"end_turn","usage":{"input_tokens":12,"output_tokens":3}}`)
	}))
	defer srv.Close()

	p := NewAnthropic("anthropic", srv.URL, "secret", srv.Client())
	req := &types.ChatRequest{Model: "claude-test", Messages: []types.ChatMessage{
		{Role: "system", Content: "be brief"}, {Role: "user", Content: "hi"},
	}}

	resp, err := p.Chat(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Choices[0].Message.Content != "Hello" || resp.Choices[0].FinishReason != "stop" || resp.Usage.TotalTokens != 15 {
		t.Fatalf("bad response: %+v", resp)
	}

	s, err := p.ChatStream(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	text, usage, finish := collect(t, s)
	if text != "Hello" || finish != "length" || usage == nil || usage.PromptTokens != 12 || usage.CompletionTokens != 3 {
		t.Fatalf("stream: text=%q finish=%q usage=%+v", text, finish, usage)
	}
}

func TestOpenAIStreamAndErrors(t *testing.T) {
	status := 200
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status != 200 {
			w.WriteHeader(status)
			io.WriteString(w, `{"error":"nope"}`)
			return
		}
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		if body["stream_options"] == nil {
			t.Error("stream_options.include_usage not requested")
		}
		io.WriteString(w, "data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi\"},\"finish_reason\":null}]}\n\n"+
			": keep-alive comment\n\n"+
			"data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"+
			"data: {\"id\":\"1\",\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":1,\"total_tokens\":6}}\n\n"+
			"data: [DONE]\n\n")
	}))
	defer srv.Close()
	p := NewOpenAI("openai", srv.URL, "k", srv.Client())
	req := &types.ChatRequest{Model: "x", Messages: []types.ChatMessage{{Role: "user", Content: "hi"}}}

	s, err := p.ChatStream(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	text, usage, finish := collect(t, s)
	if text != "Hi" || finish != "stop" || usage.TotalTokens != 6 {
		t.Fatalf("text=%q finish=%q usage=%+v", text, finish, usage)
	}

	for code, retriable := range map[int]bool{429: true, 503: true, 400: false, 401: false} {
		status = code
		_, err := p.Chat(context.Background(), req)
		if IsRetriable(err) != retriable {
			t.Errorf("status %d: retriable=%v, want %v", code, IsRetriable(err), retriable)
		}
	}
}

func TestTruncatedStreamIsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi\"}}]}\n\n")
	}))
	defer srv.Close()
	p := NewOpenAI("openai", srv.URL, "", srv.Client())
	s, _ := p.ChatStream(context.Background(), &types.ChatRequest{Model: "x"})
	s.Recv()
	if _, err := s.Recv(); err != io.ErrUnexpectedEOF {
		t.Fatalf("want ErrUnexpectedEOF for stream without [DONE], got %v", err)
	}
}

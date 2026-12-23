package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/jatin4114/llm-gateway/internal/types"
)

const (
	anthropicVersion      = "2023-06-01"
	anthropicDefaultMaxTk = 1024
)

// Anthropic adapts the Anthropic Messages API to OpenAI-style requests.
type Anthropic struct {
	name    string
	baseURL string
	apiKey  string
	client  *http.Client
}

func NewAnthropic(name, baseURL, apiKey string, client *http.Client) *Anthropic {
	if baseURL == "" {
		baseURL = "https://api.anthropic.com"
	}
	return &Anthropic{name: name, baseURL: strings.TrimRight(baseURL, "/"), apiKey: apiKey, client: client}
}

func (p *Anthropic) Name() string { return p.name }

type anthropicMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type anthropicRequest struct {
	Model         string             `json:"model"`
	System        string             `json:"system,omitempty"`
	Messages      []anthropicMessage `json:"messages"`
	MaxTokens     int                `json:"max_tokens"`
	Temperature   *float64           `json:"temperature,omitempty"`
	TopP          *float64           `json:"top_p,omitempty"`
	StopSequences []string           `json:"stop_sequences,omitempty"`
	Stream        bool               `json:"stream,omitempty"`
}

type anthropicUsage struct {
	InputTokens  int `json:"input_tokens"`
	OutputTokens int `json:"output_tokens"`
}

type anthropicResponse struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	StopReason string         `json:"stop_reason"`
	Usage      anthropicUsage `json:"usage"`
}

// toAnthropic maps OpenAI messages: system messages are lifted into the
// top-level "system" field, which is how the Messages API expects them.
func toAnthropic(req *types.ChatRequest, stream bool) anthropicRequest {
	out := anthropicRequest{
		Model:         req.Model,
		MaxTokens:     anthropicDefaultMaxTk,
		Temperature:   req.Temperature,
		TopP:          req.TopP,
		StopSequences: req.Stop,
		Stream:        stream,
	}
	if req.MaxTokens != nil {
		out.MaxTokens = *req.MaxTokens
	}
	var system []string
	for _, m := range req.Messages {
		if m.Role == "system" || m.Role == "developer" {
			system = append(system, m.Content)
			continue
		}
		out.Messages = append(out.Messages, anthropicMessage{Role: m.Role, Content: m.Content})
	}
	out.System = strings.Join(system, "\n\n")
	return out
}

func mapStopReason(r string) string {
	switch r {
	case "max_tokens":
		return "length"
	case "tool_use":
		return "tool_calls"
	case "refusal":
		return "content_filter"
	default:
		return "stop"
	}
}

func (p *Anthropic) do(ctx context.Context, body anthropicRequest) (*http.Response, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, p.baseURL+"/v1/messages", bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("x-api-key", p.apiKey)
	httpReq.Header.Set("anthropic-version", anthropicVersion)
	resp, err := p.client.Do(httpReq)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		e := errorFromResponse(p.name, resp).(*Error)
		if resp.StatusCode == 529 { // Anthropic "overloaded"
			e.Retriable = true
		}
		return nil, e
	}
	return resp, nil
}

func (p *Anthropic) Chat(ctx context.Context, req *types.ChatRequest) (*types.ChatResponse, error) {
	resp, err := p.do(ctx, toAnthropic(req, false))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var ar anthropicResponse
	if err := json.NewDecoder(resp.Body).Decode(&ar); err != nil {
		return nil, fmt.Errorf("%s: decode response: %w", p.name, err)
	}
	var text strings.Builder
	for _, c := range ar.Content {
		if c.Type == "text" {
			text.WriteString(c.Text)
		}
	}
	return &types.ChatResponse{
		ID:      ar.ID,
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   ar.Model,
		Choices: []types.Choice{{
			Message:      types.ChatMessage{Role: "assistant", Content: text.String()},
			FinishReason: mapStopReason(ar.StopReason),
		}},
		Usage: types.Usage{
			PromptTokens:     ar.Usage.InputTokens,
			CompletionTokens: ar.Usage.OutputTokens,
			TotalTokens:      ar.Usage.InputTokens + ar.Usage.OutputTokens,
		},
	}, nil
}

func (p *Anthropic) ChatStream(ctx context.Context, req *types.ChatRequest) (Stream, error) {
	resp, err := p.do(ctx, toAnthropic(req, true))
	if err != nil {
		return nil, err
	}
	return &anthropicStream{name: p.name, body: resp.Body, sse: newSSEReader(resp.Body), created: time.Now().Unix()}, nil
}

type anthropicEvent struct {
	Type    string `json:"type"`
	Message *struct {
		ID    string         `json:"id"`
		Model string         `json:"model"`
		Usage anthropicUsage `json:"usage"`
	} `json:"message"`
	Delta *struct {
		Type       string `json:"type"`
		Text       string `json:"text"`
		StopReason string `json:"stop_reason"`
	} `json:"delta"`
	Usage *anthropicUsage `json:"usage"`
	Error *struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

// anthropicStream translates Anthropic's typed SSE events into OpenAI chunks.
type anthropicStream struct {
	name    string
	body    io.ReadCloser
	sse     *sseReader
	id      string
	model   string
	created int64
	usage   types.Usage
	done    bool
}

func (s *anthropicStream) chunk(delta types.Delta, finish *string) *types.StreamChunk {
	return &types.StreamChunk{
		ID: s.id, Object: "chat.completion.chunk", Created: s.created, Model: s.model,
		Choices: []types.StreamChoice{{Delta: delta, FinishReason: finish}},
	}
}

func (s *anthropicStream) Recv() (*types.StreamChunk, error) {
	if s.done {
		return nil, io.EOF
	}
	for {
		data, err := s.sse.Next()
		if err != nil {
			if err == io.EOF {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		var ev anthropicEvent
		if err := json.Unmarshal(data, &ev); err != nil {
			return nil, fmt.Errorf("%s: decode event: %w", s.name, err)
		}
		switch ev.Type {
		case "message_start":
			if ev.Message != nil {
				s.id, s.model = ev.Message.ID, ev.Message.Model
				s.usage.PromptTokens = ev.Message.Usage.InputTokens
			}
			return s.chunk(types.Delta{Role: "assistant"}, nil), nil
		case "content_block_delta":
			if ev.Delta != nil && ev.Delta.Type == "text_delta" && ev.Delta.Text != "" {
				return s.chunk(types.Delta{Content: ev.Delta.Text}, nil), nil
			}
		case "message_delta":
			if ev.Usage != nil {
				s.usage.CompletionTokens = ev.Usage.OutputTokens
			}
			if ev.Delta != nil && ev.Delta.StopReason != "" {
				reason := mapStopReason(ev.Delta.StopReason)
				return s.chunk(types.Delta{}, &reason), nil
			}
		case "message_stop":
			s.done = true
			s.usage.TotalTokens = s.usage.PromptTokens + s.usage.CompletionTokens
			c := s.chunk(types.Delta{}, nil)
			c.Choices = []types.StreamChoice{}
			u := s.usage
			c.Usage = &u
			return c, nil
		case "error":
			msg := "stream error"
			if ev.Error != nil {
				msg = ev.Error.Type + ": " + ev.Error.Message
			}
			return nil, &Error{Provider: s.name, StatusCode: 500, Message: msg, Retriable: true}
		}
		// ping, content_block_start/stop, non-text deltas: skip.
	}
}

func (s *anthropicStream) Close() error { return s.body.Close() }

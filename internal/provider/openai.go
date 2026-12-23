package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/jatin4114/llm-gateway/internal/types"
)

// OpenAI speaks the OpenAI Chat Completions API. Because that API is the de
// facto standard, this one adapter also covers Ollama, vLLM, Groq, Together, etc.
type OpenAI struct {
	name    string
	baseURL string
	apiKey  string
	client  *http.Client
}

func NewOpenAI(name, baseURL, apiKey string, client *http.Client) *OpenAI {
	return &OpenAI{name: name, baseURL: strings.TrimRight(baseURL, "/"), apiKey: apiKey, client: client}
}

func (p *OpenAI) Name() string { return p.name }

type openAIWireRequest struct {
	*types.ChatRequest
	StreamOptions *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options,omitempty"`
}

func (p *OpenAI) do(ctx context.Context, req *types.ChatRequest) (*http.Response, error) {
	wire := openAIWireRequest{ChatRequest: req}
	if req.Stream {
		// Ask for a final usage chunk so streamed requests are billed accurately.
		wire.StreamOptions = &struct {
			IncludeUsage bool `json:"include_usage"`
		}{IncludeUsage: true}
	}
	body, err := json.Marshal(wire)
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, p.baseURL+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if p.apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+p.apiKey)
	}
	resp, err := p.client.Do(httpReq)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, errorFromResponse(p.name, resp)
	}
	return resp, nil
}

func (p *OpenAI) Chat(ctx context.Context, req *types.ChatRequest) (*types.ChatResponse, error) {
	r := req.Clone()
	r.Stream = false
	resp, err := p.do(ctx, r)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out types.ChatResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("%s: decode response: %w", p.name, err)
	}
	return &out, nil
}

func (p *OpenAI) ChatStream(ctx context.Context, req *types.ChatRequest) (Stream, error) {
	r := req.Clone()
	r.Stream = true
	resp, err := p.do(ctx, r)
	if err != nil {
		return nil, err
	}
	return &openAIStream{name: p.name, body: resp.Body, sse: newSSEReader(resp.Body)}, nil
}

type openAIStream struct {
	name string
	body io.ReadCloser
	sse  *sseReader
}

func (s *openAIStream) Recv() (*types.StreamChunk, error) {
	for {
		data, err := s.sse.Next()
		if err != nil {
			if err == io.EOF {
				return nil, io.ErrUnexpectedEOF // stream ended without [DONE]
			}
			return nil, err
		}
		if string(data) == "[DONE]" {
			return nil, io.EOF
		}
		if len(data) == 0 {
			continue
		}
		var chunk types.StreamChunk
		if err := json.Unmarshal(data, &chunk); err != nil {
			return nil, fmt.Errorf("%s: decode chunk: %w", s.name, err)
		}
		return &chunk, nil
	}
}

func (s *openAIStream) Close() error { return s.body.Close() }

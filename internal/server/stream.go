package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/jatin4114/llm-gateway/internal/router"
	"github.com/jatin4114/llm-gateway/internal/types"
)

type sseWriter struct {
	w       http.ResponseWriter
	flusher http.Flusher
}

func newSSEWriter(w http.ResponseWriter) *sseWriter {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no") // stop nginx-style proxies from buffering tokens
	w.WriteHeader(http.StatusOK)
	f, _ := w.(http.Flusher)
	return &sseWriter{w: w, flusher: f}
}

func (s *sseWriter) send(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if _, err := io.WriteString(s.w, "data: "+string(b)+"\n\n"); err != nil {
		return err
	}
	if s.flusher != nil {
		s.flusher.Flush()
	}
	return nil
}

func (s *sseWriter) done() {
	io.WriteString(s.w, "data: [DONE]\n\n")
	if s.flusher != nil {
		s.flusher.Flush()
	}
}

func (s *Server) streamChat(ctx context.Context, w http.ResponseWriter, st *requestState, route *router.Route, cacheable bool, key string) {
	stream, res, err := s.Router.ChatStream(ctx, route, st.req)
	st.result = res
	setRouteHeaders(w, res)
	if err != nil {
		// Nothing has been sent yet, so this can still be a normal JSON error.
		status, code := upstreamError(err)
		st.status, st.errMsg = status, err.Error()
		writeError(w, status, code, err.Error())
		return
	}
	defer stream.Close()

	out := newSSEWriter(w)
	st.status = http.StatusOK
	var (
		content strings.Builder
		finish  string
		gotUse  bool
		respID  string
		model   string
	)
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			// Headers are already sent: report the failure in-band and stop.
			// The request is still billed for what was streamed.
			st.errMsg = err.Error()
			if ctx.Err() == nil {
				st.status = http.StatusBadGateway
				out.send(types.ErrorBody{Error: types.ErrorDetail{Message: "upstream stream failed", Type: "upstream_error"}})
			} else {
				st.status = 499
			}
			break
		}
		respID, model = chunk.ID, chunk.Model
		for _, c := range chunk.Choices {
			if c.Delta.Content != "" {
				if st.ttft == 0 {
					st.ttft = time.Since(st.start)
				}
				content.WriteString(c.Delta.Content)
			}
			if c.FinishReason != nil {
				finish = *c.FinishReason
			}
		}
		if chunk.Usage != nil {
			st.usage, gotUse = *chunk.Usage, true
		}
		if err := out.send(chunk); err != nil {
			st.status, st.errMsg = 499, "client disconnected"
			break
		}
	}
	if !gotUse {
		// Upstream didn't report usage: estimate so the request is still metered.
		st.usage = types.Usage{PromptTokens: st.estimate, CompletionTokens: len(content.String())/4 + 1}
		st.usage.TotalTokens = st.usage.PromptTokens + st.usage.CompletionTokens
	}
	if st.status != http.StatusOK {
		return
	}
	out.done()
	if cacheable && finish == "stop" {
		s.storeCache(key, &types.ChatResponse{
			ID: respID, Object: "chat.completion", Created: time.Now().Unix(), Model: model,
			Choices: []types.Choice{{Message: types.ChatMessage{Role: "assistant", Content: content.String()}, FinishReason: finish}},
			Usage:   st.usage,
		})
	}
}

// writeCachedStream replays a cached completion as an SSE stream so streaming
// clients get cache hits too.
func writeCachedStream(w http.ResponseWriter, resp *types.ChatResponse) {
	out := newSSEWriter(w)
	base := types.StreamChunk{ID: resp.ID, Object: "chat.completion.chunk", Created: time.Now().Unix(), Model: resp.Model}
	text, finish := "", "stop"
	if len(resp.Choices) > 0 {
		text, finish = resp.Choices[0].Message.Content, resp.Choices[0].FinishReason
	}
	c := base
	c.Choices = []types.StreamChoice{{Delta: types.Delta{Role: "assistant", Content: text}}}
	out.send(c)
	c = base
	c.Choices = []types.StreamChoice{{FinishReason: &finish}}
	out.send(c)
	c = base
	u := resp.Usage
	c.Choices, c.Usage = []types.StreamChoice{}, &u
	out.send(c)
	out.done()
}

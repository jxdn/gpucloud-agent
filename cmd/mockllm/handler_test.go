package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// flushRecorder records the body each time the handler flushes, so tests can
// check that every SSE event is flushed on its own.
type flushRecorder struct {
	*httptest.ResponseRecorder
	flushed []string
}

func (f *flushRecorder) Flush() {
	f.flushed = append(f.flushed, f.Body.String())
	f.ResponseRecorder.Flush()
}

func newRecorder() *flushRecorder { return &flushRecorder{ResponseRecorder: httptest.NewRecorder()} }

func do(t *testing.T, h http.Handler, method, path, body string) *flushRecorder {
	t.Helper()
	return doCtx(t, context.Background(), h, method, path, body)
}

func doCtx(t *testing.T, ctx context.Context, h http.Handler, method, path, body string) *flushRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := newRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// sseEvents splits an SSE body into the payloads of its "data:" events and
// fails on anything that is not "data: <payload>\n\n".
func sseEvents(t *testing.T, body string) []string {
	t.Helper()
	require.True(t, strings.HasSuffix(body, "\n\n"), "body must end with a blank line: %q", body)
	var out []string
	for _, ev := range strings.Split(strings.TrimSuffix(body, "\n\n"), "\n\n") {
		require.True(t, strings.HasPrefix(ev, "data: "), "event %q", ev)
		require.NotContains(t, ev, "\n", "event %q spans lines", ev)
		out = append(out, strings.TrimPrefix(ev, "data: "))
	}
	return out
}

func TestHealth(t *testing.T) {
	h := newHandler("m", 0)
	rec := do(t, h, http.MethodGet, "/health", "")
	require.Equal(t, http.StatusOK, rec.Code)
	require.JSONEq(t, `{"status":"ok"}`, rec.Body.String())

	require.Equal(t, http.StatusOK, do(t, h, http.MethodHead, "/health", "").Code)
}

func TestModels(t *testing.T) {
	rec := do(t, newHandler("qwen-echo", 0), http.MethodGet, "/v1/models", "")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	require.JSONEq(t, `{"object":"list","data":[{"id":"qwen-echo","object":"model"}]}`, rec.Body.String())
}

func TestChatCompletionNonStream(t *testing.T) {
	body := `{"model":"whatever","temperature":0.2,"messages":[
		{"role":"system","content":"be brief"},
		{"role":"user","content":"first question"},
		{"role":"assistant","content":"first answer"},
		{"role":"user","content":"  hello   mock\tworld "}]}`
	rec := do(t, newHandler("echo", 0), http.MethodPost, "/v1/chat/completions", body)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "application/json", rec.Header().Get("Content-Type"))

	var got chatResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	require.True(t, strings.HasPrefix(got.ID, "chatcmpl-"), got.ID)
	require.Equal(t, "chat.completion", got.Object)
	require.Positive(t, got.Created)
	require.Equal(t, "echo", got.Model, "responses name the served model, not the requested one")
	require.Len(t, got.Choices, 1)
	require.Equal(t, 0, got.Choices[0].Index)
	require.Equal(t, assistantMsg{Role: "assistant", Content: "hello mock world"}, got.Choices[0].Message)
	require.Equal(t, "stop", got.Choices[0].FinishReason)
	// Token counts are word counts: 2+2+2+3 prompt words, 3 reply words.
	require.Equal(t, usage{PromptTokens: 9, CompletionTokens: 3, TotalTokens: 12}, got.Usage)
}

func TestChatCompletionContentParts(t *testing.T) {
	body := `{"messages":[{"role":"user","content":[
		{"type":"text","text":"describe"},
		{"type":"image_url","image_url":{"url":"https://example.test/x.png"}},
		{"type":"text","text":"this picture"}]}]}`
	rec := do(t, newHandler("echo", 0), http.MethodPost, "/v1/chat/completions", body)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var got chatResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	require.Equal(t, "describe this picture", got.Choices[0].Message.Content)
}

func TestChatCompletionStream(t *testing.T) {
	body := `{"model":"echo","stream":true,"messages":[{"role":"user","content":"one two three four"}]}`
	rec := do(t, newHandler("echo", time.Millisecond), http.MethodPost, "/v1/chat/completions", body)

	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "text/event-stream", rec.Header().Get("Content-Type"))
	require.Equal(t, "no-cache", rec.Header().Get("Cache-Control"))

	events := sseEvents(t, rec.Body.String())
	require.Len(t, events, 5, "one chunk per word plus [DONE]")
	require.Equal(t, "[DONE]", events[len(events)-1])

	var text strings.Builder
	var id string
	for i, ev := range events[:4] {
		var c chatChunk
		require.NoError(t, json.Unmarshal([]byte(ev), &c), ev)
		require.Equal(t, "chat.completion.chunk", c.Object)
		require.Equal(t, "echo", c.Model)
		require.True(t, strings.HasPrefix(c.ID, "chatcmpl-"), c.ID)
		if i == 0 {
			id = c.ID
			require.Equal(t, "assistant", c.Choices[0].Delta.Role)
		} else {
			require.Equal(t, id, c.ID, "all chunks share one id")
			require.Empty(t, c.Choices[0].Delta.Role)
		}
		require.Len(t, c.Choices, 1)
		if i < 3 {
			require.Nil(t, c.Choices[0].FinishReason, "chunk %d", i)
		} else {
			require.NotNil(t, c.Choices[0].FinishReason)
			require.Equal(t, "stop", *c.Choices[0].FinishReason)
		}
		text.WriteString(c.Choices[0].Delta.Content)
	}
	require.Equal(t, "one two three four", text.String())

	// Every event, [DONE] included, is flushed as soon as it is written.
	require.Len(t, rec.flushed, 5)
	for i, snapshot := range rec.flushed {
		require.Len(t, sseEvents(t, snapshot), i+1, "flush %d", i)
	}
}

func TestChatCompletionStreamFinishReasonIsNull(t *testing.T) {
	body := `{"stream":true,"messages":[{"role":"user","content":"a b"}]}`
	rec := do(t, newHandler("echo", 0), http.MethodPost, "/v1/chat/completions", body)
	events := sseEvents(t, rec.Body.String())
	require.Contains(t, events[0], `"finish_reason":null`)
	require.Contains(t, events[1], `"finish_reason":"stop"`)
}

func TestChatCompletionStreamEmptyMessage(t *testing.T) {
	body := `{"stream":true,"messages":[{"role":"user","content":""}]}`
	rec := do(t, newHandler("echo", time.Hour), http.MethodPost, "/v1/chat/completions", body)
	events := sseEvents(t, rec.Body.String())
	require.Len(t, events, 2, "an empty reply still sends one chunk with finish_reason, then [DONE]")
	var c chatChunk
	require.NoError(t, json.Unmarshal([]byte(events[0]), &c))
	require.Empty(t, c.Choices[0].Delta.Content)
	require.Equal(t, "stop", *c.Choices[0].FinishReason)
	require.Equal(t, "[DONE]", events[1])
}

func TestStreamSleepsBetweenChunks(t *testing.T) {
	const delay = 30 * time.Millisecond
	body := `{"stream":true,"messages":[{"role":"user","content":"a b c"}]}`
	start := time.Now()
	rec := do(t, newHandler("echo", delay), http.MethodPost, "/v1/chat/completions", body)
	require.GreaterOrEqual(t, time.Since(start), 2*delay, "two pauses between three chunks")
	require.Len(t, sseEvents(t, rec.Body.String()), 4)
}

func TestStreamStopsWhenClientGoesAway(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	body := `{"stream":true,"messages":[{"role":"user","content":"a b c"}]}`
	rec := doCtx(t, ctx, newHandler("echo", time.Hour), http.MethodPost, "/v1/chat/completions", body)
	events := sseEvents(t, rec.Body.String())
	require.Len(t, events, 1, "only the first chunk, no [DONE]")
	require.NotEqual(t, "[DONE]", events[0])
}

func TestCompletionNonStream(t *testing.T) {
	rec := do(t, newHandler("echo", 0), http.MethodPost, "/v1/completions", `{"model":"x","prompt":"Once upon a time","max_tokens":5}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var got completionResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	require.True(t, strings.HasPrefix(got.ID, "cmpl-"), got.ID)
	require.Equal(t, "text_completion", got.Object)
	require.Equal(t, "echo", got.Model)
	require.Positive(t, got.Created)
	require.Len(t, got.Choices, 1)
	require.Equal(t, "Once upon a time", got.Choices[0].Text)
	require.Equal(t, "stop", *got.Choices[0].FinishReason)
	require.Equal(t, &usage{PromptTokens: 4, CompletionTokens: 4, TotalTokens: 8}, got.Usage)
	require.Contains(t, rec.Body.String(), `"logprobs":null`)
}

func TestCompletionPromptArray(t *testing.T) {
	rec := do(t, newHandler("echo", 0), http.MethodPost, "/v1/completions", `{"prompt":["ignored","the last one"]}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var got completionResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	require.Equal(t, "the last one", got.Choices[0].Text)
}

func TestCompletionStream(t *testing.T) {
	rec := do(t, newHandler("echo", 0), http.MethodPost, "/v1/completions", `{"prompt":"red green blue","stream":true}`)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "text/event-stream", rec.Header().Get("Content-Type"))

	events := sseEvents(t, rec.Body.String())
	require.Len(t, events, 4)
	require.Equal(t, "[DONE]", events[3])
	var text strings.Builder
	for i, ev := range events[:3] {
		var c completionResponse
		require.NoError(t, json.Unmarshal([]byte(ev), &c), ev)
		require.Equal(t, "text_completion", c.Object)
		require.Nil(t, c.Usage)
		require.Equal(t, i == 2, c.Choices[0].FinishReason != nil, "only the last chunk finishes")
		text.WriteString(c.Choices[0].Text)
	}
	require.Equal(t, "red green blue", text.String())
	require.Len(t, rec.flushed, 4)
}

func TestBadRequests(t *testing.T) {
	big := `{"prompt":"` + strings.Repeat("x", maxBodyBytes) + `"}`
	tests := []struct {
		name, method, path, body string
		status                   int
		code, allow              string
	}{
		{"models POST", http.MethodPost, "/v1/models", "", 405, "method_not_allowed", "GET, HEAD"},
		{"health DELETE", http.MethodDelete, "/health", "", 405, "method_not_allowed", "GET, HEAD"},
		{"chat GET", http.MethodGet, "/v1/chat/completions", "", 405, "method_not_allowed", "POST"},
		{"completions PUT", http.MethodPut, "/v1/completions", "{}", 405, "method_not_allowed", "POST"},
		{"unknown path", http.MethodGet, "/v1/embeddings", "", 404, "not_found", ""},
		{"chat bad JSON", http.MethodPost, "/v1/chat/completions", `{"messages":[`, 400, "invalid_json", ""},
		{"chat empty body", http.MethodPost, "/v1/chat/completions", ``, 400, "invalid_json", ""},
		{"chat wrong type", http.MethodPost, "/v1/chat/completions", `{"messages":"hi"}`, 400, "invalid_json", ""},
		{"chat trailing data", http.MethodPost, "/v1/chat/completions", `{"messages":[]} {}`, 400, "invalid_json", ""},
		{"chat no messages", http.MethodPost, "/v1/chat/completions", `{"messages":[]}`, 400, "invalid_request", ""},
		{"chat no user message", http.MethodPost, "/v1/chat/completions", `{"messages":[{"role":"system","content":"x"}]}`, 400, "invalid_request", ""},
		{"chat bad content", http.MethodPost, "/v1/chat/completions", `{"messages":[{"role":"user","content":42}]}`, 400, "invalid_request", ""},
		{"completions bad JSON", http.MethodPost, "/v1/completions", `not json`, 400, "invalid_json", ""},
		{"completions no prompt", http.MethodPost, "/v1/completions", `{}`, 400, "invalid_request", ""},
		{"completions empty prompt list", http.MethodPost, "/v1/completions", `{"prompt":[]}`, 400, "invalid_request", ""},
		{"completions bad prompt", http.MethodPost, "/v1/completions", `{"prompt":{"a":1}}`, 400, "invalid_request", ""},
		{"body too large", http.MethodPost, "/v1/completions", big, 413, "request_too_large", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := do(t, newHandler("echo", 0), tt.method, tt.path, tt.body)
			require.Equal(t, tt.status, rec.Code, rec.Body.String())
			require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
			require.Equal(t, tt.allow, rec.Header().Get("Allow"))
			var got errorBody
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got), rec.Body.String())
			require.Equal(t, tt.code, got.Error.Code)
			require.Equal(t, "invalid_request_error", got.Error.Type)
			require.NotEmpty(t, got.Error.Message)
			require.Contains(t, rec.Body.String(), `"param":null`)
		})
	}
}

package main

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// maxBodyBytes caps request bodies; the mock never needs more.
const maxBodyBytes = 1 << 20

// handler serves the OpenAI-compatible routes of spec 09 §11.5.
type handler struct {
	model string
	delay time.Duration // pause between SSE chunks
	now   func() time.Time
}

// newHandler returns the mockllm routes. Unknown paths get 404 and wrong
// methods 405, both with an OpenAI-shaped error body.
func newHandler(model string, delay time.Duration) http.Handler {
	h := &handler{model: model, delay: delay, now: time.Now}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", only(http.MethodGet, h.health))
	mux.HandleFunc("/v1/models", only(http.MethodGet, h.models))
	mux.HandleFunc("/v1/chat/completions", only(http.MethodPost, h.chatCompletions))
	mux.HandleFunc("/v1/completions", only(http.MethodPost, h.completions))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "no route for "+r.URL.Path)
	})
	return mux
}

// only rejects every method but method (and HEAD for GET routes).
func only(method string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method == method || (method == http.MethodGet && r.Method == http.MethodHead) {
			next(w, r)
			return
		}
		allow := method
		if method == http.MethodGet {
			allow += ", " + http.MethodHead
		}
		w.Header().Set("Allow", allow)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "use "+method+" for "+r.URL.Path)
	}
}

func (h *handler) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

type modelList struct {
	Object string  `json:"object"`
	Data   []model `json:"data"`
}

type model struct {
	ID     string `json:"id"`
	Object string `json:"object"`
}

func (h *handler) models(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, modelList{Object: "list", Data: []model{{ID: h.model, Object: "model"}}})
}

// --- /v1/chat/completions ---

type chatRequest struct {
	Model         string         `json:"model"`
	Messages      []chatMessage  `json:"messages"`
	Stream        bool           `json:"stream"`
	StreamOptions *streamOptions `json:"stream_options"`
}

// streamOptions is OpenAI's "stream_options". OpenAI answers 400 when it is
// set without "stream": true; the mock is lenient and ignores it instead.
type streamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

// includeUsage reports whether a streamed reply should end with a usage chunk.
func includeUsage(stream bool, o *streamOptions) bool {
	return stream && o != nil && o.IncludeUsage
}

type chatMessage struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

type chatResponse struct {
	ID      string       `json:"id"`
	Object  string       `json:"object"`
	Created int64        `json:"created"`
	Model   string       `json:"model"`
	Choices []chatChoice `json:"choices"`
	Usage   usage        `json:"usage"`
}

type chatChoice struct {
	Index        int          `json:"index"`
	Message      assistantMsg `json:"message"`
	FinishReason string       `json:"finish_reason"`
}

type assistantMsg struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type chatChunk struct {
	ID      string            `json:"id"`
	Object  string            `json:"object"`
	Created int64             `json:"created"`
	Model   string            `json:"model"`
	Choices []chatChunkChoice `json:"choices"`
	Usage   json.RawMessage   `json:"usage,omitempty"` // see stream
}

type chatChunkChoice struct {
	Index        int       `json:"index"`
	Delta        chatDelta `json:"delta"`
	FinishReason *string   `json:"finish_reason"`
}

type chatDelta struct {
	Role    string `json:"role,omitempty"`
	Content string `json:"content"`
}

type usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

func (h *handler) chatCompletions(w http.ResponseWriter, r *http.Request) {
	var req chatRequest
	if !decode(w, r, &req) {
		return
	}
	if len(req.Messages) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_request", "messages must not be empty")
		return
	}
	var last string
	found, promptWords := false, 0
	for i, m := range req.Messages {
		text, err := contentText(m.Content)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", fmt.Sprintf("messages[%d].content: %v", i, err))
			return
		}
		promptWords += len(strings.Fields(text))
		if m.Role == "user" {
			last, found = text, true
		}
	}
	if !found {
		writeError(w, http.StatusBadRequest, "invalid_request", "messages must contain a user message")
		return
	}

	words := strings.Fields(last)
	id, created := "chatcmpl-"+rand.Text(), h.now().Unix()
	if !req.Stream {
		writeJSON(w, http.StatusOK, chatResponse{
			ID: id, Object: "chat.completion", Created: created, Model: h.model,
			Choices: []chatChoice{{
				Message:      assistantMsg{Role: "assistant", Content: strings.Join(words, " ")},
				FinishReason: "stop",
			}},
			Usage: newUsage(promptWords, len(words)),
		})
		return
	}
	var u *usage
	if includeUsage(req.Stream, req.StreamOptions) {
		v := newUsage(promptWords, len(words))
		u = &v
	}
	h.stream(w, r, words, u, func(i int, piece string, finish *string, usageJSON json.RawMessage) any {
		c := chatChunk{
			ID: id, Object: "chat.completion.chunk", Created: created, Model: h.model,
			Choices: []chatChunkChoice{}, Usage: usageJSON,
		}
		if i < 0 {
			return c // the usage-only chunk
		}
		delta := chatDelta{Content: piece}
		if i == 0 {
			delta.Role = "assistant"
		}
		c.Choices = append(c.Choices, chatChunkChoice{Delta: delta, FinishReason: finish})
		return c
	})
}

// contentText returns a message's text. OpenAI allows a string, null, or an
// array of parts; only the "text" parts count.
func contentText(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s, nil
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &parts); err != nil {
		return "", errors.New("must be a string or an array of content parts")
	}
	texts := make([]string, 0, len(parts))
	for _, p := range parts {
		if p.Type == "text" {
			texts = append(texts, p.Text)
		}
	}
	return strings.Join(texts, " "), nil
}

// --- /v1/completions ---

type completionRequest struct {
	Model         string          `json:"model"`
	Prompt        json.RawMessage `json:"prompt"`
	Stream        bool            `json:"stream"`
	StreamOptions *streamOptions  `json:"stream_options"`
}

type completionResponse struct {
	ID      string             `json:"id"`
	Object  string             `json:"object"`
	Created int64              `json:"created"`
	Model   string             `json:"model"`
	Choices []completionChoice `json:"choices"`
	Usage   *usage             `json:"usage,omitempty"`
}

// completionChunk is one SSE event of a streamed completion.
type completionChunk struct {
	ID      string             `json:"id"`
	Object  string             `json:"object"`
	Created int64              `json:"created"`
	Model   string             `json:"model"`
	Choices []completionChoice `json:"choices"`
	Usage   json.RawMessage    `json:"usage,omitempty"` // see stream
}

type completionChoice struct {
	Index        int     `json:"index"`
	Text         string  `json:"text"`
	Logprobs     any     `json:"logprobs"`
	FinishReason *string `json:"finish_reason"`
}

func (h *handler) completions(w http.ResponseWriter, r *http.Request) {
	var req completionRequest
	if !decode(w, r, &req) {
		return
	}
	prompt, err := promptText(req.Prompt)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "prompt: "+err.Error())
		return
	}

	words := strings.Fields(prompt)
	id, created := "cmpl-"+rand.Text(), h.now().Unix()
	if !req.Stream {
		stop := "stop"
		u := newUsage(len(words), len(words))
		writeJSON(w, http.StatusOK, completionResponse{
			ID: id, Object: "text_completion", Created: created, Model: h.model,
			Choices: []completionChoice{{Text: strings.Join(words, " "), FinishReason: &stop}},
			Usage:   &u,
		})
		return
	}
	var u *usage
	if includeUsage(req.Stream, req.StreamOptions) {
		v := newUsage(len(words), len(words))
		u = &v
	}
	h.stream(w, r, words, u, func(i int, piece string, finish *string, usageJSON json.RawMessage) any {
		c := completionChunk{
			ID: id, Object: "text_completion", Created: created, Model: h.model,
			Choices: []completionChoice{}, Usage: usageJSON,
		}
		if i >= 0 {
			c.Choices = append(c.Choices, completionChoice{Text: piece, FinishReason: finish})
		}
		return c
	})
}

// promptText accepts a string or an array of strings (the last one is echoed,
// like the last user message in chat).
func promptText(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", errors.New("is required")
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s, nil
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err != nil || len(list) == 0 {
		return "", errors.New("must be a string or a non-empty array of strings")
	}
	return list[len(list)-1], nil
}

// --- shared ---

// stream writes one SSE event per word, pausing h.delay between events, then
// "data: [DONE]". Every event is flushed at once. Pieces after the first carry
// a leading space so the client can concatenate them. An empty reply still
// sends one (empty) chunk so the client sees finish_reason "stop".
//
// chunk builds the event for word i and passes usage through as the chunk's
// "usage" field. With u nil (no stream_options.include_usage) usage is nil and
// the field is left out, so the stream is unchanged from before. With u set,
// as OpenAI and vLLM do, every content chunk carries "usage": null, and after
// the last one (the one with finish_reason) chunk(-1, "", nil, u) builds one
// more event with "choices": [] and the full usage object, before [DONE].
func (h *handler) stream(w http.ResponseWriter, r *http.Request, words []string, u *usage, chunk func(i int, piece string, finish *string, usageJSON json.RawMessage) any) {
	if len(words) == 0 {
		words = []string{""}
	}
	hdr := w.Header()
	hdr.Set("Content-Type", "text/event-stream")
	hdr.Set("Cache-Control", "no-cache")
	hdr.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	var contentUsage json.RawMessage
	if u != nil {
		contentUsage = json.RawMessage("null")
	}
	rc := http.NewResponseController(w)
	stop := "stop"
	for i, word := range words {
		if i > 0 && !h.sleep(r) {
			return // client went away
		}
		piece := word
		if i > 0 {
			piece = " " + word
		}
		var finish *string
		if i == len(words)-1 {
			finish = &stop
		}
		data, err := json.Marshal(chunk(i, piece, finish, contentUsage))
		if err != nil {
			return // cannot happen: the chunk types always marshal
		}
		if !writeEvent(w, rc, data) {
			return
		}
	}
	if u != nil {
		total, err := json.Marshal(u)
		if err != nil {
			return // cannot happen: usage always marshals
		}
		data, err := json.Marshal(chunk(-1, "", nil, total))
		if err != nil {
			return
		}
		if !writeEvent(w, rc, data) {
			return
		}
	}
	writeEvent(w, rc, []byte("[DONE]"))
}

// sleep waits h.delay; it returns false if the request was cancelled first.
func (h *handler) sleep(r *http.Request) bool {
	t := time.NewTimer(h.delay)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-r.Context().Done():
		return false
	}
}

// writeEvent writes "data: <data>\n\n" and flushes it.
func writeEvent(w io.Writer, rc *http.ResponseController, data []byte) bool {
	if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
		return false
	}
	if err := rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return false
	}
	return true
}

func newUsage(prompt, completion int) usage {
	return usage{PromptTokens: prompt, CompletionTokens: completion, TotalTokens: prompt + completion}
}

// decode reads one JSON object from the body into v. On failure it writes the
// error response and returns false. Unknown fields are ignored, as real
// clients send many (temperature, max_tokens, ...).
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	err := dec.Decode(v)
	if err == nil && dec.Decode(&struct{}{}) != io.EOF {
		err = errors.New("unexpected data after the JSON object")
	}
	if err == nil {
		return true
	}
	var tooBig *http.MaxBytesError
	if errors.As(err, &tooBig) {
		writeError(w, http.StatusRequestEntityTooLarge, "request_too_large", fmt.Sprintf("request body exceeds %d bytes", maxBodyBytes))
		return false
	}
	writeError(w, http.StatusBadRequest, "invalid_json", "request body is not valid JSON: "+err.Error())
	return false
}

type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Message string  `json:"message"`
	Type    string  `json:"type"`
	Param   *string `json:"param"`
	Code    string  `json:"code"`
}

// writeError writes an OpenAI-shaped error.
func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, errorBody{Error: errorDetail{Message: msg, Type: "invalid_request_error", Code: code}})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

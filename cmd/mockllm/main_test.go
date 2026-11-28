package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestVersion(t *testing.T) {
	var out bytes.Buffer
	require.NoError(t, run(context.Background(), []string{"--version"}, &out, io.Discard, deps{}))
	require.True(t, strings.HasPrefix(out.String(), "mockllm "), out.String())
	require.True(t, strings.HasSuffix(out.String(), ")\n"), "prints version.String(): %q", out.String())
}

func TestVersionWinsOverRuntimeArgs(t *testing.T) {
	var out bytes.Buffer
	require.NoError(t, run(context.Background(), []string{"--model-name", "echo", "--port", "8000", "--version"}, &out, io.Discard, deps{}))
	require.True(t, strings.HasPrefix(out.String(), "mockllm "), out.String())
}

func TestHelp(t *testing.T) {
	var errOut bytes.Buffer
	require.ErrorIs(t, run(context.Background(), []string{"-h"}, io.Discard, &errOut, deps{}), flag.ErrHelp)
	for _, want := range []string{"--model-name", "-port", "-version"} {
		require.Contains(t, errOut.String(), want)
	}
}

func TestBadArgs(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"unknown flag", []string{"--nope"}, "flag provided but not defined"},
		{"extra argument", []string{"serve"}, "unexpected arguments"},
		{"empty model name", []string{"--model-name", ""}, "--model-name must not be empty"},
		{"port not a number", []string{"--port", "http"}, "invalid value"},
		{"port too big", []string{"--port", "65536"}, "out of range"},
		{"port negative", []string{"--port", "-1"}, "out of range"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := run(context.Background(), tt.args, io.Discard, io.Discard, deps{})
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestListenError(t *testing.T) {
	ln, err := net.Listen("tcp", ":0")
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()
	port := ln.Addr().(*net.TCPAddr).Port

	err = run(context.Background(), []string{"--port", strconv.Itoa(port)}, io.Discard, io.Discard, deps{})
	require.ErrorContains(t, err, "listen on")
}

// startRun runs mockllm with args on a free port and returns its base URL and
// a channel with run's result.
func startRun(t *testing.T, ctx context.Context, args []string, d deps, logs io.Writer) (string, <-chan error) {
	t.Helper()
	addrc := make(chan net.Addr, 1)
	d.listening = func(a net.Addr) { addrc <- a }
	done := make(chan error, 1)
	go func() { done <- run(ctx, append(args, "--port", "0"), io.Discard, logs, d) }()
	select {
	case a := <-addrc:
		return "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(a.(*net.TCPAddr).Port)), done
	case err := <-done:
		t.Fatalf("run returned before listening: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("mockllm did not start")
	}
	return "", nil
}

// TestRunWithRuntimeArgs starts the binary's run loop with the mock runtime's
// args (spec 09 §8.1: --model-name {name} --port 8000, port 0 here) and talks
// to it over real TCP.
func TestRunWithRuntimeArgs(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logs := &syncBuffer{}
	base, done := startRun(t, ctx, []string{"--model-name", "echo"}, deps{chunkDelay: time.Millisecond}, logs)

	resp, err := http.Get(base + "/health")
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	resp, err = http.Get(base + "/v1/models")
	require.NoError(t, err)
	b, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.NoError(t, err)
	require.JSONEq(t, `{"object":"list","data":[{"id":"echo","object":"model"}]}`, string(b))

	resp, err = http.Post(base+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"echo","stream":true,"messages":[{"role":"user","content":"hi there"}]}`))
	require.NoError(t, err)
	b, err = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))
	events := sseEvents(t, string(b))
	require.Len(t, events, 3)
	require.Equal(t, "[DONE]", events[2])

	// The client may hold a spare connection it dialed but never used.
	// Shutdown treats such a connection as active for 5 s, so close it.
	http.DefaultClient.CloseIdleConnections()
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(shutdownTimeout + 5*time.Second):
		t.Fatal("run did not return after cancel")
	}
	require.Contains(t, logs.String(), `"msg":"mockllm listening"`)
	require.Contains(t, logs.String(), `"model":"echo"`)
	require.Contains(t, logs.String(), "mockllm shutting down")
}

func TestDefaultModelName(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	base, done := startRun(t, ctx, nil, deps{}, io.Discard)

	resp, err := http.Get(base + "/v1/models")
	require.NoError(t, err)
	var got modelList
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&got))
	_ = resp.Body.Close()
	require.Equal(t, "mock", got.Data[0].ID)

	cancel()
	require.NoError(t, <-done)
}

// TestGracefulShutdownFinishesStream cancels run while a stream is in flight:
// the stream still completes with [DONE] and run returns cleanly.
func TestGracefulShutdownFinishesStream(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	base, done := startRun(t, ctx, []string{"--model-name", "echo"}, deps{chunkDelay: 50 * time.Millisecond}, io.Discard)

	resp, err := http.Post(base+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"stream":true,"messages":[{"role":"user","content":"a b c d"}]}`))
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	r := bufio.NewReader(resp.Body)
	first, err := r.ReadString('\n')
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(first, "data: {"), "first event arrives before the stream ends: %q", first)

	cancel()
	rest, err := io.ReadAll(r)
	require.NoError(t, err)
	events := sseEvents(t, first+string(rest))
	require.Len(t, events, 5)
	require.Equal(t, "[DONE]", events[4])

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(shutdownTimeout + 5*time.Second):
		t.Fatal("run did not return after cancel")
	}
}

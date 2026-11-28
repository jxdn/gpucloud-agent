// Command mockllm is a tiny OpenAI-compatible inference server for tests and
// demos (spec 09 §11.5). It runs as the `mock` runtime's container, which
// passes `--model-name {name} --port 8000` (spec 09 §8.1).
//
// It echoes the last user message back, either as one OpenAI-shaped response
// or as Server-Sent Events, one chunk per word. It needs no GPU, no model and
// no network.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/jxdn/gpucloud-api/version"
)

const (
	defaultModelName  = "mock"
	defaultPort       = 8000
	defaultChunkDelay = 50 * time.Millisecond
	readHeaderTimeout = 10 * time.Second
	idleTimeout       = 120 * time.Second
	shutdownTimeout   = 10 * time.Second // below the pod's 30 s grace period
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	err := run(ctx, os.Args[1:], os.Stdout, os.Stderr, deps{terminal: isTerminal(os.Stderr)})
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "mockllm:", err)
		os.Exit(1)
	}
}

// deps are what run needs from the outside world; tests replace them.
type deps struct {
	terminal   bool                // stderr is a terminal: text logs instead of JSON
	chunkDelay time.Duration       // pause between SSE chunks; 0 means defaultChunkDelay
	listening  func(addr net.Addr) // if set, called once the server accepts connections
}

// run parses args, serves until ctx is cancelled, then shuts down gracefully.
func run(ctx context.Context, args []string, stdout, stderr io.Writer, d deps) error {
	fs := flag.NewFlagSet("mockllm", flag.ContinueOnError)
	fs.SetOutput(stderr)
	modelName := fs.String("model-name", defaultModelName, "model ID reported by /v1/models and in responses")
	port := fs.Int("port", defaultPort, "TCP port to listen on, on all interfaces")
	showVersion := fs.Bool("version", false, "print version and exit")
	fs.Usage = func() {
		_, _ = fmt.Fprintln(stderr, "Usage: mockllm [--model-name NAME] [--port PORT] [--version]\n\nTiny OpenAI-compatible test server for NUS-IT GPU Cloud. It echoes the last user message.")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		fs.Usage()
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	if *showVersion {
		_, err := fmt.Fprintln(stdout, "mockllm", version.String())
		return err
	}
	if *modelName == "" {
		return errors.New("--model-name must not be empty")
	}
	if *port < 0 || *port > 65535 {
		return fmt.Errorf("--port %d is out of range 0-65535", *port)
	}

	log := newLogger(stderr, d.terminal)
	delay := d.chunkDelay
	if delay == 0 {
		delay = defaultChunkDelay
	}

	addr := net.JoinHostPort("", strconv.Itoa(*port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", addr, err)
	}
	log.Info("mockllm listening", "addr", ln.Addr().String(), "model", *modelName, "version", version.Version)
	if d.listening != nil {
		d.listening(ln.Addr())
	}

	// No WriteTimeout: it would cut off SSE streams (AGENTS.md).
	srv := &http.Server{
		Handler:           newHandler(*modelName, delay),
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	return serve(ctx, srv, ln, log)
}

// serve runs srv on ln until ctx is cancelled, then lets in-flight requests
// finish for up to shutdownTimeout before closing what is left.
func serve(ctx context.Context, srv *http.Server, ln net.Listener, log *slog.Logger) error {
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()

	select {
	case err := <-errc:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}
	log.Info("mockllm shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	err := srv.Shutdown(shutdownCtx)
	if err != nil {
		_ = srv.Close()
		err = fmt.Errorf("shutdown: %w", err)
	}
	if serveErr := <-errc; serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return fmt.Errorf("serve: %w", serveErr)
	}
	return err
}

func newLogger(w io.Writer, terminal bool) *slog.Logger {
	if terminal {
		return slog.New(slog.NewTextHandler(w, nil))
	}
	return slog.New(slog.NewJSONHandler(w, nil))
}

func isTerminal(f *os.File) bool {
	info, err := f.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}

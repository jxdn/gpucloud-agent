// Command agent is the in-cluster agent of NUS-IT GPU Cloud.
//
// It dials out to the hub only (spec 09 §9): it never listens for the hub.
// Configuration is environment variables only (see internal/config). It
// keeps a tunnel open to the hub (serving /healthz, /svc/ and the
// impersonating /k8s/ proxy inside it), long-polls the desired state and
// applies it in the workloads namespace, reports cluster facts and the
// applied revision, and serves a local /healthz.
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
	"syscall"

	"github.com/jxdn/gpucloud-api/tunnel"
	"github.com/jxdn/gpucloud-api/version"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/jxdn/gpucloud-agent/internal/config"
	"github.com/jxdn/gpucloud-agent/internal/handler"
	"github.com/jxdn/gpucloud-agent/internal/status"
	agentsync "github.com/jxdn/gpucloud-agent/internal/sync"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	err := run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr, deps{
		terminal: isTerminal(os.Stderr),
		newKube:  inClusterClient,
	})
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "agent:", err)
		os.Exit(1)
	}
}

// deps are what run needs from the outside world; tests replace them.
type deps struct {
	terminal bool // stderr is a terminal: text logs instead of JSON
	// newKube returns the apiserver config (with the ServiceAccount
	// credentials, for the kube proxy) and a client built from it.
	newKube func() (*rest.Config, kubernetes.Interface, error)
	// newDynamic builds the dynamic client that applies the desired state
	// from newKube's config; nil means dynamic.NewForConfig.
	newDynamic func(*rest.Config) (dynamic.Interface, error)
	listening  func(healthAddr string) // if set, called once /healthz is served
}

// run starts the agent and blocks until ctx is cancelled.
func run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer, d deps) error {
	fs := flag.NewFlagSet("agent", flag.ContinueOnError)
	fs.SetOutput(stderr)
	showVersion := fs.Bool("version", false, "print version and exit")
	fs.Usage = func() {
		_, _ = fmt.Fprintln(stderr, "Usage: agent [--version]\n\nNUS-IT GPU Cloud agent. Configure it with HUB_* environment variables.")
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		fs.Usage()
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	if *showVersion {
		_, err := fmt.Fprintln(stdout, "agent", version.String())
		return err
	}

	cfg, err := config.Load(getenv)
	if err != nil {
		return err
	}
	log := newLogger(cfg.LogLevel, stderr, d.terminal)

	kubeCfg, kube, err := d.newKube()
	if err != nil {
		return err
	}
	h, err := handler.New(handler.Options{Namespace: cfg.WorkloadsNamespace, Kube: kubeCfg, Logger: log,
		PodServices: handler.NewPodServices(ctx, kube)})
	if err != nil {
		return err
	}

	newDynamic := d.newDynamic
	if newDynamic == nil {
		newDynamic = func(rc *rest.Config) (dynamic.Interface, error) { return dynamic.NewForConfig(rc) }
	}
	dyn, err := newDynamic(kubeCfg)
	if err != nil {
		return fmt.Errorf("kubernetes dynamic client: %w", err)
	}

	apiVersion := version.APIVersion() // "" for workspace builds: the hub then skips the skew check
	var reporter *status.Reporter
	poller, err := agentsync.NewPoller(agentsync.PollerOptions{
		HubURL:            cfg.HubURL,
		ClusterID:         cfg.ClusterID,
		Token:             cfg.Token.Reveal(),
		AgentVersion:      version.Version,
		APIVersion:        apiVersion,
		Transport:         cfg.HubTransport(),
		AllowInsecureHTTP: cfg.AllowInsecureHTTP,
		Applier:           agentsync.NewApplier(dyn, cfg.WorkloadsNamespace, log),
		OnApplied:         func() { reporter.Trigger() }, // set below, before the poller runs
		Log:               log,
	})
	if err != nil {
		return err
	}
	reporter, err = status.NewReporter(status.ReporterOptions{
		HubURL:            cfg.HubURL,
		ClusterID:         cfg.ClusterID,
		Token:             cfg.Token.Reveal(),
		AgentVersion:      version.Version,
		APIVersion:        apiVersion,
		Transport:         cfg.HubTransport(),
		AllowInsecureHTTP: cfg.AllowInsecureHTTP,
		Log:               log,
	}, status.NewCollector(kube, cfg.WorkloadsNamespace, version.Version).WithSync(poller).WithLog(log))
	if err != nil {
		return err
	}

	ln, err := net.Listen("tcp", cfg.HealthAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.HealthAddr, err)
	}

	log.Info("agent starting",
		slog.String("version", version.String()),
		slog.String("hub_url", cfg.HubURL),
		slog.String("cluster_id", cfg.ClusterID),
		slog.Bool("hub_ca", len(cfg.CAPEM) > 0),
		slog.String("workloads_namespace", cfg.WorkloadsNamespace),
		slog.String("health_addr", ln.Addr().String()),
	)
	if cfg.AllowInsecureHTTP {
		log.Warn("AGENT_ALLOW_INSECURE_HTTP is on: a plain http:// HUB_URL is allowed. Use this in tests only")
	}
	if d.listening != nil {
		d.listening(ln.Addr().String())
	}

	ctx, cancel := context.WithCancel(ctx)
	reported := make(chan struct{})
	go func() {
		defer close(reported)
		reporter.Run(ctx)
	}()
	synced := make(chan struct{})
	go func() {
		defer close(synced)
		poller.Run(ctx)
	}()
	tunnelErr := make(chan error, 1)
	go func() {
		err := runTunnel(ctx, cfg, apiVersion, h, log)
		if err != nil {
			cancel() // an unusable tunnel config stops the agent
		}
		tunnelErr <- err
	}()
	err = serveHealth(ctx, ln, log)
	cancel() // stop the reporter, the poller and the tunnel too if the health listener failed
	<-reported
	<-synced
	if terr := <-tunnelErr; terr != nil {
		return terr
	}
	if err != nil {
		return err
	}
	log.Info("agent stopped")
	return nil
}

// runTunnel keeps the tunnel to the hub open until ctx ends, reconnecting
// with backoff (spec 09 §9.1). It trusts the same CAs as the status reporter
// and honours HTTPS_PROXY for the WebSocket handshake.
func runTunnel(ctx context.Context, cfg config.Config, apiVersion string, h http.Handler, log *slog.Logger) error {
	hdr := http.Header{}
	hdr.Set("Authorization", "Bearer "+cfg.Token.Reveal())
	hdr.Set(tunnel.HeaderClusterID, cfg.ClusterID)
	hdr.Set(tunnel.HeaderAgentVersion, version.Version)
	if apiVersion != "" {
		hdr.Set(tunnel.HeaderAPIVersion, apiVersion)
	}
	return tunnel.Dial(ctx, cfg.HubURL, hdr, h, tunnel.DialOptions{
		RootCAs:       cfg.TLSConfig().RootCAs,
		Proxy:         http.ProxyFromEnvironment,
		AllowInsecure: cfg.AllowInsecureHTTP,
		Logger:        log,
	})
}

// inClusterClient reads the pod's ServiceAccount config (apiserver URL,
// cluster CA, rotating token) and builds a Kubernetes client from it.
func inClusterClient() (*rest.Config, kubernetes.Interface, error) {
	rc, err := rest.InClusterConfig()
	if err != nil {
		return nil, nil, fmt.Errorf("kubernetes config (the agent runs inside a pod): %w", err)
	}
	rc.UserAgent = "gpucloud-agent/" + version.Version
	cs, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return nil, nil, fmt.Errorf("kubernetes client: %w", err)
	}
	return rc, cs, nil
}

func newLogger(level slog.Level, w io.Writer, terminal bool) *slog.Logger {
	opts := &slog.HandlerOptions{Level: level}
	if terminal {
		return slog.New(slog.NewTextHandler(w, opts))
	}
	return slog.New(slog.NewJSONHandler(w, opts))
}

func isTerminal(f *os.File) bool {
	info, err := f.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}

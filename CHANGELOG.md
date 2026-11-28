# Changelog

## Unreleased

- T07: tunnel. `run()` keeps a `gpucloud-api/tunnel` connection to the hub with the same CA pool
  as the reporter and `HTTPS_PROXY` support, reconnecting with backoff. New `internal/handler`
  serves `GET /healthz` and `/svc/{namespace}/{service}/{port}/...` inside the tunnel
  (namespace, service and port checked; path and query kept; `FlushInterval: -1`; upgrades pass
  through; `X-Hub-Identity-*` stripped; no proxy for in-cluster traffic). Needs gpucloud-api v0.3.0.
- T10: mockllm. `cmd/mockllm` serves `GET /health`, `GET /v1/models`, `POST /v1/chat/completions`
  and `POST /v1/completions`, echoing the last user message or prompt; `"stream": true` sends one
  SSE chunk per word (50 ms apart, each flushed) and `data: [DONE]`. Flags `--model-name` (`mock`),
  `--port` (8000), `--version`. OpenAI-shaped errors (400/404/405/413), no `WriteTimeout`,
  graceful shutdown on SIGTERM. Stdlib only.
- T06: agent skeleton. `cmd/agent` with signal handling and `--version`; `internal/config` reads
  the spec 09 §9.8 environment, refuses a non-https `HUB_URL` unless
  `AGENT_ALLOW_INSECURE_HTTP=true` (tests only), adds `HUB_CA_PEM` to the system pool, requires
  TLS 1.2 and lists every problem at once; local `/healthz` on `AGENT_HEALTH_ADDR`;
  `internal/status` collects the Kubernetes version, node count and allocatable `nvidia.com/gpu`
  and posts `api.AgentStatus` to `/agent/v1/status` every 15 s (backoff 2-30 s, 60 s after a
  `401`, no redirects, `HTTPS_PROXY` honoured). New dependencies: `k8s.io/client-go`,
  `k8s.io/api` and `k8s.io/apimachinery` v0.37.2, `github.com/stretchr/testify` v1.12.1 (tests),
  `github.com/jxdn/gpucloud-api` v0.2.0.
- T01: repo bootstrap.

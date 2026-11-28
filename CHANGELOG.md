# Changelog

## Unreleased

- T14: agent sync. New `internal/sync`: `Poller` long-polls `GET /agent/v1/desired?revision=N`
  (bearer token + `X-Hub-Cluster-ID` + `X-Hub-Agent-Version`, 40 s timeout, no redirects, HTTPS
  with the agent's CA pool; `200` applies, `204` polls again, `401` retries every 60 s, errors back
  off 2 s to 30 s, a failed apply retries after 10 s; at least 1 s between polls). `lastApplied`
  advances only after a fully successful apply. `Applier` decodes each object, rejects anything
  but `apps/v1` Deployment / `v1` Service in the workloads namespace with `hub.local/managed=true`
  (also duplicates and a state for another namespace), server-side applies the rest with field
  manager `hub-agent` (force), then prunes managed Deployments/Services not in the state
  (`planPrune`, background propagation); pruning is skipped when anything was rejected.
  `Poller.State()` exposes the applied revision, apply error and endpoint IDs; the collector's
  `WithSync` puts the first two in every report and the reporter is triggered after each apply.
  Backoff helpers moved to `internal/backoff`.
- T08 / AUTH-06: kube proxy. `/k8s/*` inside the tunnel requires exactly one valid
  `X-Hub-Identity-User` (`^hub:[a-z0-9-]+:[^,\s]{1,256}$`) and `X-Hub-Identity-Group`
  (`hub:admins`, `hub:operators` or `hub:viewers`), else `403`. It strips client
  `Authorization`, `Impersonate-*`, `X-Hub-Identity-*` and `Connection`-listed headers, sets
  `Impersonate-User`/`Impersonate-Group`, and forwards with apimachinery's
  `UpgradeAwareHandler` (kubectl's proxy pattern: client-go transport plus an upgrade transport,
  `FlushInterval: -1`) using the in-cluster config, the ServiceAccount token and the cluster CA,
  never `HTTPS_PROXY`. The transport refuses any request without impersonation. `handler.New`
  takes `Options.Kube` (`*rest.Config`) and returns an error; the agent refuses a non-https or
  unverified apiserver config. New indirect modules from apimachinery: `k8s.io/streaming`
  v0.37.2, `github.com/mxk/go-flowrate`.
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

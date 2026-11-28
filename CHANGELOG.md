# Changelog

## Unreleased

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

# gpucloud-agent

[![ci](https://github.com/jxdn/gpucloud-agent/actions/workflows/ci.yaml/badge.svg)](https://github.com/jxdn/gpucloud-agent/actions/workflows/ci.yaml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

In-cluster agent for NUS-IT GPU Cloud (outbound tunnel, apply and status), plus mockllm, a tiny OpenAI-compatible test server.

> **Status: pre-alpha.** Under construction, not for production use.

Part of **NUS-IT GPU Cloud**: a self-hosted control plane that connects Kubernetes clusters, deploys and exposes LLM inference endpoints (OpenAI-compatible), and gives you kubectl from a web portal or CLI.
Start at [gpucloud-platform](https://github.com/jxdn/gpucloud-platform).

## Running

The agent runs as a pod in each connected cluster, installed by the manifest from the portal's
Add cluster dialog. It only dials out to the hub: nothing on the hub side connects to it. So far
(T06) it reports cluster facts to `POST /agent/v1/status` every 15 s (Kubernetes version, node
count, allocatable `nvidia.com/gpu`) and serves `/healthz` for its liveness probe. After a failed
report it retries after 2 s, doubling to 30 s (±20 % jitter); while the hub rejects its token
(`401`) it logs `token rejected: re-install the agent from the portal` and retries every 60 s.
If it can't read the cluster, it skips the report rather than send zeros. The tunnel, apply loop
and proxies come in later tasks.

```bash
agent --version
```

### Configuration

Environment variables only (spec 09 §9.8). The agent refuses to start on any invalid value and
lists every problem at once.

| Variable | Default | Meaning |
|---|---|---|
| `HUB_URL` | required | The hub's URL as agents reach it (`scheme://host[:port]`, no path). Must be `https://` |
| `HUB_CLUSTER_ID` | required | This cluster's ID (`c-...`) |
| `HUB_TOKEN` | required | This cluster's agent token (64 hex characters). Never logged |
| `HUB_CA_PEM` | empty | Extra CA certificates (PEM) trusted for `HUB_URL`, added to the system pool. Certificates only. Set by the install manifest when the hub uses a private CA |
| `AGENT_ALLOW_INSECURE_HTTP` | `false` | Allows an `http://` `HUB_URL`. **Go tests only** |
| `HUB_WORKLOADS_NAMESPACE` | `hub-workloads` | Namespace of the hub's workloads |
| `AGENT_HEALTH_ADDR` | `:8081` | Local listener for `GET /healthz` |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error`. Logs are JSON, or text on a terminal |
| `HTTPS_PROXY` / `NO_PROXY` | none | Honoured for connections to the hub |

TLS to the hub is always verified, with TLS 1.2 or newer. There is no option to skip verification.

## Development

```bash
make lint    # golangci-lint
make test    # go test -race ./...
make build   # binaries into ./bin
```

For work across repos, clone [gpucloud-platform](https://github.com/jxdn/gpucloud-platform) and run
`make workspace`: it clones the sibling repos into one folder and writes a `go.work`.


## License

Apache License 2.0. See [LICENSE](LICENSE).

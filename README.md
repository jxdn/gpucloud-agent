# gpucloud-agent

[![ci](https://github.com/jxdn/gpucloud-agent/actions/workflows/ci.yaml/badge.svg)](https://github.com/jxdn/gpucloud-agent/actions/workflows/ci.yaml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

In-cluster agent for NUS-IT GPU Cloud (outbound tunnel, apply and status), plus mockllm, a tiny OpenAI-compatible test server.

> **Status: pre-alpha.** Under construction, not for production use.

Part of **NUS-IT GPU Cloud**: a self-hosted control plane that connects Kubernetes clusters, deploys and exposes LLM inference endpoints (OpenAI-compatible), and gives you kubectl from a web portal or CLI.
Start at [gpucloud-platform](https://github.com/jxdn/gpucloud-platform): [quickstart](https://github.com/jxdn/gpucloud-platform#quickstart) (`make demo`), [connecting a cluster](https://github.com/jxdn/gpucloud-platform#connecting-a-real-cluster), [security notes](https://github.com/jxdn/gpucloud-platform#security-notes) and [troubleshooting](https://github.com/jxdn/gpucloud-platform#troubleshooting).

## Running

The agent runs as a pod in each connected cluster, installed by the manifest from the portal's
Add cluster dialog. It only dials out to the hub: nothing on the hub side connects to it.

- It keeps a tunnel open to `wss://<HUB_URL host>/agent/v1/tunnel` (`gpucloud-api/tunnel`),
  reconnecting after 1 s doubling to 30 s (±20 %), and every 60 s while the token is rejected.
  Inside the tunnel the hub can call `GET /healthz` and
  `/svc/{namespace}/{service}/{port}/{path}`, which proxies to
  `http://{service}.{namespace}.svc:{port}/{path}` with the query kept, streaming (SSE) and
  upgrades (WebSockets) included. Only `HUB_WORKLOADS_NAMESPACE` is reachable (`403` otherwise);
  the service must be a DNS label and the port 1-65535 (`400`); an unreachable service is `502`.
  In-cluster requests never use `HTTPS_PROXY`.
- Inside the tunnel the hub also calls `/k8s/{apiserver path}`, the kube proxy (doc 10 §9.2).
  The hub sends the caller as `X-Hub-Identity-User` (`hub:<providerId>:<username>`) and
  `X-Hub-Identity-Group` (`hub:admins`, `hub:operators`, `hub:viewers`, or `hub:users` on GPU pod
  endpoints, which is bound to nothing cluster-wide); a missing, repeated or
  invalid value is `403` and nothing reaches the apiserver. The agent removes any client
  `Authorization`, `Impersonate-*` and `X-Hub-Identity-*` headers, sets `Impersonate-User` and
  `Impersonate-Group`, and forwards to the apiserver from its in-cluster config with its
  ServiceAccount token and the cluster CA (never `HTTPS_PROXY`), the way `kubectl proxy` does.
  Watches and `logs -f` stream; `exec`, `attach` and `port-forward` upgrades pass through. The
  install manifest binds the three groups to `cluster-admin`, `edit` and `view`, so the cluster's
  RBAC decides. An unreachable apiserver is `502`.
- It reports cluster facts to `POST /agent/v1/status` every 15 s (Kubernetes version, node
  count, allocatable `nvidia.com/gpu`) and serves `/healthz` for its liveness probe. After a failed
report it retries after 2 s, doubling to 30 s (±20 % jitter); while the hub rejects its token
(`401`) it logs `token rejected: re-install the agent from the portal` and retries every 60 s.
If it can't read the cluster, it skips the report rather than send zeros. Each report carries
the applied revision and the last apply error, and one is sent right after every apply.
- It long-polls `GET /agent/v1/desired?revision=<lastApplied>` (40 s client timeout; `200` is a
  new `DesiredState`, `204` means nothing newer) and server-side applies every object with field
  manager `hub-agent` (force). Only `apps/v1` Deployments and `v1` Services in
  `HUB_WORKLOADS_NAMESPACE` labelled `hub.local/managed=true` are accepted; anything else is
  rejected, the rest still applied, and pruning skipped for that round. It then deletes
  (background propagation) the Deployments and Services in that namespace labelled
  `hub.local/managed=true` that are not in the desired state; nothing else is ever touched. The
  revision moves only when the whole apply succeeded; otherwise the error is reported and it polls
  again after 10 s. Failed polls back off 2 s to 30 s (±20 %); a rejected token is retried every
  60 s.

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
| `HTTPS_PROXY` / `NO_PROXY` | none | Honoured for connections to the hub (status reports and the tunnel's WebSocket handshake). Never used for the apiserver or in-cluster services |

TLS to the hub is always verified, with TLS 1.2 or newer. There is no option to skip verification.

### Manual kube proxy check (kind, T22)

The Go tests use a fake apiserver. Against a real cluster (kind, with the hub on HTTPS and the
agent installed and `Connected`), check the four kubectl paths through hub, tunnel and agent:

```bash
hubctl login --hub https://<hub> --ca-file <ca.pem>   # as an admin, then again as a viewer
hubctl kubeconfig edge-1 > edge-1.kubeconfig  # contains your token: keep it private, delete it after
export KUBECONFIG=$PWD/edge-1.kubeconfig

kubectl auth whoami                       # hub:local:<you>, groups hub:admins + system:authenticated
kubectl get pods -A                       # plain request
kubectl -n hub-system logs -f deploy/hub-agent   # streams line by line (watch/logs -f not buffered)
kubectl -n <ns> exec -it <pod with a shell> -- sh    # upgrade, interactive
kubectl -n hub-workloads port-forward svc/<service> 8080:<port>   # upgrade; then curl localhost:8080
kubectl get pods -A --watch               # events arrive as they happen
```

As a viewer, reads work and `kubectl delete`, `exec` and `port-forward` are refused by the
cluster (`Forbidden ... User "hub:local:<viewer>"`). The hub records `k8s.request` events for
`exec`, `port-forward` and other mutating calls (`GET /api/v1/events?type=k8s.request`, admin).

## GPU pods

The agent also runs GPU pods (StatefulSet + PVC + Service in a per-user `hub-u-<userId>`
namespace). The desired state then lists the managed namespaces, PVC and namespace tombstones,
and restarts.

- **Apply:** namespaces are created first. Objects are checked by a guard: allowed kinds,
  managed namespaces only, the owner's `hub-pod-user` RoleBinding, no host namespaces,
  `hostPath`, privileged containers or added capabilities.
- **Prune:** StatefulSets, Services, NetworkPolicies and RoleBindings are pruned by absence.
  PVCs and Namespaces never are; they go only by tombstone. A StatefulSet is deleted before its
  PVC, and a namespace only once no PVC is left.
- **Report:** each report adds every node's GPU inventory (GPU Feature Discovery labels,
  allocatable and allocated GPUs), the StorageClasses, the present pod IDs and namespaces, and
  each pod's phase.

**Upgrade note:** clusters installed before GPU pods must re-apply `install.yaml` from the portal
to get the new RBAC. Until they do, the agent reports `podsSupported: false` (checked with a
SelfSubjectAccessReview every 5 minutes). It keeps serving endpoints as before, and the hub hides
that cluster's GPU offers.

## mockllm

`mockllm` is a tiny OpenAI-compatible server for tests and demos (spec 09 §11.5). It is the
`mock` runtime's container: the Deployment runs `/mockllm --model-name {name} --port 8000`.
It needs no GPU, model or network, and echoes the last user message back.

```bash
mockllm --model-name echo --port 8000   # defaults: --model-name mock, --port 8000
mockllm --version
```

| Route | Behaviour |
|---|---|
| `GET /health` | `200 {"status":"ok"}` (the runtime's probe path) |
| `GET /v1/models` | `{"object":"list","data":[{"id":"<model-name>","object":"model"}]}` |
| `POST /v1/chat/completions` | Echoes the last `user` message (string or text parts). `"stream": true` sends one SSE `data:` chunk per word, 50 ms apart, then `data: [DONE]` |
| `POST /v1/completions` | Echoes `prompt` (a string, or the last of a list of strings), streaming the same way |

Responses always name the served model, whatever `model` the request asks for. Whitespace in
the echo is collapsed to single spaces, and `usage` counts words as tokens. Bad JSON, missing
messages or prompt give `400`, wrong methods `405`, unknown paths `404`, all with an
OpenAI-shaped `{"error":{...}}` body. It listens on plain HTTP inside the pod (the agent's
tunnel carries it); SIGTERM stops it gracefully, letting in-flight streams finish.

Streams report usage like OpenAI and vLLM when asked (spec 12 M-g): with `"stream": true` and
`"stream_options": {"include_usage": true}`, every content chunk carries `"usage": null`, and
after the chunk with `finish_reason` one more chunk has `"choices": []` and the full `usage`
(the same word counts as a normal response), then `data: [DONE]`. Without `include_usage` the
stream has no `usage` key at all. `stream_options` without `"stream": true` is ignored (OpenAI
would answer `400`).

## Container images

`make images` builds `gpucloud-agent:dev` (`Dockerfile.agent`) and `gpucloud-mockllm:dev`
(`Dockerfile.mockllm`) for linux/amd64 and linux/arm64 with docker buildx; `make image-agent` and
`make image-mockllm` build one. `make image-load` (or `image-load-agent`, `image-load-mockllm`)
builds for this machine only and loads into the local Docker daemon, ready for `kind load`. Set
`IMAGE_TAG`, `AGENT_IMAGE` or `MOCKLLM_IMAGE` to change the tags. The release images are
`ghcr.io/jxdn/gpucloud-agent` and `ghcr.io/jxdn/gpucloud-mockllm`.

Both are static binaries (`/agent`, `/mockllm`) on distroless static (Debian 13), running as
uid 65532 (nonroot). The entrypoint is the binary, so Kubernetes `args` pass straight to it.
Base images are pinned in gpucloud-platform ADR 0002.

## Development

```bash
make lint    # golangci-lint
make test    # go test -race ./...
make build   # binaries into ./bin
make images  # gpucloud-agent and gpucloud-mockllm images for linux/amd64 + linux/arm64 (buildx)
make image-load  # both images for this machine, loaded into the local Docker daemon
```

For work across repos, clone [gpucloud-platform](https://github.com/jxdn/gpucloud-platform) and run
`make workspace`: it clones the sibling repos into one folder and writes a `go.work`.


## License

Apache License 2.0. See [LICENSE](LICENSE).

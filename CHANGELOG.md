# Changelog

## Unreleased

## v0.1.0 (2026-12-05)

- REL-1: release workflow (`.github/workflows/release.yaml`): a tag `v0.x.y` pushes the images to
  `ghcr.io/jxdn` for linux/amd64 and linux/arm64, each built on a native runner and joined into one tag.

- P1-2 GPU pods (gpucloud-api v0.9.0):
  - The kube proxy accepts `hub:users` (`api.AgentKubeGroups`).
  - The applier handles `namespaces`: Namespace, RoleBinding (`hub-pod-user` only), NetworkPolicy,
    PVC and StatefulSet in `hub-u-*` namespaces, applied namespaces first. A guard rejects host
    access, privileged containers and added capabilities.
  - Restarts delete `<podId>-0` with a UID precondition.
  - Prune is namespace-aware and never deletes PVCs or Namespaces. PVC and namespace tombstones
    are applied instead (the StatefulSet goes first; a namespace only once it holds no PVC).
  - A desired state without `namespaces` manages hub-workloads only, as before.
  - Status reports add `podsSupported` (SSAR, cached 5 min), node GPU inventory with allocated
    GPUs, StorageClasses, `presentPodIds`, `presentNamespaces` and pod phases (`ComputePod`).
    These are only collected once the install manifest's new RBAC is in place.

- U4 (spec 12 M-g): mockllm honours `stream_options.include_usage` on streamed
  `/v1/chat/completions` and `/v1/completions`: content chunks carry `"usage": null` and a final
  `"choices": []` chunk carries the word-count `usage` before `data: [DONE]`. Streams without it
  are byte-for-byte unchanged; `stream_options` without `stream` is ignored.

- Version skew (spec 11 §5): the tunnel dial, status reports and desired-state polls send
  `X-Hub-API-Version` (`tunnel.HeaderAPIVersion`, gpucloud-api v0.6.0) with the gpucloud-api
  version the agent was built with (`version.APIVersion()`). Workspace builds don't know it
  and omit the header. New `APIVersion` in `status.ReporterOptions` and `sync.PollerOptions`.

- T23: container images. `Dockerfile.agent` and `Dockerfile.mockllm` build static binaries
  (`/agent`, `/mockllm`) on distroless static-debian13 nonroot (uid 65532). `make images` builds
  both for linux/amd64 + linux/arm64 with buildx; `make image-load` loads native images into
  Docker. `.dockerignore` allowlists the Go sources. CI builds both images (no push).

- The status reporter uses `tunnel.HeaderClusterID` and `tunnel.HeaderAgentVersion` from
  gpucloud-api instead of its own copies (`status.HeaderClusterID` and
  `status.HeaderAgentVersion` are gone); the poller and the tunnel dialer already did.
- T15: endpoint status. New pure `status.Compute` implements every row of spec 09 §9.6 in order
  (no Deployment → `Deploying`/`creating deployment`; `ImagePullBackOff`, `ErrImagePull`,
  `InvalidImageName`, `CreateContainerConfigError` → `Failed`; `CrashLoopBackOff` with ≥ 3
  restarts → `Failed` with the last termination reason and exit code; `Unschedulable` for more
  than 2 min → `Failed`; `readyReplicas >= replicas > 0` → `Ready`; otherwise `Deploying` with
  `<ready>/<replicas> ready` and the first pod's state, e.g. `pulling image`, `starting (startup
  probe)`). Messages are one line, at most 300 characters; terminating pods are ignored. The
  collector now takes the workloads namespace (`NewCollector(client, namespace, version)`), reads
  the sync state first, then lists managed Deployments and pods there (label
  `hub.local/managed=true`, paged) and reports `presentEndpointIds` (sorted, well-formed IDs only)
  and one status per endpoint of the last applied state. A failed list fails the report rather
  than sending an empty `presentEndpointIds`. No RBAC change: the install manifest's
  `hub-agent-workloads` Role already allows listing Deployments and pods.
- The kube proxy uses `api.HeaderIdentityUser`, `api.HeaderIdentityGroup` and `api.KubeGroups()`
  (gpucloud-api v0.4.0) instead of local copies.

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

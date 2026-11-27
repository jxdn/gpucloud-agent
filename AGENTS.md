# Rules for AI agents working in this repo

This repo is **gpucloud-agent**: In-cluster agent for NUS-IT GPU Cloud (outbound tunnel, apply and status), plus mockllm, a tiny OpenAI-compatible test server.

## Specs
- Source of truth: `gpucloud-platform/docs/specs/`: `09-mvp1-build-spec.md`, `10-mvp1-auth-spec.md`, `11-repo-structure.md`. Docs 10 and 11 win over 09 on conflict.
- Doc 11 §3 says which parts of 09/10 apply to this repo. Follow the task order in 09 §12 (with the auth and repo changes).
- If the spec is ambiguous about behaviour, API or data model: stop and ask the human.

## Scope
- Auth is exactly doc 10. MVP-1 starts with static admin auth (local provider, admin password from env); LDAP/AD comes later. No OIDC/SAML/MFA, TLS termination inside the hub, Helm, multi-tenancy or metering in MVP-1.
- HTTPS everywhere (doc 11 §2.5). Never disable certificate verification or add an `--insecure` flag; plain http only inside Go tests via the explicit `ALLOW_INSECURE` options.
- Never log passwords, session IDs, API tokens or the LDAP bind password. Always escape LDAP filter input with `ldap.EscapeFilter` and reject empty passwords.
- Authorization checks live only in the route middleware (`authz.Can`), never inside handlers.
- The agent must only ever apply Deployments and Services in `hub-workloads`.

## Engineering rules
- Allowed dependencies are listed in spec 09 §3 (plus doc 10 §0.1). Anything else needs an ADR in `gpucloud-platform/docs/adr/`.
- Pin every version (Go modules, images, tools, actions). No `latest`.
- Every change: tests + `make test` green + one commit per task (`T07: ...`), even when a task spans several repos.
- Keep code simple: stdlib first, small files, explicit error wrapping with `%w`, `log/slog` for logs.
- No global mutable state except the tunnel registry and notifier, both injected.
- Don't use `http.Server` `WriteTimeout` (breaks streaming). Always `FlushInterval: -1` on proxies.
- Contract changes (types, validation, tunnel) go to gpucloud-api first. Never copy types between repos.
- Local dev uses the `~/gpucloud/go.work` workspace (`make workspace` in gpucloud-platform). Don't add `replace` directives to `go.mod`.
- Never commit secrets, tokens, certificates or kubeconfigs. Tests use generated values. These repos are public.

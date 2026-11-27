# Contributing

Thanks for your interest in NUS-IT GPU Cloud.

- The design specs live in [gpucloud-platform/docs/specs](https://github.com/jxdn/gpucloud-platform/tree/main/docs/specs).
  Work follows the task order in spec 09 §12.
- Before opening a pull request: `make lint test` must pass, and new behaviour needs tests.
- Commit messages start with the task ID when there is one, e.g. `T07: tunnel library`.
- Never commit secrets, tokens, certificates or kubeconfigs.
- Security issues: see [SECURITY.md](SECURITY.md), not public issues.

By contributing you agree that your contributions are licensed under the Apache License 2.0.

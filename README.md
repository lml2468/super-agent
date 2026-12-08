# Super Agent

Super Agent runs durable, human-supervised workflows with DeepSeek Harness and MySQL 8.4. Connectors submit events, the control service tracks Tickets and approvals, and a separate executor performs approved external actions. Workers can resume a Ticket after a restart, a user reply, or a provider result.

[中文说明](README.zh-CN.md) · [Architecture](docs/super-agent-technical-design.md) · [Implementation status](IMPLEMENTATION.md)

## Try it locally

Use Node.js 24.12 or newer, pnpm 11.25.0, Bash, and Docker with Compose v2. If you use Corepack, run `corepack enable` to pick up the pnpm version pinned in `package.json`.

```sh
pnpm install --frozen-lockfile
pnpm demo
```

The demo starts an isolated MySQL container and runs a scheduled reconciliation against a deterministic model adapter and a simulated provider. It restarts the control service and worker, approves a specific result, and reconciles a lost receipt. A passing run verifies that the provider recorded the write exactly once. The temporary database is removed at the end. No model credentials are required. [End-to-end scenario](tests/acceptance/reconciliation.test.ts)

## Develop and operate

| Task | Entry point |
| --- | --- |
| Check types, unit tests, and Harness contracts | `pnpm check` |
| Run MySQL integration and end-to-end tests | `pnpm test:integration` |
| Test credential and network isolation | `pnpm test:isolation` |
| Configure the control service, Worker, and executor | [Configuration and operations](docs/configuration.md) |
| Review workload measurements and tested failure modes | [Validation record](DEVELOPMENT.md) |

This project is in early development. Production deployments require validation against the chosen identity provider, connectors, model service, and recovery storage. [Deployment boundaries](IMPLEMENTATION.md#3-验收与部署)

## Contributing and license

[Contributing](CONTRIBUTING.md) · [Security reporting](SECURITY.md) · [Apache-2.0](LICENSE)

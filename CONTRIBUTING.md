# Contributing

Use Node.js 24 (24.12 or newer), the pnpm version declared in `package.json`, and Docker Engine with Compose v2 for database and isolation tests.

```sh
corepack enable
pnpm install --frozen-lockfile
pnpm check
pnpm test:integration
```

`pnpm check` runs TypeScript, unit tests, and DeepSeek Harness contract tests. `pnpm test:integration` starts a temporary MySQL 8.4 instance and runs the database suite and the end-to-end acceptance test. Run `pnpm test:isolation` when changing connector networking or credential handling. [Test and configuration reference](docs/configuration.md)

For substantial changes to the event, ticket, authorization, or recovery contracts, an issue gives maintainers a place to discuss alternatives before reviewing code. In the pull request, explain the user-visible change and list the checks you ran. A focused regression test helps reviewers verify fixes to those contracts. The current schema is the [initial MySQL baseline](apps/control/migrations/001_init.sql).

For security reports, use the private channel described in the [security policy](SECURITY.md).

Contributions to this project are licensed under [Apache-2.0](LICENSE).

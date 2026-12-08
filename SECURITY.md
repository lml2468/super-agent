# Security policy

Super Agent is in early development. Security fixes target the `main` branch.

Report suspected vulnerabilities privately using GitHub's **Report a vulnerability** form when it is enabled. Include the affected revision, the expected and observed behavior, and a minimal reproducible setup. Remove tokens, credentials, and personal data from any logs you share. [Security advisories](https://github.com/lml2468/super-agent/security/advisories)

If the private form is unavailable, open an issue asking for a private reporting channel and omit the vulnerability details from that issue.

Use the loopback demo for evaluation. Deployments that accept traffic from other machines should use the [OIDC and recovery configuration](docs/configuration.md#oidc-and-recovery) and place trusted executors and their credentials on a separate network boundary. [Connector authorization design](docs/super-agent-architecture/authorization-and-connector.md)

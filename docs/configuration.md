# Configuration and operations

Use [the demo](../README.md#try-it-locally) to validate the workflow with a disposable database. Use the steps below when you need a control service that stays running between requests.

## Local control service

From the repository root, start a development MySQL instance. Keep the generated passwords available for subsequent commands against the same instance.

```sh
export SUPER_AGENT_MYSQL_ROOT_PASSWORD="$(node -p 'require("node:crypto").randomBytes(24).toString("hex")')"
export SUPER_AGENT_MYSQL_PASSWORD="$(node -p 'require("node:crypto").randomBytes(24).toString("hex")')"
docker compose --project-name super-agent-dev -f deploy/compose.dev.yml up -d --wait
export SUPER_AGENT_DATABASE_URL="mysql://super_agent:${SUPER_AGENT_MYSQL_PASSWORD}@127.0.0.1:33306/super_agent"
pnpm migrate
```

`pnpm migrate` applies [the MySQL baseline](../apps/control/migrations/001_init.sql) and verifies its recorded digest on subsequent runs. If your MySQL port or database differs, update the connection URL. Use `?tls=verify` for a MySQL connection that verifies the server identity.

Create a loopback-only development administrator and run the service in the foreground. The development bearer token stays in the current shell.

```sh
export SUPER_AGENT_ENABLE_LOCAL_AUTH=1
export SUPER_AGENT_LOCAL_TOKEN="$(node -p 'require("node:crypto").randomBytes(32).toString("hex")')"
export SUPER_AGENT_LOCAL_PRINCIPALS="$(node --input-type=module -e '
  import {createHash, randomUUID} from "node:crypto";
  const sha256 = createHash("sha256").update(process.env.SUPER_AGENT_LOCAL_TOKEN).digest("hex");
  console.log(JSON.stringify([{kind:"admin", id:randomUUID(), tenantId:randomUUID(), workspaceId:randomUUID(), sha256}]));
')"
pnpm start
```

From a second shell, `curl -fsS http://127.0.0.1:3000/health` returns `{"status":"ready"}` once the database baseline is available. Use `PORT` to change the port or `SUPER_AGENT_BIND_HOST` to set the listener address. Select background workspaces with `SUPER_AGENT_CONSUMER_SCOPES` and set the number of processing lanes with `SUPER_AGENT_CONSUMER_LANES`. Use `SUPER_AGENT_ARTIFACT_DIR` for local artifact storage.

## OIDC and recovery

- For OIDC, give `SUPER_AGENT_OIDC_CONFIG` a trusted file containing `issuer`, `audience`, public `jwks`, and the `subjects` mapping. Each issuer subject maps to one workspace identity and role. Restart the service after changing the mapping or keys.
- `SUPER_AGENT_RECOVERY_CONTROL_PATH` defines which scopes can perform `ingress`, `read`, `prepare`, `schedule`, `dispatch`, and `reconcile`. Directions without valid entries remain frozen. `SUPER_AGENT_PROCESS_GENERATION` pins a service instance to its generation. The service can also read the generation from the control file at startup. `SUPER_AGENT_OUTBOUND_POLICY_PATH` can supply dispatch policy separately.
- `SUPER_AGENT_RECOVERY_JOURNAL_DIR` stores independent restrictions. For recovery, set `SUPER_AGENT_RECOVERY_DATABASE_URL`, `SUPER_AGENT_RECOVERY_CONTROL_PATH`, `SUPER_AGENT_RECOVERY_JOURNAL_DIR`, and `SUPER_AGENT_PROCESS_GENERATION`, then run `pnpm recover:restrictions <tenant-id> <workspace-id>` with every direction in that scope frozen. [Recovery design](super-agent-architecture/dispatch-and-recovery.md)
- `pnpm start:dsh` runs a Router or Worker. Set `SUPER_AGENT_DSH_ROLE`, `SUPER_AGENT_DSH_PROVIDER`, `SUPER_AGENT_DSH_MODEL`, `SUPER_AGENT_CONTROL_URL`, and `SUPER_AGENT_CONTROL_TOKEN_FILE`. The built-in DeepSeek adapter reads `SUPER_AGENT_MODEL_KEY_FILE`. Use `SUPER_AGENT_DSH_ADAPTER_PATH` for a trusted module that exports `createAdapter()`.
- `pnpm start:executor` runs the trusted executor. Set the control URL and token file, `SUPER_AGENT_EXECUTOR_SCOPE`, `SUPER_AGENT_PUBLISHER_PATH`, and `SUPER_AGENT_EFFECT_EVIDENCE_DIR`. The trusted publisher exports `createPublisher()`. Executors for a workspace share its independent execution evidence. Both the executor and the DSH host accept `--once`.
- The [runtime image](../deploy/runtime.Dockerfile) installs frozen production dependencies and runs as a non-root user. When building behind an enterprise proxy, pass its CA as the BuildKit secret `registry_ca`.

## HTTP entry points

| Caller | Endpoint |
| --- | --- |
| Connector | `POST /v1/ingress/:connectorId` and its `poll-lease`, `poll-batch`, and `coverage` paths |
| Workspace administrator | `/v1/admin/connectors/:id`, `/v1/admin/rules`, `/v1/admin/delegations`, and the notice and dispatch permission routes. `GET /v1/admin/runtime` reports pending and unknown outcomes. |
| User | `/v1/inbox`, `/v1/tickets/:id`, `/v1/tickets/:id/events`, `/v1/briefs`, and `/v1/response-requests/:id/reply`. Verification of the output digest and approval of dispatch are separate operations. |
| Feedback and evaluation | `POST /v1/feedback` records feedback. A workspace administrator can use `POST /v1/replays` to compare policy decisions and `/v1/connectors/:id/semantic/:type` to authorize Router input fields. |
| Artifacts | Workers upload bounded artifacts at `/internal/v1/turns/artifacts`. Ticket owners can download permitted artifacts from `/v1/outputs/:id/artifacts/:artifactId`. |

## Targeted test commands

`pnpm test:integration` runs the MySQL suite and acceptance test in a disposable Compose project. To run one suite against your own development database, set `SUPER_AGENT_TEST_DATABASE_URL` and use one of these commands.

| Command | Scope |
| --- | --- |
| `pnpm test:mysql` | Database transactions, leases, authorization, and concurrent state changes |
| `pnpm acceptance` | Separate control, DSH, executor, and simulated provider processes |
| `pnpm test:load` | A 100-workspace, 5-minute load test. Set `SUPER_AGENT_LOAD_SECONDS=5` for a short run. |
| `pnpm test:recovery` | A MySQL backup and binary log restore. Set `SUPER_AGENT_TEST_MYSQL_CONTAINER` to the dedicated Compose MySQL container from the `super-agent-dev` project. If `mysqlbinlog` is unavailable inside the container, set `SUPER_AGENT_TEST_MYSQLBINLOG` to a matching client binary on the host. |
| `pnpm test:isolation` | Docker network and credential isolation. A database connection URL is unnecessary. |

Docker-based tests use the current Docker connection. Set `SUPER_AGENT_TEST_DOCKER_HOST` when the test Docker daemon uses a separate socket.

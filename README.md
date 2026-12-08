# Super Agent

基于 DeepSeek Harness 的主动式业务助手。《常驻运行修订版》定义双回路、工单、持久等待、权限恢复与通用连接器。 [架构设计](docs/super-agent-technical-design.md) · [修订实现方案](IMPLEMENTATION.md)

## 本地研发

使用 Node.js 24、pnpm 与 MySQL 8.4。先执行 `pnpm install --frozen-lockfile`。本地数据库可用 `deploy/compose.dev.yml` 提供，密码从环境读入。

- `pnpm check` 检查类型、协议和 DeepSeek Harness 的固定版本契约。
- `SUPER_AGENT_TEST_DATABASE_URL=… pnpm test:mysql` 在专用的本地 MySQL 8.4 数据库运行迁移与集成测试。测试使用新业务身份，原子性用例会在测试表临时安装并清理一条约束。
- `SUPER_AGENT_TEST_DATABASE_URL=… pnpm acceptance` 在控制服务、DSH、受信执行者和模拟提供方独立进程中运行跨天对账场景。
- `SUPER_AGENT_TEST_DATABASE_URL=… pnpm test:load` 跑 100 工作空间、每秒 50 条、持续 5 分钟的本地负载。设置 `SUPER_AGENT_LOAD_SECONDS=5` 可先做短跑。
- `pnpm test:isolation` 使用 Docker Compose 验证开发拓扑的容器网络及凭据挂载隔离。`pnpm test:recovery` 还需专用 MySQL 容器、容器的启动凭据文件及同版本 `mysqlbinlog`，变量和要求见测试入口。 [恢复测试](tests/recovery/pitr.test.ts)
- `SUPER_AGENT_MIGRATION_DATABASE_URL=… pnpm migrate` 应用唯一的建库基线 `001_init.sql`。重复执行校验基线摘要。已完整应用旧开发迁移的库可登记同一基线，旧迁移历史不完整时会拒绝登记。 [建库脚本](apps/control/migrations/001_init.sql)
- `pnpm start` 启动控制服务。设置 `SUPER_AGENT_DATABASE_URL`，以及一套认证配置。开发使用 `SUPER_AGENT_ENABLE_LOCAL_AUTH=1` 及 `SUPER_AGENT_LOCAL_PRINCIPALS`。OIDC 使用 `SUPER_AGENT_OIDC_CONFIG` 指向受信配置文件，内容为 `issuer`、`audience`、公钥 `jwks` 及 `subjects` 映射。每个 `sub` 绑定一个工作空间主体和角色，更新映射或公钥后重启控制服务。后台消费者使用 `SUPER_AGENT_CONSUMER_SCOPES` 和可选的 `SUPER_AGENT_CONSUMER_LANES`。设置 `SUPER_AGENT_ARTIFACT_DIR` 启用本地制品存储。MySQL 连接可使用 `?tls=verify` 校验服务端身份。
- OIDC 模式读取 `SUPER_AGENT_RECOVERY_CONTROL_PATH`，按 `ingress`、`read`、`prepare`、`schedule`、`dispatch` 和 `reconcile` 开放作用域，缺少有效记录的方向保持冻结。通过 `SUPER_AGENT_PROCESS_GENERATION` 绑定部署代次，或在启动时读取独立文件的代次。`SUPER_AGENT_RECOVERY_JOURNAL_DIR` 保存独立限制记录，`pnpm recover:restrictions <tenant-id> <workspace-id>` 在全方向冻结的恢复库上重放限制。
- `pnpm start:dsh` 启动独立 Router 或 Worker。设置 `SUPER_AGENT_DSH_ROLE`、`SUPER_AGENT_DSH_PROVIDER`、`SUPER_AGENT_DSH_MODEL`、`SUPER_AGENT_CONTROL_URL` 和 `SUPER_AGENT_CONTROL_TOKEN_FILE`。内置 DeepSeek 文本适配器读取 `SUPER_AGENT_MODEL_KEY_FILE`，也可通过 `SUPER_AGENT_DSH_ADAPTER_PATH` 加载导出 `createAdapter()` 的受信模块。
- `pnpm start:executor` 启动受信执行进程。设置控制服务地址、执行身份令牌文件和 `SUPER_AGENT_EXECUTOR_SCOPE`。`SUPER_AGENT_PUBLISHER_PATH` 指定导出 `createPublisher()` 的受信模块。`SUPER_AGENT_EFFECT_EVIDENCE_DIR` 指定先于网络写入保全执行身份的独立目录，同一工作空间的受信执行节点使用同一证据域。两个进程都支持 `--once` 单轮执行。
- [运行镜像](deploy/runtime.Dockerfile) 从锁文件安装运行依赖并以低权限用户启动。构建通过企业代理时可用 BuildKit 的 `registry_ca` secret 提供受信 CA，镜像不保留该文件。

## 当前接口

- Connector 通过 `POST /v1/ingress/:connectorId` 受理事件，可通过 `poll-lease`、`poll-batch` 和 `coverage` 子路径提交轮询和覆盖证据。
- 工作空间管理员通过 `/v1/admin/connectors/:id` 登记独立的 Connector Manifest，通过 `/v1/admin/rules`、`/v1/admin/delegations` 和通知、外发权限子路径登记策略。`GET /v1/admin/runtime` 返回积压和未知结果等计数。
- 用户通过 `/v1/inbox`、`/v1/tickets/:id`、`/v1/tickets/:id/events` 和 `/v1/briefs` 查看工作，通过 `/v1/response-requests/:id/reply` 答复澄清。工单草稿先接受带摘要的验证，外发通过独立批准。
- `POST /v1/feedback` 记录收件人的反馈。工作空间管理员通过 `POST /v1/replays` 取得历史比较，以及经 `/v1/connectors/:id/semantic/:type` 显式授权可供 Router 使用的字段。
- 配置制品目录后，Worker 用 `/internal/v1/turns/artifacts` 上传有界制品，并在产出提交时引用。工单所有者可通过 `/v1/outputs/:id/artifacts/:artifactId` 下载当前可读的内容。

## 研发循环

每个实现切片以架构中的可复验场景为入口，运行针对性验证，修复失败并复跑相关回归测试。实际验证证据与下一步保存在 [开发验收记录](DEVELOPMENT.md)。

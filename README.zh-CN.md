# Super Agent

Super Agent 基于 DeepSeek Harness 和 MySQL 8.4，执行可持久化、可人工审批的工作流。Connector 提交事件，控制服务管理 Ticket 和审批，受信执行进程负责外部调用。服务重启、用户答复或提供方结果到达后，Worker 可以继续推进同一个 Ticket。

[English](README.md) · [架构设计](docs/super-agent-technical-design.md) · [实现范围](IMPLEMENTATION.md)

## 本地体验

准备 Node.js 24.12 或更新版本、pnpm 11.25.0、Bash 和 Docker Compose v2。使用 Corepack 时可以运行 `corepack enable`，它会读取 `package.json` 中固定的 pnpm 版本。

```sh
pnpm install --frozen-lockfile
pnpm demo
```

演示会启动独立的 MySQL 容器，用确定性模型和模拟提供方完成一轮定时对账。场景覆盖服务和 Worker 重启、结果审批及回执丢失后的查证。测试通过时，模拟提供方的实际写入恰好一次。演示结束后清理临时数据库，无需模型密钥。 [端到端用例](tests/acceptance/reconciliation.test.ts)

## 开发与部署

| 任务 | 入口 |
| --- | --- |
| 类型检查、单元和 Harness 契约测试 | `pnpm check` |
| MySQL 集成及端到端测试 | `pnpm test:integration` |
| 网络与凭据隔离测试 | `pnpm test:isolation` |
| 启动控制服务、Worker、执行进程 | [配置与运维](docs/configuration.md) |
| 查看已验证的故障场景和容量结果 | [验收记录](DEVELOPMENT.md) |

项目处于早期开发阶段。部署前需要针对实际身份系统、Connector、模型服务和恢复存储进行验证。 [交付边界](IMPLEMENTATION.md#3-验收与部署)

## 贡献与许可

[贡献指南](CONTRIBUTING.md) · [安全报告](SECURITY.md) · [Apache-2.0](LICENSE)

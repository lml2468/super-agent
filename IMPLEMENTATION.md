# Super Agent 修订实现方案与交付边界

本实施版沿用通用 Connector、DeepSeek Harness、MySQL 8.4 和内部 Ticket 四项架构决定。业务状态由控制服务提交。Connector 输入的推送、轮询、队列、人工提交和定时发生共用标准事件。提供方可以独立开发适配器，先声明接入模式、事件版本和能力版本，再授予具体实例的最小权限。 [完整架构与参考依据](docs/super-agent-technical-design.md)

```mermaid
flowchart LR
  Source[业务来源] --> Connector[受限 Connector]
  Connector --> Control[控制服务]
  Control <--> DB[(MySQL 8.4)]
  Control <--> Router[DSH Router]
  Control <--> Worker[DSH Worker]
  User[用户或工作空间管理员] <--> Control
  Control <--> Executor[受信执行进程]
  Executor --> Provider[外部提供方]
  Control --> Restrictions[(独立限制日志)]
  Executor --> Effects[(独立执行证据)]
```

## 1. 从事件到工单

| 边界 | 实现合同 |
| --- | --- |
| 标准入口 | 按租户、工作空间、实例、来源键和来源修订确认事件。一次事务提交事件和两路待办；同键同参回原回执。轮询同时提交游标、回执及本批待办，旧租约和回退代次不能推进。 |
| 注意力 | 有权确定性关键规则直接进入收件箱及可选的独立通知授权。选择带发生键的规则可归并同级证据，只给规则允许的升级预占新的通知额度。简报冻结窗口内的信号和覆盖证据，并识别此前已确认的投递。 |
| 语义研判 | Router 领取受限的字段投影，以实际 DSH 循环返回结构化建议。控制服务验收证据字段和当前规则修订。研判留在内部观察与规则评估边界。 |
| Ticket | 接单按工作空间、规则与业务键去重。新事实作为工单输入，正在执行的工单仍保持一个活动 Turn。后到事实可在当前产物验收后唤醒同一 Ticket 的下一轮。纯通知事件可以独立交付。 |
| 执行 | Attempt 与租约代次限定提交资格。澄清、答复、到期和用户控制持久化。新物理 DSH 会话从工单输入、有权记忆和已结清答复重建。一次轮次的领取次数保存在 MySQL，达到额度后进入可见失败。 |
| 产物 | 制品按摘要验证并暂存，提交时和产物记录原子绑定。批准前，工单所有者可查看内联草稿或下载仍可读取的制品。撤回来源或偏好限制后重新校验读取、验收及派发资格。 |

代码入口包括 [控制服务](apps/control/src/main.ts)、[Connector SDK](packages/connector-sdk/src/manifest.ts)、[执行运行时](apps/control/src/modules/execution/runtime.ts) 和 [DSH 宿主](apps/dsh-host/src/main.ts)。

## 2. 外发与恢复

每次外发都由控制服务复核具体动作、验收摘要、当前权限、目的地、有效期和恢复代次，再发放一次性资格。外部凭据由受信执行进程持有。执行进程消费资格后，先在独立证据域占用业务槽位，再调用提供方。槽位保存原执行编号及内容摘要，提供方回执不明时按原执行编号查证。对供应商安全重试，控制服务要求与原执行匹配的签名保护证据。 [动作闸门](apps/control/src/modules/effects/store.ts) · [执行证据](apps/connector-host/src/evidence.ts)

接管后的入口、读取、准备、调度和派发由外部代次控制。主库备份、binlog 和独立限制日志恢复后，按当前权限逐方向开放范围。执行账本保留回退前的业务槽位和执行编号，用于拒绝恢复后意外产生的新外发，并支持通过原编号对账。 [恢复回放](apps/control/src/replay-restrictions.ts) · [真实 MySQL 恢复测试](tests/recovery/pitr.test.ts)

## 3. 验收与部署

- 用锁定依赖执行类型检查、SDK 和 DSH 契约测试，随后对 MySQL 执行迁移、并发竞争及跨进程联测。
- 对隔离拓扑验证容器的网络连通与凭据可见范围，再验证运行镜像在只读文件系统、低权限模式下能够启动。
- 以 100 个工作空间、每秒 50 个新事件和 5 分钟峰值验证进入、规则发布、DSH 研判、批量轮询及积压排空。容量结果应连同测试具体组合报告。
- 实地试点需要配置真实身份签发方与来源、模型和受信驱动，提供跨节点制品及独立证据存储，并通过供应商原账本核对、写权限演练、覆盖率和运营指标验收。 [可复现命令](README.md) · [实测结果](DEVELOPMENT.md)

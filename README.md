# OutletBus

OutletBus 是一个可本地运行的通知中间件基线。它把同一业务对象的多次通知修订聚合为带版本的多语言、多媒介载荷，按受众路由到邮件、Webhook 或站内目标；每个目标有独立队列、租约、重试和持久回执。一个聚合可含多条来源通知：撤回其中任一来源时只移除该来源的贡献，其余有效来源的最新修订重新决定语言与媒介；已收到含被撤来源版本的目标收到新版本更正（旧的未送投递在同一事务内取消，不能越过更正），只有聚合再无剩余内容时才对已送达目标生成关联原回执的撤回动作。所有权威状态写入单一原子快照，进程重启会从回执和队列状态继续对账，避免把一个通道的成功或失败传播到另一个通道。

## 生产目录

- `aggregate`：合并通知修订、语言回退、抑制和聚合版本。
- `route`：把受众和通知规则解析为目标级裁决。
- `delivery`：目标级队列、租约、退避、取消和终态。
- `channel`：本地文件目标和真实 localhost Webhook 投递契约。
- `receipt`：不可变送达/撤回回执及关联关系。
- `retract`：按来源撤回重算聚合，并根据已送回执与未送队列生成“更正投递或撤回投递 + 取消清单”计划。
- `storage` 与 `history`：原子持久化、v1 读取兼容和操作历史。
- `reconcile`：重启后独立检查队列状态与回执关系。
- `api`、`service`：HTTP 入口和跨职责事务编排。

## 运行

```text
go test ./...
go run ./cmd/outletbus -listen 127.0.0.1:8087 -data ./var
```

接口包括：配置受众目标 `POST /v1/targets/{audience}`、发布 `POST /v1/notices`、撤回 `POST /v1/notices/{id}/retract`、驱动队列 `POST /v1/dispatch`，以及读取 `/v1/state`、`/v1/history/{key}`、`/v1/audit`。示例和测试只使用本地文件或 localhost，不连接真实外部接收者。

## 持久和恢复边界

生产状态文件使用临时文件、文件同步和原子替换提交。故障点 `store.after-write-before-sync`、`store.after-sync-before-rename`、`store.after-rename` 用于作者侧控制交错；它们不暴露在普通 HTTP 入口。`examples/v1-state.json` 是由旧格式合同保存的代表性样本，当前读路径会把 `sent` 映射为 `delivered`。通道投递使用稳定 delivery ID 作为幂等键，本地目标会拒绝同键重复落第二条效果。

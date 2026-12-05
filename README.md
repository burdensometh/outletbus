# OutletBus

OutletBus 是一个可本地运行的通知中间件基线。它把同一业务对象的多次通知修订聚合为带版本的多语言、多媒介载荷，按受众路由到邮件、Webhook 或站内目标；每个目标有独立队列、租约、重试和持久回执。源通知撤回后，未送达目标被取消，已经送达的目标收到关联原回执的撤回动作。所有权威状态写入单一原子快照，进程重启会从回执和队列状态继续对账，避免把一个通道的成功或失败传播到另一个通道。

## 生产目录

- `aggregate`：合并通知修订、语言回退和聚合版本。
- `policy` 与 `adjudicator`：版本化规则集评估，以及记录全部命中规则、通知事实与目标事实的不可变抑制裁决；区分硬禁止与可过期静默，负责静默到期放行和解释查询。
- `route`：通道能力与目标地址方案校验。
- `delivery`：目标级队列、租约、退避、取消和终态。
- `channel`：本地文件目标和真实 localhost Webhook 投递契约。
- `receipt`：不可变送达/撤回回执及关联关系。
- `retract`：根据已送回执与未送队列生成撤回计划。
- `storage` 与 `history`：原子持久化、v1 读取兼容和操作历史。
- `reconcile`：重启后独立检查队列状态、回执关系与无裁决抑制。
- `api`、`service`：HTTP 入口和跨职责事务编排。

## 运行

```text
go test ./...
go run ./cmd/outletbus -listen 127.0.0.1:8087 -data ./var
```

接口包括：配置受众目标 `POST /v1/targets/{audience}`、发布 `POST /v1/notices`、撤回 `POST /v1/notices/{id}/retract`、驱动队列 `POST /v1/dispatch`，以及读取 `/v1/state`、`/v1/history/{key}`、`/v1/audit`。示例和测试只使用本地文件或 localhost，不连接真实外部接收者。

## 版本化抑制裁决

抑制不再是单个原因字符串。规则集（严重度门槛、封禁通道、可过期静默）带版本号持久化于快照，通过 `POST /v1/rules` 更新，每次更新单调递增版本；`GET /v1/rules` 读取当前版本。

发布时，每个被抑制的目标都生成一条不可变裁决（`verdicts`），记录：命中的全部规则及各自的硬/软属性、裁决时刻的规则版本、通知事实快照（优先级、修订、请求通道等）和目标事实快照（启用状态、最低级别、通道等）。硬禁止（`hard=true`：严重度不足、通道封禁、目标停用等）只能由新通知的新裁决解除；可过期静默（`hard=false`，带 `expires_at`）到期后可放行。

静默到期处理（`POST /v1/suppressions/reap`，也在每次 `dispatch` 的同一事务内惰性执行）只依据持久化的历史裁决判断，不重新套用当前规则：仍有硬禁止或未到期静默的目标继续抑制；所有静默到期且无硬禁止的目标，以**原载荷**（digest 不变）重新入队，绝不重算成新载荷。裁决只追加 `released_at`/`release_reason`/`released_causes` 轨迹，原始原因与规则版本保持不变，因此规则更新不追溯历史裁决，重启后重放到期扫描与持续运行结果一致。

解释查询：`GET /v1/suppressions/deliveries/{id}` 说明单个目标为何未送以及后来为何放行；`GET /v1/suppressions/aggregates/{key}` 列出聚合下全部裁决。审计会把“处于 suppressed 却没有裁决”的遗留 delivery 标记为 `suppression-without-verdict`。

## 持久和恢复边界

生产状态文件使用临时文件、文件同步和原子替换提交。故障点 `store.after-write-before-sync`、`store.after-sync-before-rename`、`store.after-rename` 用于作者侧控制交错；它们不暴露在普通 HTTP 入口。`examples/v1-state.json` 是由旧格式合同保存的代表性样本，当前读路径会把 `sent` 映射为 `delivered`。通道投递使用稳定 delivery ID 作为幂等键，本地目标会拒绝同键重复落第二条效果。

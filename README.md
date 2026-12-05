# OutletBus

OutletBus 是一个可本地运行的通知中间件基线。它把同一业务对象的多次通知修订聚合为带版本的多语言、多媒介载荷，按受众路由到邮件、Webhook 或站内目标；每个目标有独立队列、租约、重试和持久回执。源通知撤回后，未送达目标被取消，已经送达的目标收到关联原回执的撤回动作。所有权威状态写入单一原子快照，进程重启会从回执和队列状态继续对账，避免把一个通道的成功或失败传播到另一个通道。

## 生产目录

- `aggregate`：合并通知修订、语言回退、抑制和聚合版本。
- `route`：把受众和通知规则解析为目标级裁决。
- `delivery`：目标级队列、租约、退避、取消和终态。
- `channel`：本地文件目标和真实 localhost Webhook 投递契约。
- `receipt`：不可变送达/撤回回执及关联关系，v3 聚合/目标索引、水位回填引擎与索引优先查询。
- `retract`：根据已送回执与未送队列生成撤回计划。
- `storage` 与 `history`：原子持久化、v1/v2 读取兼容、v3 索引回填水位和操作历史。
- `reconcile`：重启后独立检查队列状态与回执关系。
- `api`、`service`：HTTP 入口和跨职责事务编排。

## 运行

```text
go test ./...
go run ./cmd/outletbus -listen 127.0.0.1:8087 -data ./var
```

接口包括：配置受众目标 `POST /v1/targets/{audience}`、发布 `POST /v1/notices`、撤回 `POST /v1/notices/{id}/retract`、驱动队列 `POST /v1/dispatch`、触发/查询 v3 目标索引回填 `POST /v1/backfill` 与 `GET /v1/backfill`，以及读取 `/v1/state`、`/v1/history/{key}`、`/v1/audit`。示例和测试只使用本地文件或 localhost，不连接真实外部接收者。

## 状态格式 v3 与目标索引回填

状态文件当前为 `schema_version: 3`：在原有 `receipts` 权威事实之外新增 `receipt_index`（`aggregate_key -> target_id -> receipt_id[]`），把“按聚合 + 目标扫描全表”的回执查询收敛到单个目标桶；送达（`delivered`）与撤回（`retracted`）两侧回执都进入同一索引。`index_backfill` 是在线回填的持久水位（排序回执 ID 游标、批次数、`completed` 完成标记）。

- 打开 v1/v2 存量时读路径仍可直接解码（v1 的 `sent` 映射为 `delivered`，v2 原样读取）；首次升级写 v3 前，原文件字节会复制为 `outletbus.json.pre-v3.bak`，且 `receipts` 全量保留——完成标记置位前不丢弃任何可重建依据，索引随时可由回执地图整体重建。
- 回填按持久游标分批提交，每批与水位、索引合并在同一个原子快照里落盘；索引按回执 ID 去重，中断（进程退出或注入故障）后从最后持久水位继续，重放同一批不会增生条目。
- 回填期间的新送达和新撤回由 `receipt.Ledger.Commit` 在同一事务内写入 `receipts` 与目标索引；回填未完成时查询（`receipt.GroupByTarget`、`Ledger.DeliveredFor/LatestByTarget`、`retract.Build`）自动回退到权威回执全表扫描，完成后才走索引，因此任一侧、新旧回执都不会漏。
- 进程启动时 `cmd/outletbus` 会在后台自动执行一次回填；库使用者可调用 `storage.Store.BackfillIndexBatch`（单批、可插写）、`storage.Store.BackfillIndex`（跑到完成）或 `service.Service.BackfillIndex`，HTTP 侧用 `POST /v1/backfill`（可选 `{"batch": N}`）。

## 持久和恢复边界

生产状态文件使用临时文件、文件同步和原子替换提交。故障点 `store.after-write-before-sync`、`store.after-sync-before-rename`、`store.after-rename` 用于作者侧控制交错；它们不暴露在普通 HTTP 入口。回填批处理另有 `store.backfill.before-commit` 与 `store.backfill.after-batch` 两个交错点（仅在被武装时生效）。`examples/v1-state.json` 是由旧格式合同保存的代表性样本，当前读路径会把 `sent` 映射为 `delivered`。通道投递使用稳定 delivery ID 作为幂等键，本地目标会拒绝同键重复落第二条效果。

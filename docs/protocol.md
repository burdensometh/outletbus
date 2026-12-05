# HTTP contract

时间使用 RFC 3339。发布对象的 `id` 与 `revision` 构成源修订身份，`aggregate_key` 决定内容合并范围。目标 `id` 是投递身份的一部分，同一聚合版本对同一目标只创建一条 delivery。返回 JSON 中 `deliveries`、`receipts` 与 `history` 是可直接对照的持久事实。

撤回不是删除历史。已送达目标生成新的撤回 delivery，其回执通过 `retracts_receipt` 指回原送达回执；还未送达的 delivery 进入 `cancelled`。任何单目标失败只更新该 delivery 的 attempt、next_attempt_at 和 last_error，不回滚其他目标的独立回执。

Webhook 只接受 `http`/`https` 地址，并发送 `Idempotency-Key`。本仓演示应使用 127.0.0.1 上的假接收器。文件通道按目标写 JSONL，可用于邮件和站内通知的本地替身。

## 目标级重开

`POST /v1/deliveries/{id}/retry` 带 `operation_id` 重开单个 `dead` delivery（路径中的 id 含 `/` 时需 URL 转义），不影响同聚合其他目标。请求体可带 `attempts`（本轮尝试预算，缺省用队列上限）和 `reason`。同一 `operation_id` 以相同内容重放时返回首次记录的结果（`replayed: true`），不产生新状态；复用标识但内容不同（目标、`attempts` 或 `reason` 任一变化）返回 409。重开保留原载荷、目标事实与既有失败历史（`attempt`、`last_error`），并写入新的 `attempt_ceiling` 作为本轮尝试上限。若源通知已撤回，原内容不会再次发送：delivery 进入 `cancelled`，必要时为该目标补一条撤回补偿 delivery 并在响应的 `compensation_id` 中返回；dead 的撤回 delivery 本身重开即为补偿。操作记录持久化在快照 `operations` 中，重启后重放语义不变。

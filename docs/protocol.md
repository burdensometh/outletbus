# HTTP contract

时间使用 RFC 3339。发布对象的 `id` 与 `revision` 构成源修订身份，`aggregate_key` 决定内容合并范围。目标 `id` 是投递身份的一部分，同一聚合版本对同一目标只创建一条 delivery。返回 JSON 中 `deliveries`、`receipts` 与 `history` 是可直接对照的持久事实。

撤回不是删除历史。已送达目标生成新的撤回 delivery，其回执通过 `retracts_receipt` 指回原送达回执；还未送达的 delivery 进入 `cancelled`。任何单目标失败只更新该 delivery 的 attempt、next_attempt_at 和 last_error，不回滚其他目标的独立回执。

Webhook 只接受 `http`/`https` 地址，并发送 `Idempotency-Key`。本仓演示应使用 127.0.0.1 上的假接收器。文件通道按目标写 JSONL，可用于邮件和站内通知的本地替身。

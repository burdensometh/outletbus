# HTTP contract

时间使用 RFC 3339。发布对象的 `id` 与 `revision` 构成源修订身份，`aggregate_key` 决定内容合并范围。目标 `id` 是投递身份的一部分，同一聚合版本对同一目标只创建一条 delivery。返回 JSON 中 `deliveries`、`receipts` 与 `history` 是可直接对照的持久事实。

撤回不是删除历史。已送达目标生成新的撤回 delivery，其回执通过 `retracts_receipt` 指回原送达回执；还未送达的 delivery 进入 `cancelled`。任何单目标失败只更新该 delivery 的 attempt、next_attempt_at 和 last_error，不回滚其他目标的独立回执。

Webhook 只接受 `http`/`https` 地址，并发送 `Idempotency-Key`。本仓演示应使用 127.0.0.1 上的假接收器。文件通道按目标写 JSONL，可用于邮件和站内通知的本地替身。

发布对象的 `depends_on` 是源通知 id 列表，声明本通知依赖那些通知的成功送达。依赖按目标生效：每个依赖 delivery 携带 `waits_for` 边（前项通知、聚合键与版本），进入 `waiting` 状态，只有同一目标拿到前项聚合版本不低于钉住版本的 `delivered` 回执后才放行回 `queued`；不同目标的回执不能解锁。前项被撤回，或前项对该目标的最新投递进入 `dead`（确定送达失败）时，尚未发送的依赖 delivery 得到终态 `blocked` 裁决并记录 `blocked_cause`；已发出的投递不受影响。未知前项与循环依赖（含自依赖）在入队前拒绝发布。`waiting`/`blocked` 与 `waits_for` 随快照持久化，进程重启后按原因果继续等待；无依赖的 delivery 与其他目标的投递互不影响。

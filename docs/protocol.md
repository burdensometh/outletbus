# HTTP contract

时间使用 RFC 3339。发布对象的 `id` 与 `revision` 构成源修订身份，`aggregate_key` 决定内容合并范围。目标 `id` 是投递身份的一部分，同一聚合版本对同一目标只创建一条 delivery。返回 JSON 中 `deliveries`、`receipts` 与 `history` 是可直接对照的持久事实。

撤回不是删除历史。撤回接口 `POST /v1/notices/{id}/retract` 中的 `{id}` 是**来源通知 ID**；一个 `aggregate_key` 下可以有多个来源通知，撤回只作用于指定来源，不会撤掉整组。

撤回某来源时，聚合在同一个原子快照事务内从其余仍有效来源的**最新修订**重新合并 `locales` 与 `media`（按各来源最新修订被接受的历史顺序做 last-writer-wins，顺序在重启后仍可由 `history` 的 sequence 重建），聚合版本加一：被撤来源独占的语言/媒介键消失，被它覆盖过的键恢复为由剩余来源最新修订决定的值；`retracted_notice_ids` 记录已撤回来源。

随后按重算结果分两种目标动作：

- 仍有剩余内容：每个已有 `delivered` 回执的目标收到一个**更正版本**投递，ID 沿用 `send-{aggregate_key}-v{新版本}-{target}`，载荷是重算后按目标语言回退渲染的完整内容；更正走普通 Deliver 路径，其回执用 `corrects_receipt` 指回被更正的最新送达回执。此模式不生成撤回投递。
- 没有任何剩余内容：才为这些目标生成 `retract-{aggregate_key}-v{新版本}-{target}` 撤回投递，其回执通过 `retracts_receipt` 指回该目标最新送达回执（可能正是上一轮更正版本的回执）。

无论哪种模式，该聚合下所有 `queued`/`retry`/`leased` 的旧版本投递都会在生成新计划的同一事务中进入 `cancelled`，因此未送旧版不可能越过更正继续发送；`delivered`/`retracted` 是不可变事实，`dead`/`suppressed` 本就不会被认领。重复撤回同一来源是幂等 no-op，不重复 bump 版本或追加计划。所有重算输入都在单一持久快照中，进程重启后继续队列对账即可得到与完整历史重放一致的结果。

任何单目标失败只更新该 delivery 的 attempt、next_attempt_at 和 last_error，不回滚其他目标的独立回执。

Webhook 只接受 `http`/`https` 地址，并发送 `Idempotency-Key`。本仓演示应使用 127.0.0.1 上的假接收器。文件通道按目标写 JSONL，可用于邮件和站内通知的本地替身。

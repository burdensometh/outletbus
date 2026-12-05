# HTTP contract

时间使用 RFC 3339。发布对象的 `id` 与 `revision` 构成源修订身份，`aggregate_key` 决定内容合并范围。目标 `id` 是投递身份的一部分，同一聚合版本对同一目标只创建一条 delivery。返回 JSON 中 `deliveries`、`receipts` 与 `history` 是可直接对照的持久事实。

## 聚合窗口

同一 `aggregate_key` 的连续修订现在进入一个持久化窗口（默认 2 秒，可由服务配置覆盖），发布事件只推进聚合版本与内容，不创建 delivery。窗口在 `deadline` 到期后的第一次 `POST /v1/dispatch` 内原子封存：为该窗口只生成**一个**聚合版本、每个目标一条 delivery，随后删除窗口。因此接收者不会连续看到同一事件的逐版内容。

- 语言与媒介按各自最新修订合成：某语言缺席的修订不会抹掉它，低修订不会覆盖高修订；`locale_source` / `media_source` 记录每个槽位当前归属的 `notice_id` 与 `revision`。
- 窗口状态（`windows`）写入同一原子快照。进程在截止前后重启都从持久窗口恢复，只会产生确定的一个版本；已提交但返回错误的冲刷在重启后也只会补投一次。
- 撤回到达时窗口被直接丢弃，缓冲内容不会在撤回后放出；未送达的 delivery 进入 `cancelled`，已送达的旧版回执保持不可变，撤回回执通过 `retracts_receipt` 指回它，不会伪造成"从未送达"。
- 已撤回的聚合是终态，迟到的修订或再次发布都会被拒绝。

撤回不是删除历史。已送达目标生成新的撤回 delivery，其回执通过 `retracts_receipt` 指回原送达回执；还未送达的 delivery 进入 `cancelled`。任何单目标失败只更新该 delivery 的 attempt、next_attempt_at 和 last_error，不回滚其他目标的独立回执。

Webhook 只接受 `http`/`https` 地址，并发送 `Idempotency-Key`。本仓演示应使用 127.0.0.1 上的假接收器。文件通道按目标写 JSONL，可用于邮件和站内通知的本地替身。

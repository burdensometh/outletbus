# HTTP contract

时间使用 RFC 3339。发布对象的 `id` 与 `revision` 构成源修订身份，`aggregate_key` 决定内容合并范围。目标 `id` 是投递身份的一部分，同一聚合版本对同一目标只创建一条 delivery。返回 JSON 中 `deliveries`、`receipts` 与 `history` 是可直接对照的持久事实。

撤回不是删除历史。撤回计划完全由快照中的持久事实推导，权威依据是真实送达回执而非可变的受众配置：

- 只有存在 `delivered` 回执、且尚无 `retracted` 回执指回它的目标才会生成撤回 delivery；撤回回执通过 `retracts_receipt` 指回原送达回执。
- 撤回之后才加入受众、从未收到原内容的目标没有送达回执，永远不会收到撤回。
- 送达之后才从受众删除的目标，其送达回执仍在，撤回补偿仍会送达该目标；目标地址从原 delivery（缺失时从回执）重建。
- 撤回 delivery 的 ID 只由聚合身份与目标身份决定，重复撤回复用同一条计划记录与同一条回执链，已成功撤回的目标不会重复动作。
- 还未送达的原 delivery 进入 `cancelled`；撤回 delivery 自身不会被取消。
- 任何单目标失败只更新该 delivery 的 attempt、next_attempt_at 和 last_error，不回滚其他目标的独立回执；进程重启后只继续停在 `retry`/`retracting` 等未终态的撤回，已完成目标保持终态。

Webhook 只接受 `http`/`https` 地址，并发送 `Idempotency-Key`。本仓演示应使用 127.0.0.1 上的假接收器。文件通道按目标写 JSONL，可用于邮件和站内通知的本地替身。

# HTTP contract

时间使用 RFC 3339。发布对象的 `id` 与 `revision` 构成源修订身份，`aggregate_key` 决定内容合并范围。目标 `id` 是投递身份的一部分，同一聚合版本对同一目标只创建一条 delivery。返回 JSON 中 `deliveries`、`receipts` 与 `history` 是可直接对照的持久事实。

撤回不是删除历史。已送达目标生成新的撤回 delivery，其回执通过 `retracts_receipt` 指回原送达回执；还未送达的 delivery 进入 `cancelled`。任何单目标失败只更新该 delivery 的 attempt、next_attempt_at 和 last_error，不回滚其他目标的独立回执。

## 受众目标配置版本

`POST /v1/targets/{audience}` 是对整个受众目标集合的替换，并原子地产生一个新的 `target_config_version`。发布时会读取当前受众的完整版本快照，返回对象携带 `target_config_version` 与逐个目标的 `decisions`。每个 delivery 以及聚合都记录它绑定的 `target_config_version`；该版本内目标的启用状态、地址和语言都来自同一快照。替换与发布共享同一串行化提交，因此一次发布只会看到完整旧版或完整新版。

配置版本只影响之后的发布。重试、撤回和重启对账都从首次投递冻结在 delivery 上的目标事实读取地址与语言，不会被后续替换改写。同一 `notice id` 与 `revision` 的重复发布返回首次绑定的配置版本、裁决和聚合版本，且不创建新的 delivery。

Webhook 只接受 `http`/`https` 地址，并发送 `Idempotency-Key`。本仓演示应使用 127.0.0.1 上的假接收器。文件通道按目标写 JSONL，可用于邮件和站内通知的本地替身。

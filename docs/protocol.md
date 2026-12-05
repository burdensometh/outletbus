# HTTP contract

时间使用 RFC 3339。发布对象的 `id` 与 `revision` 构成源修订身份，`aggregate_key` 决定内容合并范围。目标 `id` 是投递身份的一部分，同一聚合版本对同一目标只创建一条 delivery。返回 JSON 中 `deliveries`、`receipts` 与 `history` 是可直接对照的持久事实。

撤回不是删除历史。已送达目标生成新的撤回 delivery，其回执通过 `retracts_receipt` 指回原送达回执；还未送达的 delivery 进入 `cancelled`。任何单目标失败只更新该 delivery 的 attempt、next_attempt_at 和 last_error，不回滚其他目标的独立回执。

Webhook 只接受 `http`/`https` 地址，并发送 `Idempotency-Key`。本仓演示应使用 127.0.0.1 上的假接收器。文件通道按目标写 JSONL，可用于邮件和站内通知的本地替身。

## 抑制裁决合同

规则集通过 `POST /v1/rules` 整体替换，服务端忽略请求体里的版本号并把版本单调加一；规则只影响此后发布产生的裁决。每个被抑制的目标在 `verdicts` 中持有一条不可变裁决，其 `rule_version` 固定为裁决时刻的规则版本，`notice` 与 `target` 是裁决所用事实的快照，`causes` 列出同时命中的全部规则。`hard` 为真的原因（严重度不足、通道封禁、目标停用、级别不足、通道未请求）是硬禁止；`hard` 为假且带 `expires_at` 的原因是可过期静默。

`POST /v1/suppressions/reap` 返回 `released` 与 `retained`：放行只发生在没有任何硬原因、且全部静默都已到期时，原 delivery 带着未改动的载荷摘要回到 `queued`；裁决本身只追加 `released_at`、`release_reason` 与 `released_causes`，历史原因不删除、不重写。`GET /v1/suppressions/deliveries/{id}` 与 `GET /v1/suppressions/aggregates/{key}` 同时呈现当前队列状态、原始命中原因和放行轨迹，用于回答“为何未送”和“后来为何放行”。

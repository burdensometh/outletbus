# HTTP contract

时间使用 RFC 3339。发布对象的 `id` 与 `revision` 构成源修订身份，`aggregate_key` 决定内容合并范围。目标 `id` 是投递身份的一部分，同一聚合版本对同一目标只创建一条 delivery。返回 JSON 中 `deliveries`、`receipts` 与 `history` 是可直接对照的持久事实。

撤回不是删除历史。已送达目标生成新的撤回 delivery，其回执通过 `retracts_receipt` 指回原送达回执；还未送达的 delivery 进入 `cancelled`。任何单目标失败只更新该 delivery 的 attempt、next_attempt_at 和 last_error，不回滚其他目标的独立回执。

Webhook 只接受 `http`/`https` 地址，并发送 `Idempotency-Key`。本仓演示应使用 127.0.0.1 上的假接收器。文件通道按目标写 JSONL，可用于邮件和站内通知的本地替身。

## 状态版本与目标索引

持久快照的 `schema_version` 当前为 3。v3 在 `receipts`（权威、不可变的回执地图）之外携带 `receipt_index`：以 `aggregates.<aggregate_key>.<target_id>.receipts[]` 保存每个聚合-目标桶的回执 ID（有序、去重），送达与撤回回执都在索引中，查询再按 ID 回查 `receipts` 得到状态与时间。`index_backfill` 记录在线回填水位：`cursor` 为已按回执 ID 排序处理到的最后一个 ID，`batches` 为已提交批次数，`completed` 是完成标记。

v1/v2 文件可直接读取（v1 的 `state:"sent"` 读作 `delivered`）。回填按批经原子快照提交，水位与索引同事务持久化；任何批次重放都按回执 ID 幂等合并，不会产生重复条目。回填未完成时查询走权威扫描，完成后走索引；回填期间新提交的回执由回执提交路径同步写入索引。完成标记置位前，`receipts` 与升级前复制的 `*.pre-v3.bak` 都保留，索引可随时从回执重建。运维接口为 `POST /v1/backfill`（可带 `{"batch": N}` 跑完整回填）与 `GET /v1/backfill`（水位与覆盖统计）。

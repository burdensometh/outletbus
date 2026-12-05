package retract

import (
	"fmt"
	"sort"
	"time"

	"outletbus/model"
)

// Plan 描述一次撤回要做的全部动作。它完全由快照中的持久事实推导：
// Cancel 覆盖仍在投递途中的原 delivery；Retract 只覆盖存在成功送达回执、
// 且尚无成功撤回回执的目标。
type Plan struct {
	Cancel  []string
	Retract []model.Delivery
}

// Build 依据真实送达回执与队列当前状态生成撤回计划。
//
// 受众配置的增删不影响计划判定：
//   - 后来新增、从未收到原内容的目标没有送达回执，不会进入计划；
//   - 后来删除的已送达目标，其送达回执与原 delivery 仍在快照中，仍会被补偿撤回；
//   - 已成功撤回的目标不会再次出现在计划中；
//   - 已有撤回 delivery 但尚未成功（重试/租约/死亡）的目标复用原 delivery ID，
//     由队列与回执幂等保证不产生第二条效果。
func Build(snapshot model.Snapshot, aggregate model.Aggregate, reason string, now time.Time) Plan {
	plan := Plan{}

	// 已成功撤回的原送达回执 ID 集合。撤回回执通过 RetractsReceipt 指回原回执，
	// 这是“目标已经完成撤回”的权威事实，独立于受众配置是否仍包含该目标。
	retractedOrigins := map[string]bool{}
	for _, r := range snapshot.Receipts {
		if r.AggregateKey != aggregate.Key || r.State != model.DeliveryRetracted {
			continue
		}
		if r.RetractsReceipt != "" {
			retractedOrigins[r.RetractsReceipt] = true
		}
	}

	// 每个目标最新一条成功送达回执，代表该目标真实收到过的最后一版原内容。
	latestDelivered := map[string]model.Receipt{}
	for _, r := range snapshot.Receipts {
		if r.AggregateKey != aggregate.Key || r.State != model.DeliveryDelivered {
			continue
		}
		old, ok := latestDelivered[r.TargetID]
		if !ok || old.AggregateVersion < r.AggregateVersion {
			latestDelivered[r.TargetID] = r
		}
	}

	// 仍在途中的原投递直接取消；撤回 delivery 自身（Supersedes 非空）不在取消范围。
	for id, d := range snapshot.Deliveries {
		if d.AggregateKey != aggregate.Key || d.Supersedes != "" {
			continue
		}
		switch d.State {
		case model.DeliveryQueued, model.DeliveryRetry, model.DeliveryLeased:
			plan.Cancel = append(plan.Cancel, id)
		}
	}

	// 只为“真实送达且尚未成功撤回”的目标生成撤回动作。
	targetIDs := make([]string, 0, len(latestDelivered))
	for targetID := range latestDelivered {
		targetIDs = append(targetIDs, targetID)
	}
	sort.Strings(targetIDs)
	for _, targetID := range targetIDs {
		r := latestDelivered[targetID]
		if retractedOrigins[r.ID] {
			continue
		}
		// 撤回 delivery ID 只依赖聚合身份与目标身份，不依赖调用次数，
		// 因此重复撤回会复用同一条计划记录与同一份回执链。
		id := fmt.Sprintf("retract-%s-v%d-%s", aggregate.Key, aggregate.Version, targetID)
		// 目标快照优先取原 delivery 上固化的目标，保证受众配置删除该目标后仍可补偿；
		// 原 delivery 缺失时回退到送达回执上可重建的最小目标信息。
		target := targetFor(snapshot, r)
		d := model.Delivery{
			ID:               id,
			AggregateKey:     aggregate.Key,
			AggregateVersion: aggregate.Version,
			Target:           target,
			State:            model.DeliveryRetracting,
			Supersedes:       r.ID,
			CreatedAt:        now,
			UpdatedAt:        now,
			Payload: model.Payload{
				AggregateKey: aggregate.Key,
				Version:      aggregate.Version,
				Digest:       r.PayloadDigest,
			},
		}
		// 复用既有撤回计划：如果该 delivery 已存在（例如上次撤回后停在 retry/dead），
		// 保留其 attempt、退避与错误状态，仅在尚未进入终态时继续推进。
		if old, ok := snapshot.Deliveries[id]; ok {
			d = old
		}
		plan.Retract = append(plan.Retract, d)
	}

	sort.Strings(plan.Cancel)
	sort.Slice(plan.Retract, func(i, j int) bool { return plan.Retract[i].Target.ID < plan.Retract[j].Target.ID })
	return plan
}

// targetFor 从持久事实重建撤回动作的目标信息，不依赖可变的受众配置。
func targetFor(snapshot model.Snapshot, r model.Receipt) model.Target {
	if origin, ok := snapshot.Deliveries[r.DeliveryID]; ok {
		return origin.Target
	}
	return model.Target{ID: r.TargetID, Kind: r.Kind}
}

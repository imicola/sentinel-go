package main

// budget.go：W49 切片 ③ 节点池级并发预算。
// 以命名空间内单一版本化 ConfigMap（maintenance-pool-budget-<poolName>）作为 etcd MVCC
// 串行点，通过 metadata.resourceVersion 乐观锁保护同池多份 MaintenancePlan 的并发上限。
// 本文件已给出数据结构、命名规则与严格解析/序列化辅助函数；
// 核心 CAS 预留/幂等认领（ReservePoolSlot）与释放（ReleasePoolSlot）留待 TODO(step-1) 实现。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	poolBudgetConfigMapPrefix = "maintenance-pool-budget-"
	poolBudgetMaxKey          = "maxConcurrent"
	poolBudgetHoldersKey      = "holders"
	maxBudgetCASRetries       = 5
)

// ErrInvalidPoolBudgetConfig：池预算 ConfigMap 缺失/非法配置（如 maxConcurrent <= 0、
// holders JSON 损坏或异常空 resourceVersion）。调用方须 fail-closed 交人工，绝不静默放行。
var ErrInvalidPoolBudgetConfig = errors.New("invalid pool budget config")

// PoolBudgetHolder：单个正在占用节点池维护名额的申请审计记录。
// 槽位唯一身份是 map 的 key（string(plan.UID)），结构体字段供 kubectl get cm 现场排障。
type PoolBudgetHolder struct {
	PlanName   string `json:"planName"`
	NodeName   string `json:"nodeName"`
	AcquiredAt string `json:"acquiredAt"`
}

// PoolBudgetState：解析校验后的池预算状态快照。
type PoolBudgetState struct {
	MaxConcurrent int
	Holders       map[string]PoolBudgetHolder
}

// PoolReserveResult：一次名额预留尝试的返回值。
type PoolReserveResult struct {
	// Acquired 为 true 表示本申请当前已持有该节点池名额（新预留或同 UID 幂等认领）。
	Acquired bool
	// AlreadyHeld 为 true 表示命中同 UID 幂等认领，未额外扣槽也无需发起 Update。
	AlreadyHeld bool
	// ActiveCount 为本轮生效后（或被拒绝时观察到的）占用数。
	ActiveCount int
	// MaxConcurrent 为该池配置的最大并发维护数。
	MaxConcurrent int
}

// PoolBudgetConfigMapName：按节点池名称生成对应的预算 ConfigMap 名字。
func PoolBudgetConfigMapName(poolName string) string {
	return poolBudgetConfigMapPrefix + poolName
}

// parsePoolBudgetConfigMap：严格解析并校验池预算 ConfigMap。
// 约定：
//   - maxConcurrent 必须存在且为 > 0 的整数，否则包装返回 ErrInvalidPoolBudgetConfig；
//   - holders 缺失或空字符串视为 {}；非空但 JSON 非法时包装返回 ErrInvalidPoolBudgetConfig；
//   - 返回的 Holders 保证非 nil map，可直接读写。
func parsePoolBudgetConfigMap(cm *corev1.ConfigMap) (PoolBudgetState, error) {
	if cm == nil {
		return PoolBudgetState{}, fmt.Errorf("%w: configmap is nil", ErrInvalidPoolBudgetConfig)
	}
	rawMax := strings.TrimSpace(cm.Data[poolBudgetMaxKey])
	if rawMax == "" {
		return PoolBudgetState{}, fmt.Errorf("%w: missing %s", ErrInvalidPoolBudgetConfig, poolBudgetMaxKey)
	}
	maxConcurrent, err := strconv.Atoi(rawMax)
	if err != nil || maxConcurrent <= 0 {
		return PoolBudgetState{}, fmt.Errorf("%w: %s=%q must be positive integer", ErrInvalidPoolBudgetConfig, poolBudgetMaxKey, rawMax)
	}

	holders := make(map[string]PoolBudgetHolder)
	rawHolders := strings.TrimSpace(cm.Data[poolBudgetHoldersKey])
	if rawHolders != "" {
		if err := json.Unmarshal([]byte(rawHolders), &holders); err != nil {
			return PoolBudgetState{}, fmt.Errorf("%w: parse %s: %v", ErrInvalidPoolBudgetConfig, poolBudgetHoldersKey, err)
		}
		if holders == nil {
			holders = make(map[string]PoolBudgetHolder)
		}
	}

	return PoolBudgetState{
		MaxConcurrent: maxConcurrent,
		Holders:       holders,
	}, nil
}

// writePoolBudgetHolders：将 holders 编码回 cm.Data["holders"]。
// 注意：本函数就地修改 cm.Data，完整保留 cm.ResourceVersion 供后续 CAS Update 使用。
func writePoolBudgetHolders(cm *corev1.ConfigMap, holders map[string]PoolBudgetHolder) error {
	if holders == nil {
		holders = make(map[string]PoolBudgetHolder)
	}
	raw, err := json.Marshal(holders)
	if err != nil {
		return fmt.Errorf("marshal pool budget holders: %w", err)
	}
	if cm.Data == nil {
		cm.Data = make(map[string]string)
	}
	cm.Data[poolBudgetHoldersKey] = string(raw)
	return nil
}

// ReservePoolSlot：向节点池单一版本化 ConfigMap 申请（或幂等认领）一个维护并发名额。
//
// TODO(step-1)：按讲义第 3～4 章实现有界 resourceVersion CAS 预留循环（最多尝试 maxBudgetCASRetries 次）：
//  1. 校验 plan != nil、plan.Spec.PoolName != ""、plan.UID != ""（非法则返回 ErrInvalidPoolBudgetConfig）。
//  2. 构造对象键 client.ObjectKey{Namespace: plan.Namespace, Name: PoolBudgetConfigMapName(plan.Spec.PoolName)}。
//  3. 进入最多 maxBudgetCASRetries 次的 CAS 循环：
//     a) 使用 reader.Get(ctx, key, &cm) 直读最新 ConfigMap（Get 失败直接返回 err，保留 NotFound 供调用方识别）；
//     b) 防御性检查 cm.ResourceVersion == "" → 返回包装 ErrInvalidPoolBudgetConfig（严禁触发空 RV 无条件覆写）；
//     c) 调 parsePoolBudgetConfigMap(&cm) 校验 maxConcurrent 与 holders（非法直接返回）；
//     d) 同 UID 幂等认领：若 string(plan.UID) 已在 state.Holders 中，直接返回
//     PoolReserveResult{Acquired: true, AlreadyHeld: true, ActiveCount: len(state.Holders), MaxConcurrent: state.MaxConcurrent}, nil
//     （不消耗第二个槽位，也不发多余 Update）；
//     e) 名额已满判断：若 len(state.Holders) >= state.MaxConcurrent，直接返回
//     PoolReserveResult{Acquired: false, ActiveCount: len(state.Holders), MaxConcurrent: state.MaxConcurrent}, nil；
//     f) 写入新持有者：state.Holders[string(plan.UID)] = PoolBudgetHolder{PlanName: plan.Name, NodeName: plan.Spec.NodeName, AcquiredAt: now.UTC().Format(time.RFC3339)}，
//     调 writePoolBudgetHolders(&cm, state.Holders)，再调 writer.Update(ctx, &cm)；
//     g) 若 writer.Update 成功 → 返回 PoolReserveResult{Acquired: true, ActiveCount: len(state.Holders), MaxConcurrent: state.MaxConcurrent}, nil；
//     h) 若 apierrors.IsConflict(err) → 记录 lastErr 并继续下一轮重读重试；其他错误立刻返回。
//  4. 若用尽 maxBudgetCASRetries 次仍冲突，返回 PoolReserveResult{}, lastErr（保留原始 409 Conflict 供 Reconcile Requeue）。
func ReservePoolSlot(
	ctx context.Context,
	reader client.Reader,
	writer client.Client,
	plan *MaintenancePlan,
	now time.Time,
) (PoolReserveResult, error) {
	if plan == nil || plan.Spec.PoolName == "" || plan.UID == "" {
		return PoolReserveResult{}, fmt.Errorf("%w: invalid plan or missing poolName/UID", ErrInvalidPoolBudgetConfig)
	}
	objKey := client.ObjectKey{Namespace: plan.Namespace, Name: PoolBudgetConfigMapName(plan.Spec.PoolName)}
	var lastErr error
	for range maxBudgetCASRetries {
		var cm corev1.ConfigMap
		if err := reader.Get(ctx, objKey, &cm); err != nil {
			return PoolReserveResult{}, fmt.Errorf("get pool budget configmap: %w", err)
		}
		if cm.ResourceVersion == "" {
			return PoolReserveResult{}, fmt.Errorf("%w: configmap has empty resourceVersion", ErrInvalidPoolBudgetConfig)
		}

		state, err := parsePoolBudgetConfigMap(&cm)
		if err != nil {
			return PoolReserveResult{}, fmt.Errorf("parse pool budget configmap: %w", err)
		}
		if state.MaxConcurrent <= 0 {
			return PoolReserveResult{}, fmt.Errorf("%w: maxConcurrent must be positive", ErrInvalidPoolBudgetConfig)
		}
		if state.Holders == nil {
			return PoolReserveResult{}, fmt.Errorf("%w: holders map is nil", ErrInvalidPoolBudgetConfig)
		}
		if _, alreadyHeld := state.Holders[string(plan.UID)]; alreadyHeld {
			return PoolReserveResult{
				Acquired:      true,
				AlreadyHeld:   true,
				ActiveCount:   len(state.Holders),
				MaxConcurrent: state.MaxConcurrent,
			}, nil
		}
		if len(state.Holders) >= state.MaxConcurrent {
			return PoolReserveResult{
				Acquired:      false,
				ActiveCount:   len(state.Holders),
				MaxConcurrent: state.MaxConcurrent,
			}, nil
		}

		state.Holders[string(plan.UID)] = PoolBudgetHolder{
			PlanName:   plan.Name,
			NodeName:   plan.Spec.NodeName,
			AcquiredAt: now.UTC().Format(time.RFC3339),
		}
		if err := writePoolBudgetHolders(&cm, state.Holders); err != nil {
			return PoolReserveResult{}, fmt.Errorf("write pool budget holders: %w", err)
		}
		if err := writer.Update(ctx, &cm); err != nil {
			if apierrors.IsConflict(err) {
				lastErr = err
				continue // retry
			}
			return PoolReserveResult{}, fmt.Errorf("update pool budget configmap: %w", err)
		}
		return PoolReserveResult{
			Acquired:      true,
			ActiveCount:   len(state.Holders),
			MaxConcurrent: state.MaxConcurrent,
		}, nil
	}
	if lastErr != nil {
		return PoolReserveResult{}, fmt.Errorf("exceeded max retries for CAS update on pool budget configmap: %w", lastErr)
	}
	return PoolReserveResult{}, fmt.Errorf("exceeded max retries for CAS update on pool budget configmap")
}

// ReleasePoolSlot：在安全归还调度后、写入 Completed 终态前，从池预算 ConfigMap 中幂等释放本申请的并发名额。
//
// TODO(step-1)：实现有界 resourceVersion CAS 释放循环（最多尝试 maxBudgetCASRetries 次）：
//  1. 若 poolName == "" 或 planUID == ""，无需操作直接返回 nil。
//  2. 构造对象键 client.ObjectKey{Namespace: namespace, Name: PoolBudgetConfigMapName(poolName)}。
//  3. 进入最多 maxBudgetCASRetries 次的 CAS 循环：
//     a) 使用 reader.Get(ctx, key, &cm) 直读最新 ConfigMap（失败直接返回 err）；
//     b) 检查 cm.ResourceVersion == "" → 返回包装 ErrInvalidPoolBudgetConfig；
//     c) 调 parsePoolBudgetConfigMap(&cm) 解析当前 holders（非法直接返回）；
//     d) 幂等缺席短路：若 planUID 不在 state.Holders 中，直接返回 nil（无需 Update）；
//     e) delete(state.Holders, planUID)，调 writePoolBudgetHolders(&cm, state.Holders)，再调 writer.Update(ctx, &cm)；
//     f) 若 writer.Update 成功 → 返回 nil；
//     g) 若 apierrors.IsConflict(err) → 记录 lastErr 并继续重读重试；其他错误立刻返回。
//  4. 若用尽 maxBudgetCASRetries 次仍冲突，返回 lastErr（保留原始 409 Conflict 供 Reconcile Requeue）。
func ReleasePoolSlot(
	ctx context.Context,
	reader client.Reader,
	writer client.Client,
	namespace, poolName, planUID string,
) error {
	if poolName == "" || planUID == "" {
		return nil
	}
	objKey := client.ObjectKey{Namespace: namespace, Name: PoolBudgetConfigMapName(poolName)}
	var lastErr error
	for range maxBudgetCASRetries {
		var cm corev1.ConfigMap
		if err := reader.Get(ctx, objKey, &cm); err != nil {
			return fmt.Errorf("get pool budget configmap: %w", err)
		}
		if cm.ResourceVersion == "" {
			return fmt.Errorf("%w: configmap has empty resourceVersion", ErrInvalidPoolBudgetConfig)
		}

		state, err := parsePoolBudgetConfigMap(&cm)
		if err != nil {
			return fmt.Errorf("parse pool budget configmap: %w", err)
		}
		if state.Holders == nil {
			return fmt.Errorf("%w: holders map is nil", ErrInvalidPoolBudgetConfig)
		}
		if _, exists := state.Holders[planUID]; !exists {
			return nil // already released
		}

		delete(state.Holders, planUID)
		if err := writePoolBudgetHolders(&cm, state.Holders); err != nil {
			return fmt.Errorf("write pool budget holders: %w", err)
		}
		if err := writer.Update(ctx, &cm); err != nil {
			if apierrors.IsConflict(err) {
				lastErr = err
				continue // retry
			}
			return fmt.Errorf("update pool budget configmap: %w", err)
		}
		return nil
	}
	if lastErr != nil {
		return fmt.Errorf("exceeded max retries for CAS update on pool budget configmap: %w", lastErr)
	}
	return fmt.Errorf("exceeded max retries for CAS update on pool budget configmap")
}

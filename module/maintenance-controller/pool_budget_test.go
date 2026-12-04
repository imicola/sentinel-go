package main

// pool_budget_test.go：W49 切片 ③ 节点池并发预算测试套件。
// 常规闭环与边界单测（含崩溃自愈防槽位泄漏、fail-closed 与前置失败不占槽）已由脚手架提供；
// 文件末尾红队反例区覆盖双申请同 RV 抢最后 1 个名额 & 多槽位防丢失更新。

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func poolBudgetCM(namespace, poolName, maxConcurrent, holdersJSON string) *corev1.ConfigMap {
	data := map[string]string{}
	if maxConcurrent != "" {
		data[poolBudgetMaxKey] = maxConcurrent
	}
	if holdersJSON != "" {
		data[poolBudgetHoldersKey] = holdersJSON
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       namespace,
			Name:            PoolBudgetConfigMapName(poolName),
			ResourceVersion: "1",
		},
		Data: data,
	}
}

func testPlanInPool(name, uid, nodeName, poolName string) *MaintenancePlan {
	p := testPlan(uid)
	p.Name = name
	p.Spec.NodeName = nodeName
	p.Spec.PoolName = poolName
	return p
}

func mustReadPoolHolders(t *testing.T, c client.Client, namespace, poolName string) map[string]PoolBudgetHolder {
	t.Helper()
	var cm corev1.ConfigMap
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: PoolBudgetConfigMapName(poolName)}, &cm); err != nil {
		t.Fatalf("读取池预算 ConfigMap 失败: %v", err)
	}
	st, err := parsePoolBudgetConfigMap(&cm)
	if err != nil {
		t.Fatalf("解析池预算 ConfigMap 失败: %v", err)
	}
	return st.Holders
}

// TestPoolBudget_ReserveAndIdempotentClaim：预留成功后，同一 plan.UID 再次调用命中幂等认领，
// 既不额外占用槽位，也不触发多余 Update。
func TestPoolBudget_ReserveAndIdempotentClaim(t *testing.T) {
	var cmUpdates atomic.Int32
	plan := testPlanInPool("plan-a", "uid-a", "worker-a", "pool-a")
	cm := poolBudgetCM("maintenance-lab", "pool-a", "1", "")
	c := newTestClientWithInterceptors(interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*corev1.ConfigMap); ok {
				cmUpdates.Add(1)
			}
			return cl.Update(ctx, obj, opts...)
		},
	}, cm)

	now := time.Date(2026, 12, 3, 4, 0, 0, 0, time.UTC)
	res1, err := ReservePoolSlot(context.Background(), c, c, plan, now)
	if err != nil {
		t.Fatalf("首次预留应成功，实际 err=%v", err)
	}
	if !res1.Acquired || res1.AlreadyHeld || res1.ActiveCount != 1 || res1.MaxConcurrent != 1 {
		t.Fatalf("首次预留结果不符合预期: %+v", res1)
	}
	if got := cmUpdates.Load(); got != 1 {
		t.Fatalf("首次预留应发生 1 次 ConfigMap Update，实际 %d", got)
	}

	res2, err := ReservePoolSlot(context.Background(), c, c, plan, now.Add(time.Second))
	if err != nil {
		t.Fatalf("重复认领应成功，实际 err=%v", err)
	}
	if !res2.Acquired || !res2.AlreadyHeld || res2.ActiveCount != 1 {
		t.Fatalf("同 UID 再次调用应命中幂等认领: %+v", res2)
	}
	if got := cmUpdates.Load(); got != 1 {
		t.Fatalf("幂等认领不应触发多余 ConfigMap Update，实际总次数=%d", got)
	}
}

// TestPoolBudget_ExhaustedBlocksSecondPlan：maxConcurrent=1 时，planA 成功 cordon 并占槽后，
// 同池的 planB 必须被阻塞为 Blocked/pool-budget-exhausted（带 RequeueAfter），且不得 cordon worker-b。
func TestPoolBudget_ExhaustedBlocksSecondPlan(t *testing.T) {
	planA := testPlanInPool("plan-a", "uid-a", "worker-a", "pool-a")
	planB := testPlanInPool("plan-b", "uid-b", "worker-b", "pool-a")
	nodeA := readyNode("worker-a", "node-uid-a")
	nodeB := readyNode("worker-b", "node-uid-b")
	dep := readyDeployment("maintenance-lab", "sentinel")
	cm := poolBudgetCM("maintenance-lab", "pool-a", "1", "")

	c := newTestClient(cm, nodeA, nodeB, dep, planA, planB)
	r := &MaintenancePlanReconciler{Client: c}

	if _, err := r.Reconcile(context.Background(), requestFor("plan-a")); err != nil {
		t.Fatalf("plan-a Reconcile 失败: %v", err)
	}
	resB, err := r.Reconcile(context.Background(), requestFor("plan-b"))
	if err != nil {
		t.Fatalf("plan-b Reconcile 不应返回错误: %v", err)
	}

	var gotNodeA, gotNodeB corev1.Node
	_ = c.Get(context.Background(), client.ObjectKey{Name: "worker-a"}, &gotNodeA)
	_ = c.Get(context.Background(), client.ObjectKey{Name: "worker-b"}, &gotNodeB)
	if !gotNodeA.Spec.Unschedulable {
		t.Fatalf("plan-a 应成功 cordon worker-a")
	}
	if gotNodeB.Spec.Unschedulable {
		t.Fatalf("池预算已满，plan-b 绝不能 cordon worker-b")
	}

	var gotPlanB MaintenancePlan
	_ = c.Get(context.Background(), client.ObjectKey{Namespace: "maintenance-lab", Name: "plan-b"}, &gotPlanB)
	if gotPlanB.Status.Phase != PhaseBlocked || gotPlanB.Status.Reason != "pool-budget-exhausted" {
		t.Fatalf("plan-b 应为 Blocked/pool-budget-exhausted，实际 %s/%s", gotPlanB.Status.Phase, gotPlanB.Status.Reason)
	}
	if resB.RequeueAfter <= 0 {
		t.Fatalf("plan-b 因池预算满阻塞时应设置 RequeueAfter 等待名额释放，实际 %+v", resB)
	}

	holders := mustReadPoolHolders(t, c, "maintenance-lab", "pool-a")
	if len(holders) != 1 || holders["uid-a"].NodeName != "worker-a" {
		t.Fatalf("holders 应仅包含 uid-a，实际 %+v", holders)
	}
}

// TestPoolBudget_ReleaseAllowsWaitingPlan：planA 完成维护确认并自动 uncordon 后，
// 先释放池预算再收敛至 Completed，随后排队的 planB 立刻拿到名额并成功 cordon worker-b。
func TestPoolBudget_ReleaseAllowsWaitingPlan(t *testing.T) {
	planA := testPlanInPool("plan-a", "uid-a", "worker-a", "pool-a")
	planB := testPlanInPool("plan-b", "uid-b", "worker-b", "pool-a")
	nodeA := readyNode("worker-a", "node-uid-a")
	nodeB := readyNode("worker-b", "node-uid-b")
	dep := readyDeployment("maintenance-lab", "sentinel")
	cm := poolBudgetCM("maintenance-lab", "pool-a", "1", "")

	c := newTestClient(cm, nodeA, nodeB, dep, planA, planB)
	r := &MaintenancePlanReconciler{Client: c}

	// 1) planA 拿到槽位并 cordon，planB 被池预算拦住
	if _, err := r.Reconcile(context.Background(), requestFor("plan-a")); err != nil {
		t.Fatalf("plan-a cordon 轮失败: %v", err)
	}
	if _, err := r.Reconcile(context.Background(), requestFor("plan-b")); err != nil {
		t.Fatalf("plan-b 阻塞轮失败: %v", err)
	}

	// 2) 管理员确认 planA 维护完成，触发受控归还 + 释槽 + Completed
	var curA MaintenancePlan
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "maintenance-lab", Name: "plan-a"}, &curA); err != nil {
		t.Fatalf("读取 plan-a 失败: %v", err)
	}
	curA.Spec.MaintenanceCompleted = true
	curA.Generation++
	if err := c.Update(context.Background(), &curA); err != nil {
		t.Fatalf("更新 plan-a maintenanceCompleted 失败: %v", err)
	}
	if _, err := r.Reconcile(context.Background(), requestFor("plan-a")); err != nil {
		t.Fatalf("plan-a 归还轮失败: %v", err)
	}

	var doneA MaintenancePlan
	_ = c.Get(context.Background(), client.ObjectKey{Namespace: "maintenance-lab", Name: "plan-a"}, &doneA)
	if doneA.Status.Phase != PhaseCompleted {
		t.Fatalf("plan-a 应收敛为 Completed，实际 %s/%s", doneA.Status.Phase, doneA.Status.Reason)
	}
	if holders := mustReadPoolHolders(t, c, "maintenance-lab", "pool-a"); len(holders) != 0 {
		t.Fatalf("plan-a Completed 后池预算 holders 必须为空，实际 %+v", holders)
	}

	// 3) planB 重新 Reconcile 应立即接管名额并 cordon worker-b
	if _, err := r.Reconcile(context.Background(), requestFor("plan-b")); err != nil {
		t.Fatalf("plan-b 接管轮失败: %v", err)
	}
	var gotNodeB corev1.Node
	_ = c.Get(context.Background(), client.ObjectKey{Name: "worker-b"}, &gotNodeB)
	if !gotNodeB.Spec.Unschedulable {
		t.Fatalf("名额释放后 plan-b 应成功 cordon worker-b")
	}
	holders := mustReadPoolHolders(t, c, "maintenance-lab", "pool-a")
	if len(holders) != 1 || holders["uid-b"].NodeName != "worker-b" {
		t.Fatalf("plan-b 接管后 holders 应为 uid-b，实际 %+v", holders)
	}
}

// TestPoolBudget_CrashAfterUncordonBeforeRelease_SelfHeals：
// 模拟 ApplyUncordon 已成功（Node 已恢复可调度且清标），但进程在 ReleasePoolSlot 之前崩溃，
// 此时 UncordonIntent 已持久化而 Phase 仍为 Returning、holders 仍留有 uid-a。
// 重启后下一轮命中 DecideReturn 门 2（uncordon-already-applied）时，必须先释放池槽再写 Completed，绝不泄漏槽位。
func TestPoolBudget_CrashAfterUncordonBeforeRelease_SelfHeals(t *testing.T) {
	planA := testPlanInPool("plan-a", "uid-a", "worker-a", "pool-a")
	planA.Spec.MaintenanceCompleted = true
	planA.Generation = 2
	planA.Status = MaintenancePlanStatus{
		Phase:              PhaseReturning,
		Reason:             "uncordon-intent-recorded",
		ObservedGeneration: 2,
		CordonIntent:       &CordonIntent{NodeUID: "node-uid-a"},
		UncordonIntent:     &UncordonIntent{NodeUID: "node-uid-a"},
	}
	// Node 已被上一任进程 ApplyUncordon 恢复为可调度且清标
	nodeA := readyNode("worker-a", "node-uid-a")
	dep := readyDeployment("maintenance-lab", "sentinel")
	// 但池预算 ConfigMap 里 uid-a 尚未释放！
	cm := poolBudgetCM("maintenance-lab", "pool-a", "1", `{"uid-a":{"planName":"plan-a","nodeName":"worker-a","acquiredAt":"2026-12-03T04:00:00Z"}}`)

	c := newTestClient(cm, nodeA, dep, planA)
	r := &MaintenancePlanReconciler{Client: c}

	if _, err := r.Reconcile(context.Background(), requestFor("plan-a")); err != nil {
		t.Fatalf("崩溃续接轮失败: %v", err)
	}

	var gotPlan MaintenancePlan
	_ = c.Get(context.Background(), client.ObjectKey{Namespace: "maintenance-lab", Name: "plan-a"}, &gotPlan)
	if gotPlan.Status.Phase != PhaseCompleted || gotPlan.Status.Reason != "uncordon-already-applied" {
		t.Fatalf("应收敛为 Completed/uncordon-already-applied，实际 %s/%s", gotPlan.Status.Phase, gotPlan.Status.Reason)
	}
	if holders := mustReadPoolHolders(t, c, "maintenance-lab", "pool-a"); len(holders) != 0 {
		t.Fatalf("崩溃自愈收敛至 Completed 时必须顺带释放槽位，实际残留 %+v", holders)
	}
}

// TestPoolBudget_MissingAndInvalidConfigFailClosed：
// 池预算 ConfigMap 缺失（NotFound）或配置非法（maxConcurrent=0 / 损坏 JSON）时必须 fail-closed，绝不 cordon。
func TestPoolBudget_MissingAndInvalidConfigFailClosed(t *testing.T) {
	t.Run("missing-configmap", func(t *testing.T) {
		plan := testPlanInPool("plan-a", "uid-a", "worker-a", "pool-missing")
		node := readyNode("worker-a", "node-uid-a")
		dep := readyDeployment("maintenance-lab", "sentinel")
		c := newTestClient(node, dep, plan)
		r := &MaintenancePlanReconciler{Client: c}

		res, err := r.Reconcile(context.Background(), requestFor("plan-a"))
		if err != nil {
			t.Fatalf("ConfigMap 缺失应收敛为 Blocked 而非上抛错误，实际 err=%v", err)
		}
		var gotPlan MaintenancePlan
		_ = c.Get(context.Background(), client.ObjectKey{Namespace: "maintenance-lab", Name: "plan-a"}, &gotPlan)
		if gotPlan.Status.Phase != PhaseBlocked || gotPlan.Status.Reason != "pool-budget-not-found" {
			t.Fatalf("期望 Blocked/pool-budget-not-found，实际 %s/%s", gotPlan.Status.Phase, gotPlan.Status.Reason)
		}
		if res.RequeueAfter <= 0 {
			t.Fatalf("pool-budget-not-found 应带 RequeueAfter 以便管理员建好 ConfigMap 后自愈，实际 %+v", res)
		}
		var gotNode corev1.Node
		_ = c.Get(context.Background(), client.ObjectKey{Name: "worker-a"}, &gotNode)
		if gotNode.Spec.Unschedulable {
			t.Fatalf("缺少池预算对象时绝不能 cordon 节点")
		}
	})

	t.Run("invalid-max-concurrent", func(t *testing.T) {
		plan := testPlanInPool("plan-a", "uid-a", "worker-a", "pool-bad")
		node := readyNode("worker-a", "node-uid-a")
		dep := readyDeployment("maintenance-lab", "sentinel")
		cm := poolBudgetCM("maintenance-lab", "pool-bad", "0", "{}")
		c := newTestClient(cm, node, dep, plan)
		r := &MaintenancePlanReconciler{Client: c}

		res, err := r.Reconcile(context.Background(), requestFor("plan-a"))
		if err != nil {
			t.Fatalf("非法配置应 fail-closed 写 Blocked 而非上抛错误，实际 err=%v", err)
		}
		var gotPlan MaintenancePlan
		_ = c.Get(context.Background(), client.ObjectKey{Namespace: "maintenance-lab", Name: "plan-a"}, &gotPlan)
		if gotPlan.Status.Phase != PhaseBlocked || gotPlan.Status.Reason != "pool-budget-invalid" {
			t.Fatalf("期望 Blocked/pool-budget-invalid，实际 %s/%s", gotPlan.Status.Phase, gotPlan.Status.Reason)
		}
		if res.Requeue || res.RequeueAfter > 0 {
			t.Fatalf("配置非法应交人工处理，不自动重排队，实际 %+v", res)
		}
		var gotNode corev1.Node
		_ = c.Get(context.Background(), client.ObjectKey{Name: "worker-a"}, &gotNode)
		if gotNode.Spec.Unschedulable {
			t.Fatalf("池预算配置非法时绝不能 cordon 节点")
		}
	})
}

// TestPoolBudget_PreflightFailedDoesNotHoardSlot：
// planA 目标节点 NotReady（Decide 返回 ActionHold）不得提前占槽，同池健康节点 planB 仍能正常获取名额并 cordon。
func TestPoolBudget_PreflightFailedDoesNotHoardSlot(t *testing.T) {
	planA := testPlanInPool("plan-a", "uid-a", "worker-a", "pool-a")
	planB := testPlanInPool("plan-b", "uid-b", "worker-b", "pool-a")
	nodeA := readyNode("worker-a", "node-uid-a")
	nodeA.Status.Conditions[0].Status = corev1.ConditionFalse // NotReady!
	nodeB := readyNode("worker-b", "node-uid-b")
	dep := readyDeployment("maintenance-lab", "sentinel")
	cm := poolBudgetCM("maintenance-lab", "pool-a", "1", "")

	c := newTestClient(cm, nodeA, nodeB, dep, planA, planB)
	r := &MaintenancePlanReconciler{Client: c}

	if _, err := r.Reconcile(context.Background(), requestFor("plan-a")); err != nil {
		t.Fatalf("plan-a Reconcile 失败: %v", err)
	}
	if holders := mustReadPoolHolders(t, c, "maintenance-lab", "pool-a"); len(holders) != 0 {
		t.Fatalf("前置未通过的 plan-a 绝不能霸占池名额，实际 holders=%+v", holders)
	}

	if _, err := r.Reconcile(context.Background(), requestFor("plan-b")); err != nil {
		t.Fatalf("plan-b Reconcile 失败: %v", err)
	}
	var gotNodeB corev1.Node
	_ = c.Get(context.Background(), client.ObjectKey{Name: "worker-b"}, &gotNodeB)
	if !gotNodeB.Spec.Unschedulable {
		t.Fatalf("健康节点的 plan-b 应正常拿到槽位并 cordon worker-b")
	}
}

// ------------------
// 红队反例区
// -------------------

// poolBudgetReadBarrier：让两个并发 Reconcile 各自首次读到池预算 ConfigMap 后汇合，
// 确保二者都持有同一份旧 resourceVersion 再各自发起 Update，由 fake client 的
// versionedTracker 真实返回 409 Conflict（绝不伪造冲突）。
type poolBudgetReadBarrier struct {
	release   chan struct{}
	closeOnce sync.Once
	arrived   atomic.Int32
}

func newPoolBudgetReadBarrier() *poolBudgetReadBarrier {
	return &poolBudgetReadBarrier{release: make(chan struct{})}
}

func (b *poolBudgetReadBarrier) rendezvous(t *testing.T) {
	t.Helper()
	if b.arrived.Add(1) == 2 {
		b.closeOnce.Do(func() { close(b.release) })
	}
	select {
	case <-b.release:
	case <-time.After(10 * time.Second):
		t.Errorf("等待另一协程到达池预算 ConfigMap 读取屏障超时")
	}
}

// poolBudgetRaceHooks：读取屏障只作用于目标池的预算 ConfigMap 且放行真实读取；
// Update 拦截器放行真实写入，仅统计真实 409，不注入任何伪造错误。
func poolBudgetRaceHooks(t *testing.T, poolName string, barrier *poolBudgetReadBarrier, conflicts *atomic.Int32) interceptor.Funcs {
	cmKey := client.ObjectKey{Namespace: "maintenance-lab", Name: PoolBudgetConfigMapName(poolName)}
	return interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := cl.Get(ctx, k, obj, opts...); err != nil {
				return err
			}
			if k == cmKey {
				if _, ok := obj.(*corev1.ConfigMap); ok {
					barrier.rendezvous(t)
				}
			}
			return nil
		},
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			err := cl.Update(ctx, obj, opts...)
			if _, ok := obj.(*corev1.ConfigMap); ok && obj.GetName() == cmKey.Name && apierrors.IsConflict(err) {
				conflicts.Add(1)
			}
			return err
		},
	}
}

// TestPoolBudget_RedTeam_DualPlanSameRV_LastSlotConflict：
// 红队反例 ①——双申请基于同一旧 resourceVersion 同时抢占 maxConcurrent=1 的最后 1 个名额。
// 两个协程先各自读到 RV="1" 的预算 ConfigMap 再同时 Update：一方成功，另一方吃真实 409
// 并在 CAS 重试中重读到"已满"，收敛为 Blocked/pool-budget-exhausted，绝不超发。
func TestPoolBudget_RedTeam_DualPlanSameRV_LastSlotConflict(t *testing.T) {
	ctx := context.Background()
	planA := testPlanInPool("plan-a", "uid-a", "worker-a", "pool-a")
	planB := testPlanInPool("plan-b", "uid-b", "worker-b", "pool-a")
	nodeA := readyNode("worker-a", "node-uid-a")
	nodeB := readyNode("worker-b", "node-uid-b")
	dep := readyDeployment("maintenance-lab", "sentinel")
	cm := poolBudgetCM("maintenance-lab", "pool-a", "1", "{}")

	barrier := newPoolBudgetReadBarrier()
	var conflicts atomic.Int32
	c := newTestClientWithInterceptors(
		poolBudgetRaceHooks(t, "pool-a", barrier, &conflicts),
		cm, nodeA, nodeB, dep, planA, planB,
	)
	r := &MaintenancePlanReconciler{Client: c}

	var wg sync.WaitGroup
	errs := make([]error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, errs[0] = r.Reconcile(ctx, requestFor("plan-a"))
	}()
	go func() {
		defer wg.Done()
		_, errs[1] = r.Reconcile(ctx, requestFor("plan-b"))
	}()
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("并发 Reconcile[%d] 不应返回错误：冲突应在 ReservePoolSlot 内 CAS 重试，名额已满则收敛为 Blocked，实际 err=%v", i, err)
		}
	}
	if got := conflicts.Load(); got < 1 {
		t.Fatalf("期望至少发生 1 次真实 409 Conflict（证明两者确实同 RV 竞争），实际 %d 次", got)
	}

	var gotNodeA, gotNodeB corev1.Node
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-a"}, &gotNodeA); err != nil {
		t.Fatalf("读取 worker-a 失败: %v", err)
	}
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-b"}, &gotNodeB); err != nil {
		t.Fatalf("读取 worker-b 失败: %v", err)
	}
	cordonedNode := ""
	switch {
	case gotNodeA.Spec.Unschedulable:
		cordonedNode = "worker-a"
	case gotNodeB.Spec.Unschedulable:
		cordonedNode = "worker-b"
	}
	if gotNodeA.Spec.Unschedulable == gotNodeB.Spec.Unschedulable {
		t.Fatalf("maxConcurrent=1 下恰好 1 台节点应被 cordon，实际 worker-a=%v worker-b=%v",
			gotNodeA.Spec.Unschedulable, gotNodeB.Spec.Unschedulable)
	}

	var gotPlanA, gotPlanB MaintenancePlan
	if err := c.Get(ctx, client.ObjectKey{Namespace: "maintenance-lab", Name: "plan-a"}, &gotPlanA); err != nil {
		t.Fatalf("读取 plan-a 失败: %v", err)
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "maintenance-lab", Name: "plan-b"}, &gotPlanB); err != nil {
		t.Fatalf("读取 plan-b 失败: %v", err)
	}
	cordonedPlans, exhaustedPlans := 0, 0
	for _, p := range []MaintenancePlan{gotPlanA, gotPlanB} {
		if p.Status.Phase == PhaseCordoned {
			cordonedPlans++
		}
		if p.Status.Phase == PhaseBlocked && p.Status.Reason == "pool-budget-exhausted" {
			exhaustedPlans++
		}
	}
	if cordonedPlans != 1 || exhaustedPlans != 1 {
		t.Fatalf("期望恰好 1 份 Cordoned、1 份 Blocked/pool-budget-exhausted，实际 plan-a=%s/%s plan-b=%s/%s",
			gotPlanA.Status.Phase, gotPlanA.Status.Reason, gotPlanB.Status.Phase, gotPlanB.Status.Reason)
	}

	holders := mustReadPoolHolders(t, c, "maintenance-lab", "pool-a")
	if len(holders) != 1 {
		t.Fatalf("maxConcurrent=1 下 holders 长度必须恰好为 1，实际 %+v", holders)
	}
	var holderUID string
	var holder PoolBudgetHolder
	for uid, h := range holders {
		holderUID, holder = uid, h
	}
	if holder.NodeName != cordonedNode {
		t.Fatalf("唯一 holder 的 NodeName 应与实际被 cordon 的节点一致：holder=%s cordoned=%s", holder.NodeName, cordonedNode)
	}
	wantUID := map[string]string{"worker-a": "uid-a", "worker-b": "uid-b"}[cordonedNode]
	if holderUID != wantUID {
		t.Fatalf("holder key 应为被 cordon 申请的 UID %q，实际 %q", wantUID, holderUID)
	}
}

// TestPoolBudget_RedTeam_DualPlanSameRV_TwoSlotsNoLostUpdate：
// 红队反例 ②——双申请基于同一旧 resourceVersion 同时竞争 maxConcurrent=2 的两个名额。
// 一方 Update 必吃真实 409，CAS 重试中重读 RV="2" 后补写自己的 holder；
// 若重试整块覆盖而非基于重读状态合并，就会丢失先写者的 holder——本测试即锁死该回归。
func TestPoolBudget_RedTeam_DualPlanSameRV_TwoSlotsNoLostUpdate(t *testing.T) {
	ctx := context.Background()
	planA := testPlanInPool("plan-a", "uid-a", "worker-a", "pool-a")
	planB := testPlanInPool("plan-b", "uid-b", "worker-b", "pool-a")
	nodeA := readyNode("worker-a", "node-uid-a")
	nodeB := readyNode("worker-b", "node-uid-b")
	dep := readyDeployment("maintenance-lab", "sentinel")
	cm := poolBudgetCM("maintenance-lab", "pool-a", "2", "{}")

	barrier := newPoolBudgetReadBarrier()
	var conflicts atomic.Int32
	c := newTestClientWithInterceptors(
		poolBudgetRaceHooks(t, "pool-a", barrier, &conflicts),
		cm, nodeA, nodeB, dep, planA, planB,
	)
	r := &MaintenancePlanReconciler{Client: c}

	var wg sync.WaitGroup
	errs := make([]error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, errs[0] = r.Reconcile(ctx, requestFor("plan-a"))
	}()
	go func() {
		defer wg.Done()
		_, errs[1] = r.Reconcile(ctx, requestFor("plan-b"))
	}()
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("并发 Reconcile[%d] 不应返回错误：409 应被 CAS 重试吸收，实际 err=%v", i, err)
		}
	}
	if got := conflicts.Load(); got < 1 {
		t.Fatalf("期望至少发生 1 次真实 409 Conflict 并靠 CAS 重试自愈，实际 %d 次", got)
	}

	var gotNodeA, gotNodeB corev1.Node
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-a"}, &gotNodeA); err != nil {
		t.Fatalf("读取 worker-a 失败: %v", err)
	}
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-b"}, &gotNodeB); err != nil {
		t.Fatalf("读取 worker-b 失败: %v", err)
	}
	if !gotNodeA.Spec.Unschedulable || !gotNodeB.Spec.Unschedulable {
		t.Fatalf("maxConcurrent=2 下两台节点都应 cordon，实际 worker-a=%v worker-b=%v",
			gotNodeA.Spec.Unschedulable, gotNodeB.Spec.Unschedulable)
	}

	var gotPlanA, gotPlanB MaintenancePlan
	if err := c.Get(ctx, client.ObjectKey{Namespace: "maintenance-lab", Name: "plan-a"}, &gotPlanA); err != nil {
		t.Fatalf("读取 plan-a 失败: %v", err)
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "maintenance-lab", Name: "plan-b"}, &gotPlanB); err != nil {
		t.Fatalf("读取 plan-b 失败: %v", err)
	}
	if gotPlanA.Status.Phase != PhaseCordoned || gotPlanB.Status.Phase != PhaseCordoned {
		t.Fatalf("两名额都应成功收敛为 Cordoned，实际 plan-a=%s/%s plan-b=%s/%s",
			gotPlanA.Status.Phase, gotPlanA.Status.Reason, gotPlanB.Status.Phase, gotPlanB.Status.Reason)
	}

	holders := mustReadPoolHolders(t, c, "maintenance-lab", "pool-a")
	wantHolders := map[string]string{"uid-a": "worker-a", "uid-b": "worker-b"}
	if len(holders) != len(wantHolders) {
		t.Fatalf("两次预留都不得丢失：期望 holders 含 uid-a 与 uid-b，实际 %+v", holders)
	}
	for uid, wantNode := range wantHolders {
		h, ok := holders[uid]
		if !ok {
			t.Fatalf("发生 Lost Update：holders 缺少 %s，实际 %+v", uid, holders)
		}
		if h.NodeName != wantNode {
			t.Fatalf("holder %s 的 NodeName 应为 %s，实际 %s", uid, wantNode, h.NodeName)
		}
	}
}

package main

// uncordon_test.go：W49 切片 ① 受控自动归还调度替身测试。
// 覆盖：WorkloadEvacuated 与 cordon-only 归还（方案 A）、Completed 终态幂等、
// Node NotReady 等待重试、UID/marker 不符拦截、提交前现读变化拦停、409 冲突重试、
// 提前置 maintenanceCompleted=true 防绕过，以及两条由本人补全的崩溃/篡改红队反例。

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// evacuatedPlan：已完成受控疏散（WorkloadEvacuated）的申请，可选开启 maintenanceCompleted
// （模拟管理员 patch spec.maintenanceCompleted=true 后 Generation 从 1 增至 2）。
func evacuatedPlan(uid string, completed bool) *MaintenancePlan {
	plan := cordonedDrainPlan(uid, 10*time.Minute)
	plan.Status.Phase = PhaseWorkloadEvacuated
	plan.Status.Reason = "workload-evacuated"
	if completed {
		plan.Spec.MaintenanceCompleted = true
		plan.Generation = 2
	}
	return plan
}

// cordonedOnlyPlan：未开启 allowEviction、停在 Cordoned 的申请（方案 A 支持直接归还）。
func cordonedOnlyPlan(uid string, completed bool) *MaintenancePlan {
	plan := testPlan(uid)
	plan.Spec.AllowEviction = false
	plan.Status.Phase = PhaseCordoned
	plan.Status.Reason = "cordon-already-applied"
	plan.Status.CordonIntent = &CordonIntent{NodeUID: nodeUID}
	plan.Status.ObservedGeneration = 1
	if completed {
		plan.Spec.MaintenanceCompleted = true
		plan.Generation = 2
	}
	return plan
}

// TestUncordon_AfterWorkloadEvacuated：疏散完成后管理员设 maintenanceCompleted=true
// （即使 Generation 已递增至 2，也不得被 DecideDrain 的 PlanGeneration 门误杀）：
// 先存 UncordonIntent，再单次原子解封并删掉 marker，最终收敛至 Completed。
func TestUncordon_AfterWorkloadEvacuated(t *testing.T) {
	dep := ownedDeployment(1, 1)
	rs := rsFor(dep)
	plan := evacuatedPlan("uid-plan-1", true)
	node := cordonedNode("uid-plan-1")
	replacement := ownedPod(rs, "sentinel-new", "uid-pod-new", "worker-b", true, false)

	var nodeUpdates int
	c := newTestClientWithInterceptors(interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*corev1.Node); ok {
				nodeUpdates++
			}
			return cl.Update(ctx, obj, opts...)
		},
	}, plan, node, dep, rs, replacement)

	r := &MaintenancePlanReconciler{Client: c, Evictor: NewFakeEvictor()}
	res, err := r.Reconcile(context.Background(), key())
	if err != nil {
		t.Fatal(err)
	}
	if res.Requeue || res.RequeueAfter != 0 {
		t.Fatalf("归还完成后不应继续重排队，got %+v", res)
	}
	if nodeUpdates != 1 {
		t.Fatalf("解封与删标记必须在同一次 Node Update 原子完成，got %d 次", nodeUpdates)
	}
	gotNode := getNode(t, c)
	if gotNode.Spec.Unschedulable {
		t.Fatal("Node 应已恢复可调度（Unschedulable=false）")
	}
	if got := gotNode.Annotations[MarkerAnnotation]; got != "" {
		t.Fatalf("所有权标记应已清除，got %q", got)
	}
	gotPlan := getPlan(t, c)
	if gotPlan.Status.Phase != PhaseCompleted || gotPlan.Status.Reason != "node-uncordoned" {
		t.Fatalf("status = %s/%s，期望 Completed/node-uncordoned", gotPlan.Status.Phase, gotPlan.Status.Reason)
	}
	if gotPlan.Status.UncordonIntent == nil || gotPlan.Status.UncordonIntent.NodeUID != nodeUID {
		t.Fatalf("uncordonIntent 缺失或 UID 不符: %+v", gotPlan.Status.UncordonIntent)
	}
	if gotPlan.Status.EvictionProgress == nil {
		t.Fatal("归还后应保留既有 evictionProgress 审计历史")
	}
	if gotPlan.Status.ObservedGeneration != 2 {
		t.Fatalf("observedGeneration = %d，期望 2", gotPlan.Status.ObservedGeneration)
	}
}

// TestUncordon_AfterCordonOnlyWhenAllowed（方案 A）：allowEviction=false 停在 Cordoned 时，
// 管理员确认 maintenanceCompleted=true 同样走受控归还闭环。
func TestUncordon_AfterCordonOnlyWhenAllowed(t *testing.T) {
	plan := cordonedOnlyPlan("uid-plan-1", true)
	c := newTestClient(plan, cordonedNode("uid-plan-1"), ownedDeployment(1, 1))

	r := &MaintenancePlanReconciler{Client: c, Evictor: NewFakeEvictor()}
	if _, err := r.Reconcile(context.Background(), key()); err != nil {
		t.Fatal(err)
	}
	gotNode := getNode(t, c)
	if gotNode.Spec.Unschedulable || gotNode.Annotations[MarkerAnnotation] != "" {
		t.Fatalf("节点未干净归还: unschedulable=%v marker=%q", gotNode.Spec.Unschedulable, gotNode.Annotations[MarkerAnnotation])
	}
	gotPlan := getPlan(t, c)
	if gotPlan.Status.Phase != PhaseCompleted || gotPlan.Status.Reason != "node-uncordoned" {
		t.Fatalf("status = %s/%s，期望 Completed/node-uncordoned", gotPlan.Status.Phase, gotPlan.Status.Reason)
	}
}

// TestUncordon_CompletedIsIdempotentNoop：进入 Completed 终态后再次协调，不得再写 Node，
// 即使后续 Node 被其他流程修改也保持历史终态不动。
func TestUncordon_CompletedIsIdempotentNoop(t *testing.T) {
	plan := evacuatedPlan("uid-plan-1", true)
	plan.Status.Phase = PhaseCompleted
	plan.Status.Reason = "node-uncordoned"
	plan.Status.UncordonIntent = &UncordonIntent{NodeUID: nodeUID}
	plan.Status.ObservedGeneration = 2

	otherCordoned := cordonedNode("uid-plan-other")
	var nodeUpdates int
	c := newTestClientWithInterceptors(interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*corev1.Node); ok {
				nodeUpdates++
			}
			return cl.Update(ctx, obj, opts...)
		},
	}, plan, otherCordoned, ownedDeployment(1, 1))

	r := &MaintenancePlanReconciler{Client: c, Evictor: NewFakeEvictor()}
	if _, err := r.Reconcile(context.Background(), key()); err != nil {
		t.Fatal(err)
	}
	if nodeUpdates != 0 {
		t.Fatalf("Completed 终态不得再写 Node，got %d 次", nodeUpdates)
	}
	gotPlan := getPlan(t, c)
	if gotPlan.Status.Phase != PhaseCompleted {
		t.Fatalf("Completed 终态不得回退，got %s/%s", gotPlan.Status.Phase, gotPlan.Status.Reason)
	}
}

// TestUncordon_NodeNotReadyWaitsAndRetries：节点维护重启尚未 Ready 时绝不解封，
// 保持 Blocked/node-not-ready 并有界重排队；恢复 Ready 后自动完成归还。
func TestUncordon_NodeNotReadyWaitsAndRetries(t *testing.T) {
	plan := evacuatedPlan("uid-plan-1", true)
	node := cordonedNode("uid-plan-1")
	node.Status.Conditions = []corev1.NodeCondition{
		{Type: corev1.NodeReady, Status: corev1.ConditionFalse},
	}
	c := newTestClient(plan, node, ownedDeployment(1, 1))

	r := &MaintenancePlanReconciler{Client: c, Evictor: NewFakeEvictor()}
	res, err := r.Reconcile(context.Background(), key())
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("Node NotReady 时应有界重排队，got %+v", res)
	}
	gotNode := getNode(t, c)
	if !gotNode.Spec.Unschedulable || gotNode.Annotations[MarkerAnnotation] != "uid-plan-1" {
		t.Fatal("Node NotReady 时绝不得解封或删标记")
	}
	gotPlan := getPlan(t, c)
	if gotPlan.Status.Phase != PhaseBlocked || gotPlan.Status.Reason != "node-not-ready" {
		t.Fatalf("status = %s/%s，期望 Blocked/node-not-ready", gotPlan.Status.Phase, gotPlan.Status.Reason)
	}
	if gotPlan.Status.UncordonIntent != nil {
		t.Fatalf("未通过前置核验前不得写入 UncordonIntent，got %+v", gotPlan.Status.UncordonIntent)
	}

	// 节点恢复 Ready 后再次协调：应自动完成归还。
	gotNode.Status.Conditions = []corev1.NodeCondition{
		{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
	}
	if err := c.Status().Update(context.Background(), gotNode); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), key()); err != nil {
		t.Fatal(err)
	}
	afterNode := getNode(t, c)
	if afterNode.Spec.Unschedulable || afterNode.Annotations[MarkerAnnotation] != "" {
		t.Fatal("Node 恢复 Ready 后应自动完成解封并清标")
	}
	afterPlan := getPlan(t, c)
	if afterPlan.Status.Phase != PhaseCompleted {
		t.Fatalf("恢复后 phase = %s，期望 Completed", afterPlan.Status.Phase)
	}
}

// TestUncordon_BlocksOnUIDChangeOrForeignMarker：同名节点重建（UID 变）或标记被他人接管时，
// 必须拒绝归还且不得写 Node。
func TestUncordon_BlocksOnUIDChangeOrForeignMarker(t *testing.T) {
	cases := []struct {
		name       string
		mutateNode func(n *corev1.Node)
		wantReason string
	}{
		{
			name: "节点重建换了 UID",
			mutateNode: func(n *corev1.Node) {
				n.UID = types.UID("uid-node-rebuilt")
			},
			wantReason: "target-uid-changed",
		},
		{
			name: "marker 属于他人申请",
			mutateNode: func(n *corev1.Node) {
				n.Annotations[MarkerAnnotation] = "uid-plan-other"
			},
			wantReason: "foreign-marker",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := evacuatedPlan("uid-plan-1", true)
			node := cordonedNode("uid-plan-1")
			tc.mutateNode(node)

			c := newTestClient(plan, node, ownedDeployment(1, 1))
			rvBefore := getNode(t, c).ResourceVersion
			r := &MaintenancePlanReconciler{Client: c, Evictor: NewFakeEvictor()}
			res, err := r.Reconcile(context.Background(), key())
			if err != nil {
				t.Fatal(err)
			}
			if res.Requeue || res.RequeueAfter != 0 {
				t.Fatalf("身份/归属异常应交人工停手，不自动重排队，got %+v", res)
			}
			gotNode := getNode(t, c)
			if gotNode.ResourceVersion != rvBefore || !gotNode.Spec.Unschedulable {
				t.Fatal("身份/归属不符时绝不得修改 Node")
			}
			gotPlan := getPlan(t, c)
			if gotPlan.Status.Phase != PhaseBlocked || gotPlan.Status.Reason != tc.wantReason {
				t.Fatalf("status = %s/%s，期望 Blocked/%s", gotPlan.Status.Phase, gotPlan.Status.Reason, tc.wantReason)
			}
		})
	}
}

// TestUncordon_RereadPreconditionsChangedAbortsWrite：ReadFacts 通过后、提交前现读发现
// Node 变为 NotReady 或 marker 被改写，本轮必须放弃写入并重排队。
func TestUncordon_RereadPreconditionsChangedAbortsWrite(t *testing.T) {
	plan := evacuatedPlan("uid-plan-1", true)
	node := cordonedNode("uid-plan-1")

	var nodeGets, nodeUpdates int
	c := newTestClientWithInterceptors(interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := cl.Get(ctx, k, obj, opts...)
			if err == nil {
				if n, ok := obj.(*corev1.Node); ok {
					nodeGets++
					if nodeGets == 2 {
						// 第二次 Get（提交前现读复核）模拟节点刚变成 NotReady。
						n.Status.Conditions = []corev1.NodeCondition{
							{Type: corev1.NodeReady, Status: corev1.ConditionFalse},
						}
					}
				}
			}
			return err
		},
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*corev1.Node); ok {
				nodeUpdates++
			}
			return cl.Update(ctx, obj, opts...)
		},
	}, plan, node, ownedDeployment(1, 1))

	r := &MaintenancePlanReconciler{Client: c, Evictor: NewFakeEvictor()}
	res, err := r.Reconcile(context.Background(), key())
	if err != nil {
		t.Fatal(err)
	}
	if !res.Requeue {
		t.Fatalf("现读前置变化时应 Requeue 重判，got %+v", res)
	}
	if nodeUpdates != 0 {
		t.Fatalf("现读前置变化时不得提交 Node.Update，got %d 次", nodeUpdates)
	}
}

// TestUncordon_ConflictRequeues：ApplyUncordon 遇到 409 乐观锁冲突时不报错，
// 返回 Requeue 重读重判并在下一轮成功归还。
func TestUncordon_ConflictRequeues(t *testing.T) {
	plan := evacuatedPlan("uid-plan-1", true)
	node := cordonedNode("uid-plan-1")

	var attempts int
	c := newTestClientWithInterceptors(interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*corev1.Node); ok {
				attempts++
				if attempts == 1 {
					return apierrors.NewConflict(schema.GroupResource{Resource: "nodes"}, "worker-a", errors.New("conflict"))
				}
			}
			return cl.Update(ctx, obj, opts...)
		},
	}, plan, node, ownedDeployment(1, 1))

	r := &MaintenancePlanReconciler{Client: c, Evictor: NewFakeEvictor()}
	res, err := r.Reconcile(context.Background(), key())
	if err != nil {
		t.Fatalf("409 冲突应转为 Requeue 而非错误，got %v", err)
	}
	if !res.Requeue {
		t.Fatalf("409 冲突后期望 Requeue=true，got %+v", res)
	}
	if !getNode(t, c).Spec.Unschedulable {
		t.Fatal("第一次 409 失败后节点仍应为不可调度")
	}

	// 第二轮重试应成功归还。
	if _, err := r.Reconcile(context.Background(), key()); err != nil {
		t.Fatal(err)
	}
	gotNode := getNode(t, c)
	if gotNode.Spec.Unschedulable || gotNode.Annotations[MarkerAnnotation] != "" {
		t.Fatal("第二轮应成功解封并清标")
	}
	if gotPlan := getPlan(t, c); gotPlan.Status.Phase != PhaseCompleted {
		t.Fatalf("第二轮后 phase = %s，期望 Completed", gotPlan.Status.Phase)
	}
}

// TestUncordon_EarlyCompletedDoesNotSkipDrain：在尚未完成前置阶段时提前置 maintenanceCompleted=true，
// 绝不能跳过 cordon 或驱逐直接解封。
func TestUncordon_EarlyCompletedDoesNotSkipDrain(t *testing.T) {
	t.Run("未 cordon 前提前置 completed 不得 cordon", func(t *testing.T) {
		plan := testPlan("uid-plan-1")
		plan.Spec.MaintenanceCompleted = true
		c := newTestClient(plan, readyNode("worker-a", nodeUID), ownedDeployment(1, 1))
		r := &MaintenancePlanReconciler{Client: c, Evictor: NewFakeEvictor()}
		if _, err := r.Reconcile(context.Background(), key()); err != nil {
			t.Fatal(err)
		}
		if getNode(t, c).Spec.Unschedulable {
			t.Fatal("未 cordon 前提前置 completed 不得触发 cordon")
		}
		got := getPlan(t, c)
		if got.Status.Phase != PhaseBlocked || got.Status.Reason != "maintenance-completed-before-cordon" {
			t.Fatalf("status = %s/%s，期望 Blocked/maintenance-completed-before-cordon", got.Status.Phase, got.Status.Reason)
		}
	})

	t.Run("allowEviction=true 尚在 Cordoned 提前置 completed 不得跳过疏散", func(t *testing.T) {
		plan := testPlan("uid-plan-1")
		plan.Spec.AllowEviction = true
		plan.Spec.MaintenanceCompleted = true
		plan.Status.Phase = PhaseCordoned
		plan.Status.Reason = "cordon-already-applied"
		plan.Status.CordonIntent = &CordonIntent{NodeUID: nodeUID}
		plan.Status.ObservedGeneration = 1
		plan.Generation = 2

		c := newTestClient(plan, cordonedNode("uid-plan-1"), ownedDeployment(1, 1))
		r := &MaintenancePlanReconciler{Client: c, Evictor: NewFakeEvictor()}
		if _, err := r.Reconcile(context.Background(), key()); err != nil {
			t.Fatal(err)
		}
		if !getNode(t, c).Spec.Unschedulable {
			t.Fatal("allowEviction=true 未疏散完成时绝不得提前解封")
		}
		got := getPlan(t, c)
		if got.Status.Phase != PhaseBlocked || got.Status.Reason != "maintenance-completed-before-evacuation" {
			t.Fatalf("status = %s/%s，期望 Blocked/maintenance-completed-before-evacuation", got.Status.Phase, got.Status.Reason)
		}
	})

	t.Run("Draining 途中提前置 completed 应由 DecideDrain 拦截且不解封", func(t *testing.T) {
		dep := ownedDeployment(1, 1)
		rs := rsFor(dep)
		plan := cordonedDrainPlan("uid-plan-1", 10*time.Minute)
		plan.Status.Phase = PhaseDraining
		plan.Spec.MaintenanceCompleted = true
		plan.Generation = 2

		c := newTestClient(plan, cordonedNode("uid-plan-1"), dep, rs,
			ownedPod(rs, "sentinel-aaa", "uid-pod-a", "worker-a", true, false))
		ev := NewFakeEvictor()
		r := &MaintenancePlanReconciler{Client: c, Evictor: ev}
		if _, err := r.Reconcile(context.Background(), key()); err != nil {
			t.Fatal(err)
		}
		if len(ev.Calls()) != 0 {
			t.Fatal("Draining 途中 spec 变化不得继续驱逐")
		}
		if !getNode(t, c).Spec.Unschedulable {
			t.Fatal("Draining 途中提前置 completed 绝不得提前解封")
		}
		got := getPlan(t, c)
		if got.Status.Phase != PhaseBlocked || got.Status.Reason != "plan-spec-changed" {
			t.Fatalf("status = %s/%s，期望 Blocked/plan-spec-changed", got.Status.Phase, got.Status.Reason)
		}
	})
}

// ---- 红队反例测试（TODO(step-4)）----

// TestUncordon_CrashAfterNodeUpdateBeforeStatusUpdate（红队①：解封后写状态前崩溃的幂等续接）——TODO(step-4)：
// 现场：WorkloadEvacuated 且 maintenanceCompleted=true；第 1 轮 Reconcile 持久化 UncordonIntent
// 并成功执行 ApplyUncordon（Node 已 Unschedulable=false 且 marker 清空），但紧接着写回
// PhaseCompleted 的 Status().Update 被拦截器模拟崩溃失败；第 2 轮 Reconcile 模拟进程重启续接。
//
// 要击穿的两个坏实现：
//   - 坏实现 A：调用 ApplyUncordon 前没先落盘 UncordonIntent，重启后误判为 Blocked/cordon-ownership-lost；
//   - 坏实现 B：重启后没有识别“已解封且无标记”的幂等收敛，又重复调了一次 Node.Update。
//
// 提示：使用 newTestClientWithInterceptors 的 SubResourceUpdate 拦截器
// （签名：func(ctx context.Context, cl client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error），
// 在 subResourceName == "status" 且 obj.(*MaintenancePlan).Status.Phase == PhaseCompleted
// 时第 1 次返回自定义 error（模拟崩溃，之后正常调用 cl.SubResource(subResourceName).Update(ctx, obj, opts...)），
// 同时用 Update 拦截器统计 Node Update 次数；
// 断言：第 1 轮返回错误但 Node 已解封清标且 UncordonIntent 已持久化；第 2 轮成功收敛到
// Completed/uncordon-already-applied 且全过程 Node Update 总次数仍为 1。
func TestUncordon_CrashAfterNodeUpdateBeforeStatusUpdate(t *testing.T) {
	dep := ownedDeployment(1, 1)
	rs := rsFor(dep)
	replacement := ownedPod(rs, "sentinel-new", "uid-pod-new", "worker-b", true, false)
	node := cordonedNode("uid-plan-1")
	plan := evacuatedPlan("uid-plan-1", true)
	var nodeUpdates int
	var crashed bool
	crashErr := errors.New("simulated crash before writing Completed")

	c := newTestClientWithInterceptors(interceptor.Funcs{
		// 统计真正的 Node 写；第二轮的坏实现会在这里变成 2
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*corev1.Node); ok {
				nodeUpdates++
			}
			return cl.Update(ctx, obj, opts...)
		},
		// 只让“写 Completed”这一次失败：第一轮的 Returning 意图写必须成功
		SubResourceUpdate: func(ctx context.Context, cl client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			p, ok := obj.(*MaintenancePlan)
			if ok && subResourceName == "status" && !crashed && p.Status.Phase == PhaseCompleted {
				crashed = true
				return crashErr
			}
			return cl.SubResource(subResourceName).Update(ctx, obj, opts...)
		},
	}, plan, node, dep, rs, replacement)
	r := &MaintenancePlanReconciler{Client: c, Evictor: NewFakeEvictor()}
	// r1
	_, err := r.Reconcile(context.Background(), key())
	
	if !errors.Is(err, crashErr) {
		t.Fatal(err)
	}

	gotNode := getNode(t, c)
	if gotNode.Spec.Unschedulable || gotNode.Annotations[MarkerAnnotation] != "" {
		t.Fatal("崩溃前 Node 应已解封并清标")
	}
	mid := getPlan(t, c)
	if mid.Status.UncordonIntent == nil || mid.Status.UncordonIntent.NodeUID != nodeUID {
		t.Fatalf("崩溃前必须已落盘 uncordonIntent，got %+v", mid.Status.UncordonIntent)
	}
	if mid.Status.Phase != PhaseReturning {
		t.Fatalf("崩溃时应停在 Returning，got %s", mid.Status.Phase)
	}

	// r2
	r2 := &MaintenancePlanReconciler{Client: c, Evictor: NewFakeEvictor()}
	res, err := r2.Reconcile(context.Background(), key())
	if err != nil {
		t.Fatal(err)
	}
	if res.Requeue || res.RequeueAfter != 0 {
		t.Fatalf("已收敛不应再排队，got %+v", res)
	}
	if nodeUpdates != 1 {
		t.Fatalf("全过程 Node Update 必须恰好 1 次，got %d", nodeUpdates)
	}
	got := getPlan(t, c)
	if got.Status.Phase != PhaseCompleted || got.Status.Reason != "uncordon-already-applied" {
		t.Fatalf("status = %s/%s，期望 Completed/uncordon-already-applied", got.Status.Phase, got.Status.Reason)
	}
	if got.Status.UncordonIntent == nil || got.Status.UncordonIntent.NodeUID != nodeUID {
		t.Fatal("Completed 后应保留 uncordonIntent 审计")
	}

}

// TestUncordon_ExternalUncordonWithoutIntentDoesNotClaimCompleted（红队②：无 UncordonIntent 被外部私自解封）——TODO(step-4)：
// 现场：WorkloadEvacuated 且 maintenanceCompleted=true，但 status.uncordonIntent 为 nil（控制器从未批准并落盘归还意图），
// 此时 Node 却已经是 Unschedulable=false 且没有 marker（模拟外部人工提前私自解封清标）。
//
// 要击穿的坏实现 C：不检查 UncordonIntent，只要看到 !Unschedulable && Marker=="" 就一律宣称 Completed。
//
// 断言：不得写 Node（Node Update 次数为 0），且 status 必须停在 Blocked/cordon-ownership-lost（绝不能报 Completed）。
func TestUncordon_ExternalUncordonWithoutIntentDoesNotClaimCompleted(t *testing.T) {
	plan := evacuatedPlan("uid-plan-1", true)
	node := readyNode("worker-a", nodeUID)

	var nodeUpdates int
	c := newTestClientWithInterceptors(interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*corev1.Node); ok {
				nodeUpdates++
			}
			return cl.Update(ctx, obj, opts...)
		},
	}, plan, node, ownedDeployment(1, 1))

	r := &MaintenancePlanReconciler{Client: c, Evictor: NewFakeEvictor()}
	_ = getPlan(t, c)
	_, err := r.Reconcile(context.Background(), key())
	if err != nil {
		t.Fatal(err)
	}
	if nodeUpdates != 0 {
		t.Fatalf("无归还意图时不得写 Node，got %d 次", nodeUpdates)
	}
	got := getPlan(t, c)
	if got.Status.Phase != PhaseBlocked || got.Status.Reason != "cordon-ownership-lost" {
		t.Fatalf("status = %s/%s，期望 Blocked/cordon-ownership-lost", got.Status.Phase, got.Status.Reason)
	}
	if got.Status.UncordonIntent != nil {
		t.Fatal("外部解封不是本控制器的归还意图，不得补写 uncordonIntent")
	}
	if got.Status.Phase == PhaseCompleted {
		t.Fatal("不得把外部解封冒充成本控制器的完成")
	}

}

package main

// leader_election_test.go：W49 切片 ②（Lease 多副本主备接管）离线契约与交接反例测试。
// 1. TestBuildManagerOptions：覆盖选主参数装配与边界校验（常规脚手架已给定，对应 main.go 实现）。
// 2. TestFailover_EvictionAcceptedBeforeStatusWrite_StandbyDoesNotDuplicateEvict：
//    留给本人编写的核心交接反例——模拟旧主在驱逐受理后、状态写回前崩溃，备副本接管后不重复驱逐并安全收敛。

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

const (
	testLeaderElectionID        = "maintenance-controller-leader.maintenance.studymate.io"
	testLeaderElectionNamespace = "maintenance-lab"
)

// TestBuildManagerOptions：校验 main.go 中的选主配置装配与边界检查。
// 请在 main.go 中定义：
//
//	type leaderElectionConfig struct {
//	    Enabled         bool
//	    ID              string
//	    Namespace       string
//	    ReleaseOnCancel bool
//	}
//	func buildManagerOptions(scheme *runtime.Scheme, mode string, le leaderElectionConfig) (ctrl.Options, error)
func TestBuildManagerOptions(t *testing.T) {
	scheme := testScheme()

	cases := []struct {
		name            string
		mode            string
		cfg             leaderElectionConfig
		wantErr         bool
		wantEnabled     bool
		wantID          string
		wantNamespace   string
		wantReleaseFlag bool
	}{
		{
			name:        "关闭选主时允许ID与命名空间留空",
			mode:        "local",
			cfg:         leaderElectionConfig{Enabled: false},
			wantErr:     false,
			wantEnabled: false,
		},
		{
			name: "in-cluster开启选主且命名空间留空时交由Pod挂载SA命名空间决定",
			mode: "in-cluster",
			cfg: leaderElectionConfig{
				Enabled:         true,
				ID:              testLeaderElectionID,
				Namespace:       "",
				ReleaseOnCancel: true,
			},
			wantErr:         false,
			wantEnabled:     true,
			wantID:          testLeaderElectionID,
			wantNamespace:   "",
			wantReleaseFlag: true,
		},
		{
			name: "in-cluster开启选主且显式指定命名空间与关闭让权",
			mode: "in-cluster",
			cfg: leaderElectionConfig{
				Enabled:         true,
				ID:              testLeaderElectionID,
				Namespace:       testLeaderElectionNamespace,
				ReleaseOnCancel: false,
			},
			wantErr:         false,
			wantEnabled:     true,
			wantID:          testLeaderElectionID,
			wantNamespace:   testLeaderElectionNamespace,
			wantReleaseFlag: false,
		},
		{
			name: "local模式开启选主但缺少命名空间必须显式报错（避开getInClusterNamespace运行期失败）",
			mode: "local",
			cfg: leaderElectionConfig{
				Enabled:         true,
				ID:              testLeaderElectionID,
				Namespace:       "",
				ReleaseOnCancel: true,
			},
			wantErr: true,
		},
		{
			name: "local模式开启选主并提供完整ID与命名空间时成功",
			mode: "local",
			cfg: leaderElectionConfig{
				Enabled:         true,
				ID:              testLeaderElectionID,
				Namespace:       testLeaderElectionNamespace,
				ReleaseOnCancel: true,
			},
			wantErr:         false,
			wantEnabled:     true,
			wantID:          testLeaderElectionID,
			wantNamespace:   testLeaderElectionNamespace,
			wantReleaseFlag: true,
		},
		{
			name: "开启选主但LeaderElectionID为空必须报错",
			mode: "in-cluster",
			cfg: leaderElectionConfig{
				Enabled:   true,
				ID:        "",
				Namespace: testLeaderElectionNamespace,
			},
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts, err := buildManagerOptions(scheme, tc.mode, tc.cfg)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("期望报错，但返回 nil（opts=%+v）", opts)
				}
				return
			}
			if err != nil {
				t.Fatalf("不期望报错，got %v", err)
			}
			if opts.Scheme != scheme {
				t.Fatal("Manager Options 必须保留传入的 Scheme")
			}
			if opts.LeaderElection != tc.wantEnabled {
				t.Fatalf("LeaderElection = %v，期望 %v", opts.LeaderElection, tc.wantEnabled)
			}
			if !tc.wantEnabled {
				return
			}
			if opts.LeaderElectionID != tc.wantID {
				t.Fatalf("LeaderElectionID = %q，期望 %q", opts.LeaderElectionID, tc.wantID)
			}
			if opts.LeaderElectionNamespace != tc.wantNamespace {
				t.Fatalf("LeaderElectionNamespace = %q，期望 %q", opts.LeaderElectionNamespace, tc.wantNamespace)
			}
			if opts.LeaderElectionReleaseOnCancel != tc.wantReleaseFlag {
				t.Fatalf("LeaderElectionReleaseOnCancel = %v，期望 %v", opts.LeaderElectionReleaseOnCancel, tc.wantReleaseFlag)
			}
		})
	}
}

// terminatingEvictor：用于离线主备交接测试的替身。
// 当被调用时，记录本次驱逐并对目标 Pod 执行 Delete；若目标 Pod 带有 Finalizer，
// controller-runtime 的 fake client 会自动为其打上 DeletionTimestamp 使其停留在 Terminating，
// 真实模拟“API Server 已受理驱逐，但 kubelet 尚在优雅退出”的窗口。
type terminatingEvictor struct {
	mu    sync.Mutex
	c     client.Client
	calls []EvictCall
}

func newTerminatingEvictor(c client.Client) *terminatingEvictor {
	return &terminatingEvictor{c: c}
}

func (e *terminatingEvictor) EvictPod(ctx context.Context, namespace, name, uid string) error {
	e.mu.Lock()
	e.calls = append(e.calls, EvictCall{Namespace: namespace, Name: name, UID: uid})
	e.mu.Unlock()

	var pod corev1.Pod
	if err := e.c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &pod); err != nil {
		return err
	}
	return e.c.Delete(ctx, &pod)
}

func (e *terminatingEvictor) Calls() []EvictCall {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]EvictCall(nil), e.calls...)
}

// TestFailover_EvictionAcceptedBeforeStatusWrite_StandbyDoesNotDuplicateEvict：
// TODO(本人编写)：模拟双副本热备下最关键的崩溃交接窗口——
//
// 1. 准备共享持久对象（共用同一个 newTestClientWithInterceptors）：
//   - dep := ownedDeployment(2, 2)，rs := rsFor(dep)
//   - podOnA := ownedPod(rs, "sentinel-a", "uid-pod-a", "worker-a", true, false)
//     记得给 podOnA.Finalizers = []string{"test.sentinel/graceful-stop"}，这样被驱逐后会停在 Terminating！
//   - podOnB := ownedPod(rs, "sentinel-b", "uid-pod-b", "worker-b", true, false)
//   - plan := cordonedDrainPlan("uid-plan-1", 10*time.Minute)
//   - node := cordonedNode("uid-plan-1")
//
// 2. 用 interceptor.Funcs{SubResourceUpdate: ...} 模拟旧主在“驱逐受理后、写 eviction-request-accepted 前”被强杀：
//   - 仅当 subResourceName == "status" && !crashed && p.Status.Reason == "eviction-request-accepted" 时返回 crashErr；
//   - 放行驱逐前落盘 ActivePod 的 "eviction-request-submitted" 写入！
//
// 3. 构造共享 ev := newTerminatingEvictor(c) 与固定时钟 now := func() time.Time { return baseTime }：
//   - 旧主 leaderA := &MaintenancePlanReconciler{Client: c, Evictor: ev, Now: now}
//   - 跑 leaderA.Reconcile(...)：断言返回 errors.Is(err, crashErr)；
//   - 断言此时 ev.Calls() 长度为 1 且目标为 "sentinel-a" / "uid-pod-a"；
//   - 断言持久化的 plan.Status.EvictionProgress.ActivePod 已锁住 "uid-pod-a"，且 Reason 仍停在 "eviction-request-submitted"。
//
// 4. 模拟备副本接管（新建独立实例 standbyB，共享同一个 c 与 ev）：
//   - 接管第 1 轮（旧 Pod 仍在 Terminating）：
//     跑 standbyB.Reconcile(...)，断言 err == nil、Phase == PhaseDraining、Reason == "old-pod-terminating"、
//     res.RequeueAfter > 0，且 len(ev.Calls()) 仍严格等于 1（绝不重复驱逐）！
//   - 接管第 2 轮（模拟旧 Pod 退出完毕 + 替代 Pod 在 worker-b Ready）：
//     重读 podOnA，清空 Finalizers 并 c.Update 让其彻底消失；c.Create 一个新替代 Pod
//     ownedPod(rs, "sentinel-c", "uid-pod-c", "worker-b", true, false)；
//     再跑 standbyB.Reconcile(...)，断言收敛至 PhaseWorkloadEvacuated / "workload-evacuated"，
//     且 len(ev.Calls()) 始终严格等于 1！
func TestFailover_EvictionAcceptedBeforeStatusWrite_StandbyDoesNotDuplicateEvict(t *testing.T) {
	dep := ownedDeployment(2, 2)
	rs := rsFor(dep)
	podOnA := ownedPod(rs, "sentinel-a", "uid-pod-a", "worker-a", true, false)
	podOnA.Finalizers = []string{"test.sentinel/graceful-stop"}
	podOnB := ownedPod(rs, "sentinel-b", "uid-pod-b", "worker-b", true, false)
	plan := cordonedDrainPlan("uid-plan-1", 10*time.Minute)
	node := cordonedNode("uid-plan-1")
	baseTime := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)

	crashErr := errors.New("simulated crash before status write")
	crashed := false
	c := newTestClientWithInterceptors(
		interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				p, ok := obj.(*MaintenancePlan)
				if ok &&
					subResourceName == "status" &&
					!crashed &&
					p.Status.Reason == "eviction-request-accepted" {
					crashed = true
					return crashErr
				}
				return cl.SubResource(subResourceName).Update(ctx, obj, opts...)
			},
		}, plan, podOnA, podOnB, node, dep, rs,
	)

	ev := newTerminatingEvictor(c)
	now := func() time.Time { return baseTime }
	leaderA := &MaintenancePlanReconciler{Client: c, Evictor: ev, Now: now}
	_, err := leaderA.Reconcile(context.Background(), key())
	if !errors.Is(err, crashErr) {
		t.Fatalf("旧主 Reconcile 期望返回 crashErr，但 got %v", err)
	}
	if len(ev.Calls()) != 1 {
		t.Fatalf("旧主 Reconcile 期望驱逐调用 1 次，但 got %d", len(ev.Calls()))
	}
	if ev.Calls()[0].Name != "sentinel-a" || ev.Calls()[0].UID != "uid-pod-a" {
		t.Fatalf("旧主 Reconcile 期望驱逐 sentinel-a / uid-pod-a，但 got %+v", ev.Calls()[0])
	}
	persistedPlan := getPlan(t, c)
	if persistedPlan.Status.EvictionProgress.ActivePod.UID != "uid-pod-a" {
		t.Fatalf("持久化 plan.Status.EvictionProgress.ActivePod 期望锁住 uid-pod-a，但 got %+v", persistedPlan.Status.EvictionProgress.ActivePod)
	}
	if persistedPlan.Status.Reason != "eviction-request-submitted" {
		t.Fatalf("持久化 plan.Status.Reason 期望停在 eviction-request-submitted，但 got %q", persistedPlan.Status.Reason)
	}

	standbyB := &MaintenancePlanReconciler{Client: c, Evictor: ev, Now: now}
	res, err := standbyB.Reconcile(context.Background(), key())
	if err != nil {
		t.Fatalf("备副本接管第 1 轮 Reconcile 期望 err == nil，但 got %v", err)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("备副本接管第 1 轮 Reconcile 期望 res.RequeueAfter > 0，但 got %v", res.RequeueAfter)
	}
	got := getPlan(t, c)
	if got.Status.Phase != PhaseDraining {
		t.Fatalf("备副本接管第 1 轮 Reconcile 期望 Phase == %q，但 got %q", PhaseDraining, got.Status.Phase)
	}
	if got.Status.Reason != "old-pod-terminating" {
		t.Fatalf("备副本接管第 1 轮 Reconcile 期望 Reason == %q，但 got %q", "old-pod-terminating", got.Status.Reason)
	}
	if len(ev.Calls()) != 1 {
		t.Fatalf("备副本接管第 1 轮 Reconcile 期望驱逐调用仍为 1 次，但 got %d", len(ev.Calls()))
	}
	// 模拟旧 Pod 退出完毕 + 替代 Pod 在 worker-b Ready

	if err := c.Get(context.Background(), client.ObjectKey{Namespace: podOnA.Namespace, Name: podOnA.Name}, podOnA); err != nil {
		t.Fatalf("重读 podOnA 失败: %v", err)
	}

	podOnA.Finalizers = nil
	if err := c.Update(context.Background(), podOnA); err != nil {
		t.Fatalf("清空 podOnA Finalizers 失败: %v", err)
	}
	podOnC := ownedPod(rs, "sentinel-c", "uid-pod-c", "worker-b", true, false)
	if err := c.Create(context.Background(), podOnC); err != nil {
		t.Fatalf("创建替代 Pod podOnC 失败: %v", err)
	}

	res, err = standbyB.Reconcile(context.Background(), key())
	if err != nil {
		t.Fatalf("备副本接管第 2 轮 Reconcile 期望 err == nil，但 got %v", err)
	}
	got = getPlan(t, c)
	if got.Status.Phase != PhaseWorkloadEvacuated {
		t.Fatalf("备副本接管第 2 轮 Reconcile 期望 Phase == %q，但 got %q", PhaseWorkloadEvacuated, got.Status.Phase)
	}
	if got.Status.Reason != "workload-evacuated" {
		t.Fatalf("备副本接管第 2 轮 Reconcile 期望 Reason == %q，但 got %q", "workload-evacuated", got.Status.Reason)
	}
	if len(ev.Calls()) != 1 {
		t.Fatalf("备副本接管第 2 轮 Reconcile 期望驱逐调用仍为 1 次，但 got %d", len(ev.Calls()))
	}
}

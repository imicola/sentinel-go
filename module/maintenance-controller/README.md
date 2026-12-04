# maintenance-controller

一个基于 Go 与 `controller-runtime` 的 Kubernetes 节点池维护控制器：读取 `MaintenancePlan` 自定义资源，依次完成负载/PDB 预检、节点池并发预算准入、带归属标记的受控 cordon、携带 Pod UID 前置条件的 PDB 感知驱逐、Lease 多副本主备接管，以及管理员确认后的受控自动归还与预算释放。

API Server 负责准入与持久化，kubelet 负责终止 Pod，ReplicaSet 和调度器负责补副本与调度；本控制器负责状态机裁决、有限且幂等的控制动作以及持久进度报告。

## 支持范围与边界

**当前已实现并验证的能力：**

- **受控封锁与驱逐**：预检目标节点及负载归属，沿 ReplicaSet 核对所属 Deployment，拦截非托管或带本地数据卷负载；先持久化 `cordonIntent` 并写节点归属标记 `maintenance.studymate.io/cordon-plan-uid` 后执行封锁。显式设置 `spec.allowEviction=true` 才进入驱逐；驱逐请求携带 **Pod UID 前置条件**防止误杀重建副本，遵守 PDB 而不直接删除 Pod，被 PDB 拒绝后将退避冷却时间 `nextActionAt` 写入状态并忽略提前重入，预算恢复后由原申请自动继续疏散。
- **受控自动归还**：`WorkloadEvacuated` 仅表示受支持业务负载已安全疏散；管理员完成节点维护后通过 `spec.maintenanceCompleted=true` 显式触发归还。控制器先落盘 `status.uncordonIntent`，现读复核 **Node UID、Ready 状态与归属标记**，通过单次 `Node.Update` 原子清除 `Unschedulable` 与归属标记；若解封后写状态前进程崩溃，重入时可凭 `uncordonIntent` 幂等收敛至 `Completed`。
- **Lease 多副本主备接管**：通过 `controller-runtime` 原生 `LeaderElection`（`coordination.k8s.io/leases`）与 `replicas: 2` + `RollingUpdate`（`maxSurge: 1`、`maxUnavailable: 0`）实现双副本热备。驱逐动作发起前先落盘 `ActivePod` 意图，配合 `LeaderElectionReleaseOnCancel` 与租约过期接管机制，新主接管后基于持久状态安全收敛而不重复驱逐。
- **节点池并发预算**：支持可选字段 `spec.poolName`（留空保持单节点兼容）。每个节点池对应命名空间内单一版本化 `ConfigMap`（`maintenance-pool-budget-<poolName>`，由管理员预建并声明 `maxConcurrent`），控制器通过 `mgr.GetAPIReader()` 直读 API Server 并以 `metadata.resourceVersion` 乐观锁实现有界 CAS 预留、同 `plan.UID` 幂等认领与释放；归还阶段严格按 **`ApplyUncordon → ReleasePoolSlot → PhaseCompleted`** 顺序执行，防止漏槽。

**明确边界（未纳入范围）：**

- 仅支持明确指定的无状态 Deployment，不支持有状态或本地数据迁移；
- 未实现在途删除 `MaintenancePlan` 时的 Finalizer 清理或僵尸槽位 GC（若维护进行中人为强删 `MaintenancePlan`，需人工核对后清理 `holders`）；
- 未实现客户端可达性放行门禁（业务侧延迟与假恢复诊断由独立项目 `witness-go` 承载）；
- 本模块定位为面向本地 kind 多节点集群与离线 `-race` 回归的工程验证实现，不承诺生产级零中断。

## 环境与连接

需要 Go（版本见 [go.mod](./go.mod)）、`kubectl` 和已有的隔离 Kubernetes 集群；镜像部署还需要 Docker，下文使用本地 kind 示例。除构建检查与本地运行外，命令均从 `sentinel-go` 仓库根目录执行。

示例使用 kind 集群 `work-maintenance`、命名空间 `maintenance-lab`、目标节点 `work-maintenance-worker`（及 `work-maintenance-worker2`）与业务 Deployment `maintenance-sentinel`。控制器安装清单不创建集群或业务负载；请先准备命名空间、业务 Deployment 和匹配的 PDB。

每个新 PowerShell 终端设置：

~~~powershell
$env:KUBECONFIG = "<本机集群配置文件路径>"
$ctx = "kind-work-maintenance"
$ns = "maintenance-lab"
$node = "work-maintenance-worker"
$plan = "maintenance-example"
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
$OutputEncoding = [Console]::OutputEncoding
~~~

安装 CRD/RBAC 使用管理员权限；集群内控制器 Pod 使用专用 `ServiceAccount`，不挂载管理员 kubeconfig。

## 构建与离线回归

在 `module/maintenance-controller` 模块目录执行：

~~~powershell
$env:GOWORK = "off"
go build -o maintenance-controller.exe .
gofmt -l .
go vet ./...
go test -race -count=1 ./...
~~~

独立模块不依赖上层 `go.work`；`-race` 需要平台可用的 C 编译工具链。测试覆盖预检决策、受控 cordon 与归还状态机（含外部私自解封与解封后崩溃续接红队反例）、Lease 配置与驱逐未写回崩溃主备交接反例，以及基于双协程同步屏障与真实版本化 Tracker 触发 `409 Conflict` 的池并发预算红队反例。

回到仓库根目录构建并导入 kind 镜像（标签与 [deployment-controller.yaml](./k8s/deployment-controller.yaml) 一致）：

~~~powershell
docker build -f module/maintenance-controller/dockerfile.controller -t maintenance-controller:w49 module/maintenance-controller
kind load docker-image maintenance-controller:w49 --name work-maintenance
~~~

镜像以非特权 UID/GID `65532` 运行，[.dockerignore](./.dockerignore) 限制构建上下文，不包含任何凭据。

## 集群内部署与最小权限

先安装 CRD、最小权限 RBAC（以及按需预建池预算 `ConfigMap`），核对现场后再部署双副本控制器：

~~~powershell
kubectl --context $ctx apply -f module/maintenance-controller/k8s/maintenance-crd.yaml
kubectl --context $ctx wait --for=condition=Established crd/maintenanceplans.maintenance.studymate.io --timeout=60s
kubectl --context $ctx apply -f module/maintenance-controller/k8s/rbac-controller.yaml
# 如需启用节点池并发预算，由管理员预先创建池预算 ConfigMap：
kubectl --context $ctx apply -f module/maintenance-controller/k8s/pool-budget-example.yaml

kubectl --context $ctx apply -f module/maintenance-controller/k8s/deployment-controller.yaml
kubectl --context $ctx -n $ns rollout status deployment/maintenance-controller --timeout=60s
kubectl --context $ctx -n $ns get pods -l app=maintenance-controller -o wide
~~~

权限与部署要点：

- [k8s/rbac-controller.yaml](./k8s/rbac-controller.yaml) 将跨命名空间读权限与 `nodes` 更新收口在 `ClusterRole`，将 `maintenanceplans/status`（`update`）、`pods/eviction`（`create`）、`coordination.k8s.io/leases`（`get/list/watch/create/update/patch`）、`events`（`create/patch`）与 `configmaps`（仅 `get/list/watch/update`，**无 `create`/`delete`/`patch`**）严格收窄至目标命名空间 `Role`。
- [k8s/deployment-controller.yaml](./k8s/deployment-controller.yaml) 使用 `replicas: 2`、`RollingUpdate`（`maxSurge: 1`、`maxUnavailable: 0`）并开启 `--leader-elect=true`；控制器通过 `nodeSelector` 调度在维护目标之外的节点组。
- 也可在本地前台调试运行（与集群内 Pod 控制器二选一；`--mode local` 显式开启 `--leader-elect` 时必须提供 `--leader-election-namespace`）：

~~~powershell
go run . --mode local --kubeconfig $env:KUBECONFIG --context $ctx
~~~

## 发起维护与受控归还

以下示例提交一份开启节点池并发预算的维护申请（如需单节点不限池预算，省略 `poolName` 即可）：

~~~powershell
@"
apiVersion: maintenance.studymate.io/v1alpha1
kind: MaintenancePlan
metadata:
  name: $plan
  namespace: $ns
spec:
  nodeName: $node
  poolName: pool-a
  targetRef:
    namespace: $ns
    name: maintenance-sentinel
  allowEviction: false
  drainTimeoutSeconds: 600
"@ | kubectl --context $ctx create -f -
~~~

到达 `Cordoned` 后核对节点标记、预算 `ConfigMap`（`holders`）与业务 PDB，再开放驱逐许可：

~~~powershell
kubectl --context $ctx -n $ns patch mplan $plan --type merge -p '{"spec":{"allowEviction":true}}'
~~~

待状态收敛至 `WorkloadEvacuated` 且管理员完成节点维护后，显式确认归还：

~~~powershell
kubectl --context $ctx -n $ns patch mplan $plan --type merge -p '{"spec":{"maintenanceCompleted":true}}'
kubectl --context $ctx -n $ns get mplan $plan -o yaml
~~~

控制器核验 `Node UID`、`Ready` 与归属标记无误后，原子解封清标、释放节点池预算槽位并收敛至 `Completed/node-uncordoned`；若同池存在排队中的其他 `MaintenancePlan`，将在重排后自动接管空出的预算槽位。

## 观察与常见 reason 排障

~~~powershell
kubectl --context $ctx -n $ns get mplan $plan -o yaml
kubectl --context $ctx -n $ns get cm maintenance-pool-budget-pool-a -o yaml
kubectl --context $ctx -n $ns get lease -o wide
kubectl --context $ctx -n $ns logs -l app=maintenance-controller --timestamps --tail=100
~~~

| reason / 现象 | 检查与处理 |
| --- | --- |
| `pool-budget-exhausted` | 同池正在维护的计划数已达 `maxConcurrent`，当前申请保持阻塞且未 cordon 节点，等待其他计划归还释槽后自动接管。 |
| `pool-budget-invalid` / `pool-budget-conflict` | 检查目标命名空间 `maintenance-pool-budget-<poolName>` 是否存在、`maxConcurrent` 是否为正整数、`holders` JSON 是否有效，或是否持续遇到 CAS 写冲突。 |
| `pdb-budget-zero` / `pdb-budget-exhausted` | 核对业务副本 Ready 数与 PDB `disruptionsAllowed`；冷却 `nextActionAt` 未到期时忽略提前重入，到期后自动重读现场再判定。 |
| `old-pod-terminating` / `replacement-not-ready` | 旧 Pod 处于终止宽限期或替代副本尚未在异节点 Ready；正常等待收敛，无需重启控制器。 |
| `node-not-ready` / `foreign-marker` / `cordon-ownership-lost` | 归还前节点未 Ready 会保持阻塞等待；若节点 UID 或归属标记被外部篡改则停机交人工核对，绝不盲目解封。 |
| `drain-timeout-exceeded` | 已超过固定时间窗 `deadline`，重启不会刷新截止时间；核对现场后由人工决定放弃或归还。 |

## 实测基线与清理

2026-12-01 至 2026-12-03 已在本地 Windows `kind` 多节点集群（`work-maintenance`，Kubernetes v1.36.4）完成四组实测验证并恢复基线：

1. **受控自动归还**：`cordon → evict → WorkloadEvacuated → maintenanceCompleted=true → 自动 uncordon 清标 → Completed` 全链闭环；
2. **Lease 多副本主备接管**：`replicas: 2` 热备 + `auth can-i` 命名空间权限正反证 + 驱逐途中删主（~2s 优雅让权）与内核 `SIGKILL` 硬杀（~15s 租约过期，同名重建容器生成新 UUID 不误认旧锁）双路径切主且零重复驱逐；
3. **节点池并发预算**：`configmaps` 权限正反证 + `maxConcurrent=1` 同池双申请并发拦截（Plan A 抢槽封锁、Plan B 阻塞零标记）+ Plan A 归还释槽后 Plan B 自动唤醒接管并归还收口。

演练结束后缩容停止控制器、删除测试 `MaintenancePlan` 与临时池预算对象即可恢复干净基线：

~~~powershell
kubectl --context $ctx -n $ns scale deployment/maintenance-controller --replicas=0
kubectl --context $ctx -n $ns wait --for=delete pod -l app=maintenance-controller --timeout=60s
~~~

## 代码导航

| 文件 | 职责 |
| --- | --- |
| [main.go](./main.go) | 连接模式校验、Lease `LeaderElection` 参数与 `APIReader` / Eviction 客户端装配 |
| [plan_type.go](./plan_type.go) / [CRD](./k8s/maintenance-crd.yaml) | `MaintenancePlan` API 类型（含 `poolName`、`maintenanceCompleted`、`uncordonIntent`）与状态 schema |
| [facts.go](./facts.go) | 节点、负载归属链（ReplicaSet → Deployment）与 PDB 现场采集 |
| [decide.go](./decide.go) | 预检、封锁/驱逐动作裁决与受控归还 6 门决策（`DecideReturn`） |
| [budget.go](./budget.go) | 节点池单一版本化 `ConfigMap` 解析与有界 `resourceVersion` CAS 预留/释放 |
| [cordon.go](./cordon.go) / [evictor.go](./evictor.go) | 原子封锁/解封清标（`ApplyUncordon`）与携 Pod UID 前置的驱逐调用 |
| [reconciler.go](./reconciler.go) | 统一调谐编排：池预算准入、持久冷却、崩溃续接与 `ApplyUncordon → ReleasePoolSlot → Completed` 防漏槽收口 |
| [k8s/rbac-controller.yaml](./k8s/rbac-controller.yaml) / [deployment-controller.yaml](./k8s/deployment-controller.yaml) / [pool-budget-example.yaml](./k8s/pool-budget-example.yaml) | 最小权限 RBAC、双副本热备 Deployment 与池预算示例清单 |
| [cooldown_test.go](./cooldown_test.go) / [drain_test.go](./drain_test.go) / [uncordon_test.go](./uncordon_test.go) / [leader_election_test.go](./leader_election_test.go) / [pool_budget_test.go](./pool_budget_test.go) | 冷却、疏散、受控归还、主备交接与真实 `409 Conflict` 池并发预算 `-race` 回归测试 |

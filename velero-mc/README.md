# velero-mc — 基于 Velero 的多集群备份恢复控制器

`velero-mc` 是在开源 Kubernetes 备份工具 **Velero** 基础上做的二次开发（代码已合入本 fork 的 `main`：Go 代码位于 Velero 主模块的 `cmd/velero-mc/` 与 `pkg/multicluster/`，部署/示例/文档位于 `velero-mc/`，复用根目录 Velero 的 `go.mod`，不修改上游已有文件），在 **master 集群** 部署一个控制器，通过保存在 Secret 中的 **kubeconfig** 管理任意多个 **sub cluster**（子集群）的备份与恢复；备份统一写入 **S3**，并按集群分目录存放；子集群的 **PVC / PV 永远不备份、不恢复**。

- 复用 Velero 的 API 与 CRD：`velero.io/v1` 的 `Backup`、`Restore`、`BackupStorageLocation`（`velero` CLI 的 YAML 写法可直接使用）
- 复用 Velero 的存储布局与归档格式：`backups/<backup>/velero-backup.json`、`<backup>.tar.gz`、`<backup>-logs.gz`、`metadata/version`、`resources/<resource.group>/...`
- 新增唯一 CRD：`mc.velero.io/v1alpha1` 的 `ManagedCluster`，用于在 master 上注册子集群
- 不需要在 sub cluster 安装任何 agent 或 Velero 组件

## 目录

- [1. 概述与特性](#1-概述与特性)
- [2. 设计说明](#2-设计说明)
  - [2.1 与开源 Velero 的关系](#21-与开源-velero-的关系)
  - [2.2 总体架构](#22-总体架构)
  - [2.3 核心设计决策](#23-核心设计决策)
  - [2.4 核心流程](#24-核心流程)
- [3. 备份与恢复操作](#3-备份与恢复操作)
- [4. S3 目录布局与配置规则](#4-s3-目录布局与配置规则)
- [5. API 参考](#5-api-参考)
- [6. 本地开发与测试](#6-本地开发与测试)
- [7. 限制与后续规划](#7-限制与后续规划)
- [8. 致谢](#8-致谢)

---

## 1. 概述与特性

### 1.1 需求与实现对照

| 需求 | 实现方式 |
| --- | --- |
| master 通过 kubeconfig 管理 sub cluster 的备份/恢复 | master 上创建 `ManagedCluster`，通过 `spec.kubeconfigSecretRef` 引用保存 kubeconfig 的 Secret；控制器用 client-go `discovery` + `dynamic` 直连 sub cluster 执行备份/恢复 |
| 不备份/恢复 sub cluster 的 PVC/PV | 三层强制：备份侧硬编码排除且不可被 `includedResources` 覆盖；默认排除 VolumeSnapshot 等关联资源；恢复侧永远跳过 PVC/PV（即使归档来自上游 Velero 且包含它们） |
| master 上存到 S3 | 复用 Velero `BackupStorageLocation`（`provider: aws`）描述 bucket、基础 prefix、region、`s3Url`、凭证 Secret；控制器内置 minio-go S3 客户端，兼容 AWS S3、MinIO、Ceph RGW 等。多个 `ManagedCluster` 可共用同一个 BSL/S3 bucket |
| 不同集群用不同目录，通过 Velero 配置控制 | 有效目录 = `<BSL prefix>/<storagePrefix>`；`storagePrefix` 默认 `clusters/<集群名>`，可通过 `ManagedCluster.spec.storagePrefix` 或 Backup/Restore 的 `spec.storagePrefix`（兼容写法为注解 `mc.velero.io/storage-prefix`）覆盖；Backup 可通过 `spec.storageLocation` 选择 BSL |
| 支持多个子集群，共用同一份 kubeconfig | 子集群数量无硬编码上限；多个 `ManagedCluster` 引用同一 Secret 的同一 key，通过 `spec.kubeconfigContext` 选择 kubeconfig 中不同 context（省略则用 `current-context`） |
| 备份/恢复用原生 CRD 资源关联集群，并兼容 Velero 原生资源 | 新增 `mc.velero.io/v1alpha1` 的 `Backup` / `Restore` CRD：`spec.cluster`（必填）指定目标子集群，`spec.storagePrefix` 覆盖目录，`spec` 内嵌 Velero 的 `BackupSpec` / `RestoreSpec` 字段；同时兼容 `velero.io/v1` 的 `Backup` / `Restore` + 注解 `mc.velero.io/cluster`，两种写法效果一致、可共存 |

### 1.2 核心特性

- **自带 CLI**：`velero-mcctl` 提供 `backup`/`restore` 的 `create`、`get`、`describe`、`logs`、`delete`；默认操作 `mc.velero.io` 原生 CRD，`--velero-api` 兼容 `velero.io/v1` 注解写法；`logs` 直接从 S3 拉取，不依赖 velero server（见 3.8）。
- **原生 CRD 关联集群**：`mc.velero.io/v1alpha1` 的 `Backup` / `Restore` 用强类型 `spec.cluster` 指定目标 `ManagedCluster`、`spec.storagePrefix` 覆盖目录；同时继续支持 `velero.io/v1` Backup/Restore + `mc.velero.io/cluster` 注解（兼容写法）。
- **任意数量子集群**：每个子集群对应一个 `ManagedCluster`，无硬编码上限；`velero.io` 与 `mc.velero.io` 的备份/恢复以及连通性检查分别进入五个工作队列，由 `--workers`（默认 2）控制并发。
- **kubeconfig 灵活组织**：既支持每集群独立 kubeconfig Secret，也支持一份多 context kubeconfig 被多个子集群共用。
- **共用 S3、目录隔离**：多个子集群共用同一个 `BackupStorageLocation` 时，按 `ManagedCluster` 的 `storagePrefix` 前缀分目录，互不干扰。
- **PVC/PV 永远排除**：备份与恢复两侧硬编码强制跳过，无法通过参数绕过。
- **Velero 兼容格式**：归档与对象键布局遵循 Velero 约定，可直接查看 `velero-backup.json` 与 `resources/...` 内容。
- **恢复能力**：资源过滤、命名空间映射、`existingResourcePolicy: none/update`、NodePort 保留策略、内置 Service/ServiceAccount/Pod/Job/RoleBinding/Webhook 修正、CRD 顺序与 Established 等待、跨集群恢复。
- **健壮的状态机**：终态不重跑；控制器重启后 `InProgress` 任务可续跑；状态更新冲突重试。

---

## 2. 设计说明

### 2.1 与开源 Velero 的关系

| 类别 | 内容 |
| --- | --- |
| 直接复用（本 fork 即 Velero 仓库，主模块 `github.com/velero-io/velero`） | 仓库自带的 `pkg/apis/velero/v1` 的 `Backup` / `Restore` / `BackupStorageLocation` 类型与常量；`velero-mc/deploy/crds/` 下的上游 CRD（`backups.velero.io`、`restores.velero.io`、`backupstoragelocations.velero.io`）；`metadata/version`（`1.1.0`）、`resources/...` 归档结构、`velero-backup.json` / `<name>.tar.gz` / `<name>-logs.gz` 存储布局；内置资源修正逻辑参考 Velero restore actions 实现 |
| 新实现（master 侧控制器） | 从 kubeconfig 构建远程客户端（支持 context 选择）、资源发现与采集、流式归档、S3 对象存储、按集群分目录、恢复引擎（过滤/排序/重试/命名空间映射）、控制器与状态机 |
| 不包含的 Velero 能力 | 插件体系（BackupItemAction / RestoreItemAction 容器插件）、restic/kopia 文件级备份、VolumeSnapshot 数据面、Backup Hooks、Resource Modifiers、Schedule、TTL 自动删除、DeleteBackupRequest、多副本 leader election（见 [第 7 节](#7-限制与后续规划)） |

**为什么不在每个 sub cluster 部署原生 Velero？** 原生 Velero server 绑定本集群 API 与 CRD，多集群需要每个集群各装一套并各自维护 BSL、凭证和插件，还需要在子集群部署 node-agent 才能处理卷。velero-mc 把所有备份集中到 master 和同一个 S3 bucket，为每个子集群强制排除 PVC/PV，正好匹配“master 集中管理 + 无卷备份”的场景。

### 2.2 总体架构

```mermaid
flowchart LR
  subgraph Master["Master 集群 (namespace: velero)"]
    MC["ManagedCluster CR"]
    B["Backup/Restore CR (mc.velero.io/v1alpha1, spec.cluster)"]
    B2["Backup/Restore CR (velero.io/v1 + 注解, 兼容)"]
    BSL["BackupStorageLocation CR"]
    K["velero-mc controller"]
    SEC["Secrets: kubeconfig / S3 凭证"]
    MC --> K
    B --> K
    B2 --> K
    BSL --> K
    SEC -.-> K
  end

  K -- "kubeconfig(+context): discovery + dynamic" --> S1["Sub Cluster prod-a"]
  K -- "同一份 kubeconfig 的其他 context" --> S2["Sub Cluster prod-b"]
  K -- "Put/Get (S3 API)" --> S3[("S3 Bucket k8s-backups")]

  S3 --- D1["velero/clusters/prod-a/backups/<name>/..."]
  S3 --- D2["velero/clusters/prod-b/backups/<name>/..."]
```

**master 侧对象**

| 对象 | 作用 |
| --- | --- |
| `ManagedCluster`（`mc.velero.io/v1alpha1`） | 注册一个子集群：kubeconfig Secret 引用、可选 context、默认 BSL、目录前缀、额外排除资源、暂停开关 |
| `Secret`（kubeconfig 凭证） | 保存子集群 kubeconfig；多个 `ManagedCluster` 可共用同一个 Secret/key |
| `Secret`（S3 凭证）+ `BackupStorageLocation` | S3 连接信息与公共基础前缀，所有子集群共用 |
| `Backup` / `Restore`（`mc.velero.io/v1alpha1`） | 原生 CRD 备份/恢复请求；`spec.cluster` 关联目标 `ManagedCluster`，`spec.storagePrefix` 可选覆盖目录 |
| `Backup` / `Restore`（`velero.io/v1`，兼容） | 复用 Velero 原生资源；通过注解 `mc.velero.io/cluster`（及 `storage-prefix` / `storage-location`）关联目标 `ManagedCluster` |

**控制器内部**

- 5 个动态 informer（`ManagedCluster`、`velero.io` 的 `Backup`/`Restore`、`mc.velero.io` 的 `Backup`/`Restore`，均按控制器命名空间过滤）+ 5 个 workqueue。
- `mc.velero.io` 的 `Backup` / `Restore` 全部入队（目标集群在 `spec.cluster`）；`velero.io` 的 `Backup` / `Restore` 只有在带 `mc.velero.io/cluster` 注解时才入队；`ManagedCluster` 变化及周期性健康检查（`--cluster-check-interval`，默认 60s）会入 cluster 队列。
- 每个队列由 `--workers`（默认 2）个 worker 并发消费；对终态对象直接跳过，对 `InProgress` 对象在重启后续跑。
- 状态只由控制器写回：`mc.velero.io` 对象通过 status 子资源（`UpdateStatus` + `RetryOnConflict`）写入；`velero.io` 对象因上游 CRD 未开启 status 子资源（`subresources: {}`），改为整体 `Update` 主资源来写入 `status`（与 Velero 自身做法一致，避免真实 apiserver 上 `.../status` 返回 404；整对象更新也能精确替换 status，不会残留旧字段）。

### 2.3 核心设计决策

#### 2.3.1 关联集群：原生 CRD 资源（`spec.cluster`），兼容 Velero 注解

- **原生 CRD 资源（推荐）**：新增 `mc.velero.io/v1alpha1` 的 `Backup` / `Restore` CRD，在 `spec` 中提供强类型字段：
  - `spec.cluster`（必填）：目标 `ManagedCluster` 名称（控制器命名空间内），由 CRD schema 强制必填，并作为 `kubectl` 打印列（`Cluster`）显示；
  - `spec.storagePrefix`（可选）：仅本次请求覆盖集群目录（跨集群恢复时指向源集群目录）；
  - 内嵌 Velero 的 `BackupSpec` / `RestoreSpec`（`json:",inline"`）：`ttl`、`includedNamespaces`、`storageLocation`、`namespaceMapping`、`existingResourcePolicy` 等字段名与语义与 Velero 完全一致；`status` 与 `velero.io/v1` 的 `BackupStatus` / `RestoreStatus` 同构。
- **兼容 Velero 原生资源**：`velero.io/v1` 的 `Backup` / `Restore` + 注解 `mc.velero.io/cluster`（以及 `mc.velero.io/storage-prefix`、`mc.velero.io/storage-location`）继续被支持，现有 YAML 与 `velero` CLI 写法无需任何改动；两种写法可以共存于同一命名空间，甚至同名（两套 informer、队列与状态写回互相独立）。
- **不改上游 CRD**：`velero.io/v1` 的 CRD schema 保持上游原样，升级 Velero 时不会产生 schema 冲突；`mc.velero.io` 的 CRD 由 velero-mc 自己维护（`velero-mc/deploy/crds/mc.velero.io_*.yaml`）。
- **归档格式不变**：无论用哪种 API，写入 S3 的 `velero-backup.json` 始终是 `velero.io/v1` Backup 对象（`mc.velero.io` 的 Backup 会被转换为等价的 Velero Backup，并在注解中补上 `mc.velero.io/cluster` 以便追溯），存储布局与 Velero 工具兼容。
- **便于过滤与共存**：`velero.io/v1` 的 Backup/Restore 只有带 `mc.velero.io/cluster` 注解时才入队；`mc.velero.io` 的资源全部由控制器管理。
- **不受 label 值长度限制**：`ManagedCluster` 名称是 DNS subdomain（最长 253 字符），label 值最长 63 字符，不适合作为关联键；`spec.cluster` 是普通字符串字段，无此限制。

职责划分：

| 位置 | 描述 |
| --- | --- |
| `mc.velero.io/v1alpha1` Backup/Restore 的 `spec.cluster` | 在**哪个子集群**执行（控制器命名空间下 `ManagedCluster` 的 `metadata.name`） |
| `mc.velero.io/v1alpha1` Backup/Restore 的 `spec.storagePrefix` | 可选的单次目录前缀覆盖（跨集群恢复时指向源集群目录） |
| `mc.velero.io/v1alpha1` Backup 的 `spec.storageLocation`（内嵌自 Velero `BackupSpec`） | 可选的单次 BSL 选择 |
| 其余 `spec` 字段（内嵌 Velero `BackupSpec` / `RestoreSpec`） | 备份/恢复**什么、怎么处理** |
| 兼容写法：`velero.io/v1` + 注解 `mc.velero.io/cluster` / `storage-prefix` / `storage-location` | 与上面等价的 Velero 原生资源写法 |

原生 CRD 写法：

```yaml
apiVersion: mc.velero.io/v1alpha1
kind: Backup
metadata:
  name: prod-a-daily-20261220
  namespace: velero
spec:
  cluster: prod-a
  ttl: 168h0m0s
```

兼容写法（效果相同）：

```yaml
apiVersion: velero.io/v1
kind: Backup
metadata:
  name: prod-a-daily-20261220
  namespace: velero
  annotations:
    mc.velero.io/cluster: prod-a
spec:
  ttl: 168h0m0s
```

方案对比：

| 方案 | 结论 |
| --- | --- |
| 修改 Velero `Backup`/`Restore` CRD，在 `spec` 中加 `clusterName` | 需长期维护 fork 的 schema 补丁，与上游类型/CRD 分叉，升级易冲突 |
| **新增 `mc.velero.io/v1alpha1` `Backup` / `Restore` CRD（当前方案）** | 关联关系进入 CRD 类型系统（`spec.cluster` 必填、打印列、schema 校验）；同时保留 `velero.io/v1` + 注解兼容，既有 YAML 与 `velero` CLI 写法不受影响；代价是新增两个 CRD 需随部署安装 |
| 用 label 关联 | 值长度受限（63），且 label 用于选择/分组而非承载执行归属关系 |
| 只用注解（旧方案） | 无 CRD 级类型校验，集群名写错只能在 reconcile 时发现并标记 `FailedValidation`；关联关系也无法被 `kubectl` 直接展示/校验 |

#### 2.3.2 多子集群与共用 kubeconfig

- **数量**：无硬编码上限；每个子集群一个 `ManagedCluster`，新加子集群只需创建/更新对象，无需重启控制器。
- **两种组织方式**：
  1. 每个子集群使用独立的 kubeconfig Secret/key；
  2. 一份 kubeconfig 中包含多个 `clusters` / `users` / `contexts`，所有 `ManagedCluster` 引用同一个 Secret 的同一个 key，通过 `spec.kubeconfigContext` 选择 context。省略时使用 kubeconfig 的 `current-context`；context 不存在时该 `ManagedCluster` 变为 `Unreachable`，`status.message` 指出缺失的 context。
- 多个 `ManagedCluster` 也可以指向同一 Secret 的同一 context（视为同一物理集群的不同备份策略/目录），同样支持。
- **并发**：`--workers`（默认 2）为每类队列的并发 worker 数；子集群较多或需要同时执行多个备份/恢复时调大即可。

#### 2.3.3 S3 共用与前缀模型（为什么 ManagedCluster 里没有 S3 连接字段）

- **可以共用 S3**：S3 连接信息（bucket、endpoint、region、凭证、公共基础目录）统一配置在 Velero `BackupStorageLocation`（BSL）上；多个 `ManagedCluster` 只要 `spec.storageLocation` 指向同一个 BSL，就共用同一个 S3 bucket 和同一份凭证。
- **前缀分两层**：
  - BSL 的 `spec.objectStorage.prefix`：所有共用该 BSL 的集群的**公共基础前缀**（如 `velero`）。
  - `ManagedCluster.spec.storagePrefix`：**该集群的前缀配置**（相对 BSL prefix 的目录），默认 `clusters/<ManagedCluster 名称>`；即使不填，默认值也保证共用 BSL 的集群互不覆盖。
  - 有效前缀：`有效前缀 = <bsl.spec.objectStorage.prefix> / <clusterPrefix>`；`clusterPrefix` 优先级：Backup/Restore 的 `spec.storagePrefix`（`mc.velero.io` 原生 CRD）或注解 `mc.velero.io/storage-prefix`（`velero.io` 兼容写法）> `ManagedCluster.spec.storagePrefix` > 默认 `clusters/<集群名>`。
- **为什么 `ManagedCluster` 不放 bucket/endpoint/accessKey 字段**：这些属于 Velero BSL 的职责，集中配置一次可供所有子集群复用，也兼容 `Backup.spec.storageLocation` 与 `velero` CLI；`ManagedCluster` 只声明“用哪个 BSL（`storageLocation`）+ 用哪个目录前缀（`storagePrefix`）”。若某集群需要独立 bucket 或凭证，为它单独创建 BSL 并将 `storageLocation` 指向新 BSL 即可。
- 示例：BSL `s3-main`（`bucket: k8s-backups`, `prefix: velero`）+ `ManagedCluster prod-a`（`storageLocation: s3-main`, `storagePrefix: clusters/prod-a`）→ `s3://k8s-backups/velero/clusters/prod-a/backups/<name>/...`；`prod-b` 同理落在 `.../clusters/prod-b/...`。完整规则与例子见 [第 4 节](#4-s3-目录布局与配置规则)。

#### 2.3.4 PVC/PV 强制排除

- **备份侧**：`pkg/multicluster/backup/filters.go` 中 `ForcedExcludedResources` 硬编码 `persistentvolumeclaims` / `persistentvolumes`，在用户 `includedResources` / `excludedResources` 之前判断，任何配置都无法重新包含；同时默认排除 VolumeSnapshot/VolumeSnapshotContent/VolumeSnapshotClass、`csinodes`、`volumeattachments`、`events`、`nodes`、Velero 内部资源等。
- **恢复侧**：`pkg/multicluster/restore/engine.go` 中 `NonRestorableResources` 同样强制跳过 PVC/PV 及上述资源，**即使归档（例如上游 Velero 生成的归档）里包含 PVC/PV 对象也不会创建**。
- **原因**：velero-mc 不包含卷数据面（restic/kopia/CSI 快照），仅恢复 PVC/PV 元数据会得到引用不存在 PV 的“假恢复”；因此彻底排除，卷备份应在子集群侧用独立方案完成。

#### 2.3.5 幂等与容错概要

- 终态（`Completed` / `PartiallyFailed` / `Failed` / `FailedValidation`）不会重复执行；对象级失败计入 `status.errors`（明细在日志），不中断其余资源处理。
- 控制器重启后处于 `InProgress` 的 Backup 会重新执行并覆盖上传；Restore 在默认 `existingResourcePolicy: none` 下跳过已存在对象继续完成，近似幂等。
- Backup 上传顺序为 `<name>.tar.gz` → `<name>-logs.gz` → 最后写入 `velero-backup.json` 作为提交标记；Restore 读取前会校验该标记存在。
- 完整阶段说明见 [5.7 状态机与容错](#57-状态机与容错)。

### 2.4 核心流程

#### 2.4.1 备份流程（`pkg/multicluster/controller/backup.go` → `pkg/multicluster/backup`）

1. 监听到 `mc.velero.io/v1alpha1` 的 `Backup`（`spec.cluster` 指定目标集群）或带 `mc.velero.io/cluster` 注解的 `velero.io/v1` `Backup`；若已是终态则跳过。
2. 校验：Backup 名称合法、`ManagedCluster` 存在且未 paused、解析 BSL 与目录前缀、构建 S3 store、读取 kubeconfig Secret 并构建带 context 的远程客户端。配置类错误直接标记 `FailedValidation`。
3. 状态置为 `InProgress`，写入 `startTimestamp`、`expiration`（`spec.ttl`，默认 30 天）；记录 `FormatVersion=1.1.0`。
4. 直连 sub cluster：`ServerPreferredResources` 发现所有可 `list` 的 API 资源（跳过 subresource 与 metrics 聚合 API）；按命名空间、资源、label 过滤；**强制跳过 PVC/PV** 及默认排除项；跳过带 `velero.io/exclude-from-backup=true` 标签的对象；剥离 `managedFields`。
5. 边采集边流式写入临时 `tar.gz`（`metadata/version` + `resources/<resource.group>/...`）；`status.progress` 记录 `totalItems/itemsBackedUp`。
6. 上传到 S3：`<prefix>/backups/<name>/<name>.tar.gz` → `<name>-logs.gz`（best effort）→ 最后上传 `velero-backup.json`（含最终 status 的 `velero.io/v1` Backup 对象；`mc.velero.io` 请求会转换为等价 Backup 并补上 `mc.velero.io/cluster` 注解）。
7. 更新 `Backup.status` 为 `Completed` 或 `PartiallyFailed`（部分资源 list/序列化失败）；致命错误标记 `Failed`。

#### 2.4.2 恢复流程（`pkg/multicluster/controller/restore.go` → `pkg/multicluster/restore`）

1. 读取 `mc.velero.io/v1alpha1` 的 `Restore`（`spec.cluster` 指定目标集群）或带 `mc.velero.io/cluster` 注解的 `velero.io/v1` `Restore`，解析目标 `ManagedCluster`、BSL、目录前缀（可用 `spec.storagePrefix` / 注解 `mc.velero.io/storage-prefix` 指向其他集群目录，实现跨集群恢复）。
2. 校验 `velero-backup.json` 存在并下载 `<backupName>.tar.gz`。
3. 解析归档：兼容 velero-mc 的无版本路径与上游 Velero 的版本化路径（`resources/<gr>/<version>/...`、`<version>-preferredversion`，自动去重并以 preferred 为准）；校验 `metadata/version` 主版本为 `1.x`。
4. 过滤：强制跳过 PVC/PV 与不可恢复资源；支持 `includedNamespaces` / `excludedNamespaces` / `includedResources` / `excludedResources` / `labelSelector` / `orLabelSelectors` / `namespaceMapping` / `includeClusterResources`。
5. 按依赖优先级创建：CRD（等待 `Established`，默认最多 10s）→ Namespace → StorageClass / ClusterRole 等集群级 → ServiceAccount / Secret / ConfigMap / Role / RoleBinding / Service → Deployment / StatefulSet / DaemonSet / Job / CronJob → Pod 等；目标命名空间不存在时自动创建。
6. 对每个对象做字段清理与内置修正（见 [5.3](#53-restoremcveleroiov1alpha1原生-crd)）。
7. 按 `existingResourcePolicy`（默认 `none` 跳过已存在；`update` 更新已存在并保留 Service clusterIP 等不可变字段）写入子集群；瞬时错误自动重试。
8. 上传恢复日志到 `<prefix>/restores/<restoreName>/restore-<restoreName>-logs.gz`，更新 `Restore.status` 为 `Completed` / `PartiallyFailed` / `Failed`。

---

## 3. 备份与恢复操作

以下操作均在**能访问 master 集群**的 kubeconfig 环境下执行，资源命名空间默认为 `velero`。

### 3.1 构建与部署

以下命令均在 Velero fork 仓库根目录执行（也可以使用 `make -C velero-mc <target>`）：

```bash
# 运行全部测试（无需真实集群）
go test ./pkg/multicluster/... ./cmd/velero-mc/...

# 构建控制器二进制（生成 bin/velero-mc）
go build -o bin/velero-mc ./cmd/velero-mc

# 构建并推送镜像（镜像构建上下文为仓库根目录）
docker build -f velero-mc/Dockerfile --build-arg VERSION=v0.1.0 -t registry.example.com/velero-mc:v0.1.0 .
docker push registry.example.com/velero-mc:v0.1.0

# 安装 CRD + Namespace + RBAC + Deployment
kubectl apply -k velero-mc/deploy

# 使用自己的镜像
kubectl -n velero set image deployment/velero-mc velero-mc=registry.example.com/velero-mc:v0.1.0
kubectl -n velero rollout status deployment/velero-mc
kubectl -n velero get crd | grep -E 'velero.io|mc.velero.io'
```

> **升级注意**：从旧版本升级时必须重新执行 `kubectl apply -k velero-mc/deploy`（或至少 apply `velero-mc/deploy/crds/` 与 `rbac.yaml`），安装新增的 `backups.mc.velero.io` / `restores.mc.velero.io` CRD 并补齐 RBAC；控制器启动时会等待这 5 个 informer 同步，CRD 缺失会直接启动失败。

控制器启动参数：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--namespace` | `velero`（或环境变量 `VELERO_NAMESPACE`） | 控制器监听的 master 命名空间，存放 ManagedCluster / Backup / Restore / BSL / Secret |
| `--workers` | `2` | 备份、恢复、mc 原生备份/恢复、集群健康检查每类队列的并发 worker 数 |
| `--cluster-check-interval` | `60s` | 子集群连通性检查周期 |
| `--resync-period` | `10m` | informer resync 周期 |
| `--log-level` | `info` | `debug` / `info` / `warn` / `error` |
| `--kubeconfig` | 空（优先 in-cluster，其次 `$KUBECONFIG` / `~/.kube/config`） | 本地运行时指定 master kubeconfig |

### 3.2 配置 S3（Secret + BackupStorageLocation）

1. 创建 S3 凭证 Secret（Velero/AWS INI 格式，key 为 `cloud`）：

```ini
[default]
aws_access_key_id = xxx
aws_secret_access_key = yyy
# aws_session_token = zzz   # 可选
```

2. 创建 `BackupStorageLocation`，参考 `velero-mc/examples/00-s3-bsl.yaml`：

```bash
kubectl -n velero apply -f velero-mc/examples/00-s3-bsl.yaml
```

要点：

- bucket 需提前创建；一个 BSL 可被所有子集群共用（共用同一个 S3 bucket 与基础 `prefix`）。
- AWS S3：配置 `region`，不设置 `s3Url`。
- MinIO / Ceph RGW：`config.s3Url: http://minio.velero.svc:9000`，`s3ForcePathStyle: "true"`（对自定义 `s3Url` 默认开启 path-style）。
- 自签证书可用 `objectStorage.caCert`（base64）或 `objectStorage.caCertRef`（Secret 引用）。
- 未配置 `spec.credential` 时，回退读取控制器环境变量 `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN`。

### 3.3 注册子集群（ManagedCluster）

每个子集群对应一个 `ManagedCluster` 对象，注册数量没有上限。kubeconfig 支持两种组织方式。

#### 方式一：每个子集群使用独立的 kubeconfig Secret

```bash
# 创建保存子集群 kubeconfig 的 Secret（与控制器同命名空间）
kubectl -n velero create secret generic kubeconfig-prod-a --from-file=kubeconfig=/path/to/prod-a.kubeconfig

kubectl -n velero apply -f velero-mc/examples/10-managedcluster-prod-a.yaml
kubectl -n velero get managedclusters
# NAME     PHASE   VERSION   STORAGELOCATION   AGE
# prod-a   Ready   v1.31.3   s3-main           10s
```

对应的 `ManagedCluster` 示例：

```yaml
apiVersion: mc.velero.io/v1alpha1
kind: ManagedCluster
metadata:
  name: prod-a
  namespace: velero
spec:
  kubeconfigSecretRef:
    name: kubeconfig-prod-a
    key: kubeconfig
  storageLocation: s3-main
  storagePrefix: clusters/prod-a    # 前缀配置，省略时为 clusters/prod-a
```

#### 方式二：多个子集群共用同一份 kubeconfig（同一 Secret、同一 key）

一份 kubeconfig 中包含多个 `clusters` / `users` / `contexts`，所有 `ManagedCluster` 引用同一个 Secret 的同一个 key，用 `spec.kubeconfigContext` 选择各自的 context：

```yaml
apiVersion: mc.velero.io/v1alpha1
kind: ManagedCluster
metadata:
  name: prod-a
  namespace: velero
spec:
  kubeconfigSecretRef:
    name: kubeconfig-shared   # 多个子集群共用同一个 Secret
    key: kubeconfig
  kubeconfigContext: prod-a    # 留空则使用 kubeconfig 的 current-context
  storageLocation: s3-main    # 同一个 BSL / 同一个 S3
  storagePrefix: clusters/prod-a
---
apiVersion: mc.velero.io/v1alpha1
kind: ManagedCluster
metadata:
  name: prod-b
  namespace: velero
spec:
  kubeconfigSecretRef:
    name: kubeconfig-shared
    key: kubeconfig
  kubeconfigContext: prod-b
  storageLocation: s3-main
  storagePrefix: clusters/prod-b
```

```bash
# 准备一份包含 prod-a / prod-b 两个 cluster/context 的 kubeconfig
kubectl -n velero create secret generic kubeconfig-shared --from-file=kubeconfig=/path/to/all-clusters.kubeconfig
kubectl -n velero apply -f velero-mc/examples/06-shared-kubeconfig.yaml
kubectl -n velero get managedclusters
# NAME     PHASE   VERSION   STORAGELOCATION   AGE
# prod-a   Ready   v1.31.3   s3-main           10s
# prod-b   Ready   v1.32.1   s3-main           10s
```

说明：

- `spec.kubeconfigContext` 省略时使用 kubeconfig 的 `current-context`；context 不存在时该 `ManagedCluster` 为 `Unreachable`，`status.message` 指出缺失的 context。
- 增加更多子集群：在 kubeconfig 中新增一组 `cluster` / `user` / `context`，再新增一个引用该 Secret 的 `ManagedCluster`；无需修改控制器或重启。
- 多个 `ManagedCluster` 也可以指向同一 Secret 的同一 context（逻辑上同一物理集群的不同备份策略/目录），同样支持；备份目录按 `storagePrefix`（默认 `ManagedCluster` 名称）隔离。
- 多个 `ManagedCluster` 也可以共用同一个 `storageLocation`（同一个 S3/BSL），通过 `storagePrefix` 分目录；完整示例见 `velero-mc/examples/06-shared-kubeconfig.yaml`。

检查连通性：

```bash
kubectl -n velero get managedclusters
kubectl -n velero describe managedcluster prod-a
```

`PHASE` 为 `Ready` 表示 kubeconfig（及所选 context）可用且子集群 API 可达；`Unreachable` 时 `status.message` 给出原因（Secret 不存在、kubeconfig 解析失败、context 不存在、API 不可达等）。kubeconfig 需自包含证书/token（若使用 exec 凭证插件，插件二进制需存在于控制器容器内）。

### 3.4 创建备份

**步骤 1：编写 Backup 对象（原生 CRD 写法，推荐）**

`mc.velero.io/v1alpha1` 的 `Backup` 用 `spec.cluster` 指定目标子集群（值为 `ManagedCluster` 名称），其余 `spec` 字段与 Velero `BackupSpec` 完全一致：

```yaml
apiVersion: mc.velero.io/v1alpha1
kind: Backup
metadata:
  name: prod-a-daily-20261220
  namespace: velero
spec:
  cluster: prod-a               # 必填：目标子集群（ManagedCluster 名称）
  # storagePrefix: teams/payments/adhoc  # 可选：仅本次覆盖目录前缀
  # storageLocation: s3-main            # 可选：覆盖该集群默认 BSL
  ttl: 168h0m0s                 # 可选，默认 720h（30 天），仅记录 expiration，不自动删除
  # 可选过滤条件（与 Velero Backup 语义一致）：
  # includedNamespaces: ["default", "app"]
  # excludedNamespaces: ["kube-system"]
  # excludedResources: ["horizontalpodautoscalers"]
  # labelSelector:
  #   matchLabels:
  #     app: web
```

也兼容 Velero 原生资源写法（`velero.io/v1` Backup + 注解 `mc.velero.io/cluster`，可选 `mc.velero.io/storage-prefix` / `mc.velero.io/storage-location`），示例见 `velero-mc/examples/20-backup.yaml`；两种写法效果完全一致、可以共存。

**步骤 2：提交备份**

```bash
kubectl -n velero apply -f velero-mc/examples/21-mc-backup.yaml
# 兼容写法：kubectl -n velero apply -f velero-mc/examples/20-backup.yaml
```

**步骤 3：查看备份状态**

```bash
kubectl -n velero get backups.mc.velero.io -w
kubectl -n velero describe backup.mc.velero.io prod-a-daily-20261220
# 兼容写法：kubectl -n velero get backups.velero.io -w
```

关注的 `status` 字段（两种写法完全一致）：

- `phase`：`InProgress` → `Completed` / `PartiallyFailed` / `Failed` / `FailedValidation`
- `progress.totalItems` / `progress.itemsBackedUp`
- `warnings` / `errors`（计数；明细在日志文件）
- `startTimestamp` / `completionTimestamp` / `expiration` / `formatVersion` / `failureReason` / `validationErrors`

**步骤 4：确认 S3 产物**

备份完成后，目标目录下应有三个对象：

```text
<BSL prefix>/clusters/prod-a/backups/prod-a-daily-20261220/
├── velero-backup.json                         # 最后写入，存在即表示备份完整
├── prod-a-daily-20261220.tar.gz               # metadata/version + resources/...
└── prod-a-daily-20261220-logs.gz              # 备份日志
```

例如 BSL `s3-main` 的 `prefix: velero`：`s3://k8s-backups/velero/clusters/prod-a/backups/prod-a-daily-20261220/`。可以用 `aws s3 ls` / `mc ls` 查看，或下载 `velero-backup.json` 核对 `status.phase`（它始终是 `velero.io/v1` Backup，注解中带有 `mc.velero.io/cluster`）。

**步骤 5：多子集群备份**

- 不同子集群各创建各自的 `Backup`（`spec.cluster` 分别为 `prod-a`、`prod-b`…），默认落到 `clusters/prod-a`、`clusters/prod-b` 等独立目录；即使共用同一个 BSL/S3 也不会互相覆盖。
- 需要并行备份多个集群时，调大 Deployment 的 `--workers`（或 `--workers=N` 参数）。
- 备份失败时：`FailedValidation`（配置问题：`spec.cluster` 为空或 ManagedCluster 不存在/paused、BSL 不存在、kubeconfig Secret/context 错误等）修正后重新创建 Backup；`PartiallyFailed` 表示主流程完成但部分对象失败，查看日志定位；`Failed` 为致命错误（如上传失败）。

### 3.5 恢复备份

**步骤 1：编写 Restore 对象（原生 CRD 写法，推荐）**

```yaml
apiVersion: mc.velero.io/v1alpha1
kind: Restore
metadata:
  name: prod-a-restore-20261220
  namespace: velero
spec:
  cluster: prod-a                     # 必填：恢复目标子集群（ManagedCluster 名称）
  # storagePrefix: clusters/prod-a    # 可选：跨集群恢复时指向备份所在目录（见 3.6）
  backupName: prod-a-daily-20261221   # 必填，对应已有备份名
  existingResourcePolicy: none        # none（默认，跳过已存在）| update（更新已存在）
  # 可选：只恢复部分命名空间/资源，或按标签过滤
  # includedNamespaces: ["app"]
  # excludedNamespaces: ["kube-system"]
  # excludedResources: ["services"]
  # labelSelector:
  #   matchLabels:
  #     app: web
  # 可选：恢复时重命名命名空间
  # namespaceMapping:
  #   app: app-restored
  # 可选：保留备份中的 NodePort（默认清空由目标集群重新分配）
  # preserveNodePorts: false
```

也兼容 Velero 原生资源写法（`velero.io/v1` Restore + 注解 `mc.velero.io/cluster`，可选 `mc.velero.io/storage-prefix` / `mc.velero.io/storage-location`），示例见 `velero-mc/examples/30-restore.yaml`。

**步骤 2：提交恢复**

```bash
kubectl -n velero apply -f velero-mc/examples/31-mc-restore.yaml
# 兼容写法：kubectl -n velero apply -f velero-mc/examples/30-restore.yaml
```

**步骤 3：查看恢复状态**

```bash
kubectl -n velero get restores.mc.velero.io -w
kubectl -n velero describe restore.mc.velero.io prod-a-restore-20261220
# 兼容写法：kubectl -n velero get restores.velero.io -w
```

`status.phase`：`InProgress` → `Completed` / `PartiallyFailed` / `Failed` / `FailedValidation`；`status.progress.totalItems/itemsRestored` 为计划与实际恢复数量；`warnings/errors` 为计数。

**步骤 4：到子集群验证**

用子集群 kubeconfig 检查对象是否恢复（或在 master 上直接看 Restore 状态）：

```bash
kubectl --kubeconfig=/path/to/prod-a.kubeconfig get deploy,svc,cm -A
kubectl --kubeconfig=/path/to/prod-a.kubeconfig get pvc,pv -A   # 恢复完成后不应新增 PVC/PV
```

**步骤 5：恢复日志**

恢复日志上传到 `<prefix>/restores/<restoreName>/restore-<restoreName>-logs.gz`（例如 `velero/clusters/prod-a/restores/prod-a-restore-20261220/restore-prod-a-restore-20261220-logs.gz`），包含每个对象的 restored/skipped/error 明细。

**常用恢复选项**

- `existingResourcePolicy: none`（默认）：目标集群已存在同名对象则跳过，适合幂等重试；`update`：更新已存在对象（Service 会保留原有 clusterIP 等已分配字段），适合覆盖恢复。
- `namespaceMapping`：源命名空间 → 目标命名空间；Namespace 对象自动重命名，目标命名空间不存在时自动创建，RoleBinding/ClusterRoleBinding 的 subjects 命名空间同步重写。
- `includedNamespaces` / `excludedNamespaces` / `includedResources` / `excludedResources` / `labelSelector` / `orLabelSelectors`：只恢复备份中的一部分对象。
- `includeClusterResources`：默认 `true`；设为 `false` 跳过集群级资源（Namespace 对象仍按需恢复/自动创建）。
- `preserveNodePorts`：默认 `false` 清空 NodePort 由目标集群重新分配；设为 `true` 保留原值。

### 3.6 跨集群恢复

用 `prod-a` 的备份恢复到另一个子集群 `prod-b`：

1. 确保 `prod-b` 已注册且 `Phase=Ready`（可通过 `velero-mc/examples/06-shared-kubeconfig.yaml` 用共用 kubeconfig 一次注册 `prod-a`/`prod-b`，也可按 3.3 方式一单独注册）。
2. 创建 `spec.cluster: prod-b` 且 `spec.storagePrefix: clusters/prod-a` 的 Restore（原生 CRD 写法，见 `velero-mc/examples/41-mc-restore-cross-cluster.yaml`）：

```yaml
apiVersion: mc.velero.io/v1alpha1
kind: Restore
metadata:
  name: prod-b-restore-from-prod-a
  namespace: velero
spec:
  cluster: prod-b                # 恢复到 prod-b
  storagePrefix: clusters/prod-a # 从 prod-a 的目录读取备份
  backupName: prod-a-daily-20261220
  namespaceMapping:
    app: app
```

兼容写法（`velero.io/v1` Restore + 注解 `mc.velero.io/cluster: prod-b`、`mc.velero.io/storage-prefix: clusters/prod-a`）见 `velero-mc/examples/40-restore-cross-cluster.yaml`，效果相同。

3. 提交并查看状态：

```bash
kubectl -n velero apply -f velero-mc/examples/41-mc-restore-cross-cluster.yaml
kubectl -n velero get restores.mc.velero.io -w
```

说明：`spec.storagePrefix`（兼容写法为 `mc.velero.io/storage-prefix` 注解）同时决定**读取备份的目录**与**恢复日志写入的目录**（均在同一个 BSL prefix 下）；默认（不设置）读/写目标集群自己的目录 `clusters/<目标集群>/...`。

### 3.7 常见问题排查

| 现象 | 原因与处理 |
| --- | --- |
| `ManagedCluster` 一直 `Unreachable` | 查看 `status.message`：Secret 不存在、kubeconfig 解析失败、`kubeconfigContext` 不存在或子集群 API 不可达；kubeconfig 中的 server 地址需能从控制器 Pod 访问 |
| Backup 立即 `FailedValidation` | `spec.cluster`（兼容写法为注解 `mc.velero.io/cluster`）为空或指向的 `ManagedCluster` 不存在、集群 `paused`、BSL 不存在或不可用、kubeconfig/context 错误；`status.validationErrors` 有具体信息 |
| Restore `Failed` 且提示 `backup ... not found in storage location ... at prefix ...` | 备份名写错，或读取目录不对；同集群恢复确认 `storageLocation`/`storagePrefix` 一致；跨集群恢复设置 `spec.storagePrefix: clusters/<源集群>`（兼容写法为注解 `mc.velero.io/storage-prefix`） |
| Backup/Restore `PartiallyFailed` | 主流程完成但部分资源失败；下载并查看 S3 中对应的 `*-logs.gz` 日志定位具体资源 |
| Restore 后对象没变化 | 默认 `existingResourcePolicy: none` 会跳过已存在对象；需要覆盖请用 `update` 或新的 `namespaceMapping` |
| 备份目录不符合预期 | 检查前缀优先级：请求的 `spec.storagePrefix`（兼容写法为注解 `mc.velero.io/storage-prefix`）> `ManagedCluster.spec.storagePrefix` > 默认 `clusters/<集群名>`；以及 BSL 选择优先级（见 4.2） |

### 3.8 使用 velero-mcctl CLI

`velero-mcctl` 是 velero-mc 的命令行客户端（源码 `cmd/velero-mcctl`、`pkg/multicluster/cli`，镜像内同样包含 `/velero-mcctl`）：

- 默认创建/操作 **`mc.velero.io/v1alpha1` 原生 CRD**（`--cluster` 对应 `spec.cluster`）；
- 加 `--velero-api` 可创建 **`velero.io/v1` + 注解** 的兼容写法；
- `get` / `describe` / `logs` / `delete` 自动兼容两种 API（先查 `mc.velero.io`，再查带注解的 `velero.io`；未带注解的普通 velero.io 对象会被忽略）；
- `logs` 按与控制器相同的 BSL/前缀规则直接从 S3 拉取并解压日志，不依赖 velero server；`delete` 只删 CR，不删 S3 数据。

```bash
# 构建（镜像内为 /velero-mcctl，也可 kubectl exec 到控制器 Pod 里执行）
go build -o bin/velero-mcctl ./cmd/velero-mcctl

# 备份：创建（--wait 等待终态）、查看、详情、日志、删除
velero-mcctl backup create prod-a-daily --cluster prod-a --include-namespaces app --ttl 168h --wait
velero-mcctl backup get
velero-mcctl backup describe prod-a-daily
velero-mcctl backup logs prod-a-daily
velero-mcctl backup delete prod-a-daily --confirm

# 恢复：同集群 / 跨集群（--storage-prefix 指向源集群目录）
velero-mcctl restore create prod-a-restore --cluster prod-a --from-backup prod-a-daily --wait
velero-mcctl restore create prod-b-restore --cluster prod-b --from-backup prod-a-daily \
  --storage-prefix clusters/prod-a --namespace-mappings app:app-restored --existing-resource-policy update --wait
velero-mcctl restore get
velero-mcctl restore logs prod-b-restore

# 兼容写法（velero.io/v1 + mc.velero.io/cluster 注解）
velero-mcctl backup create prod-a-daily --cluster prod-a --velero-api --wait
```

常用参数：`--cluster`（必填）、`--storage-prefix`、`--storage-location`（backup）、`--ttl`、`--include-namespaces` / `--exclude-namespaces`、`--include-resources` / `--exclude-resources`、`--selector k=v,k2=v2`、`--include-cluster-resources[=false]`；restore 另有 `--from-backup`（必填）、`--namespace-mappings src:dst,...`、`--existing-resource-policy none|update`、`--preserve-nodeports`；`--wait` 可用 `--timeout` 限制等待时间。全局参数：`--kubeconfig`、`--context`、`--namespace`（默认 `velero` 或 `$VELERO_NAMESPACE`）。

---

## 4. S3 目录布局与配置规则

### 4.1 有效前缀与对象键布局

```text
有效前缀 effectivePrefix = <bsl.spec.objectStorage.prefix> / <clusterPrefix>
```

- `clusterPrefix` 优先级：`Backup/Restore` 的 `spec.storagePrefix`（`mc.velero.io` 原生 CRD）或注解 `mc.velero.io/storage-prefix`（`velero.io` 兼容写法）> `ManagedCluster.spec.storagePrefix` > 默认 `clusters/<ManagedCluster 名称>`。
- BSL 的 `objectStorage.prefix` 是所有共用该 BSL 的集群的公共基础前缀；`ManagedCluster.spec.storagePrefix` 是每个集群独立的目录前缀。
- 若 BSL 的 `prefix` 本身已经指向该集群目录（等于 `clusterPrefix` 或以 `/<clusterPrefix>` 结尾），不会重复拼接（适用于“每集群一个专用 BSL”）。
- 前缀必须为相对路径，禁止绝对路径、反斜杠、`.`、`..` 段。

对象键布局与 Velero 一致：

```text
<effectivePrefix>/backups/<backupName>/velero-backup.json
<effectivePrefix>/backups/<backupName>/<backupName>.tar.gz
<effectivePrefix>/backups/<backupName>/<backupName>-logs.gz
<effectivePrefix>/restores/<restoreName>/restore-<restoreName>-logs.gz
```

典型目录（BSL `s3-main`: `bucket: k8s-backups`, `prefix: velero`）：

```text
k8s-backups/
└── velero/
    ├── clusters/
    │   ├── prod-a/
    │   │   ├── backups/
    │   │   │   └── prod-a-daily-20261220/
    │   │   │       ├── velero-backup.json
    │   │   │       ├── prod-a-daily-20261220.tar.gz
    │   │   │       └── prod-a-daily-20261220-logs.gz
    │   │   └── restores/
    │   └── prod-b/
    │       └── backups/
    └── teams/
        └── payments/          # 自定义 storagePrefix 的集群
            └── backups/
```

### 4.2 前缀与 BSL 选择优先级

| 项目 | 优先级（从高到低） |
| --- | --- |
| 目录前缀 `clusterPrefix` | Backup/Restore 的 `spec.storagePrefix`（mc 原生 CRD）或注解 `mc.velero.io/storage-prefix`（velero.io 兼容写法）> `ManagedCluster.spec.storagePrefix` > 默认 `clusters/<ManagedCluster 名称>` |
| Backup 使用的 BSL | 注解 `mc.velero.io/storage-location`（仅兼容写法）> `spec.storageLocation`（两种写法均有）> `ManagedCluster.spec.storageLocation` > 命名空间中 `spec.default: true` 的 BSL |
| Restore 使用的 BSL | 注解 `mc.velero.io/storage-location`（仅兼容写法）> `ManagedCluster.spec.storageLocation` > 命名空间中 `spec.default: true` 的 BSL（`RestoreSpec` 本身没有 `storageLocation` 字段） |

### 4.3 配置示例

| 场景 | 配置 | 落盘路径（bucket `k8s-backups`） |
| --- | --- | --- |
| 多集群共用一个 BSL / 同一个 S3（推荐） | BSL `s3-main`: `prefix: velero`；`ManagedCluster prod-a/prod-b` 都设 `storageLocation: s3-main`，`storagePrefix` 分别 `clusters/prod-a` / `clusters/prod-b`（不填也是这两个默认值） | `velero/clusters/prod-a/backups/<name>/...`、`velero/clusters/prod-b/backups/<name>/...` |
| 自定义集群目录 | `ManagedCluster prod-a.spec.storagePrefix: teams/payments` | `velero/teams/payments/backups/<name>/...` |
| 单次 Backup 临时改目录 / 换 BSL | Backup 的 `spec.storagePrefix: teams/payments/adhoc`（兼容写法为注解 `mc.velero.io/storage-prefix`），或 `spec.storageLocation: s3-prod-a` | 由所选 BSL prefix + 覆盖目录决定 |
| 每集群一个专用 BSL | BSL `s3-prod-a`: `prefix: clusters/prod-a`；`ManagedCluster.spec.storageLocation: s3-prod-a` | `clusters/prod-a/backups/<name>/...`（自动去重，不会出现两层 `clusters/prod-a`） |
| 跨集群恢复 | Restore 的 `spec.cluster: prod-b` + `spec.storagePrefix: clusters/prod-a`（兼容写法为注解 `mc.velero.io/cluster` + `mc.velero.io/storage-prefix`） | 读取 `.../clusters/prod-a/backups/<name>/...`，恢复日志写到 `.../clusters/prod-a/restores/<restoreName>/` |

> 多个 `ManagedCluster` 可以共用同一个 BSL（同一个 S3 bucket 与凭证）；S3 连接字段统一在 BSL 上维护，`ManagedCluster` 通过 `spec.storageLocation` 引用 BSL、通过 `spec.storagePrefix` 指定前缀配置。设计原因见 [2.3.3](#233-s3-共用与前缀模型为什么-managedcluster-里没有-s3-连接字段)。

---

## 5. API 参考

### 5.1 ManagedCluster（`mc.velero.io/v1alpha1`）

| 字段 | 必填 | 说明 |
| --- | --- | --- |
| `spec.kubeconfigSecretRef.name` | 是 | 控制器命名空间内存放 kubeconfig 的 Secret 名称 |
| `spec.kubeconfigSecretRef.key` | 否 | Secret 中的 key，默认 `kubeconfig` |
| `spec.kubeconfigContext` | 否 | 从 Secret 的 kubeconfig 中选择 context（多个子集群共用一份多 context kubeconfig 时使用）；为空时使用 `current-context` |
| `spec.storageLocation` | 否 | 该集群默认使用的 `BackupStorageLocation` 名称；为空时使用默认 BSL |
| `spec.storagePrefix` | 否 | **集群前缀配置**：相对 BSL `spec.objectStorage.prefix` 的目录，默认 `clusters/<name>`；多个集群共用同一 BSL 时用于隔离目录 |
| `spec.excludedResources` | 否 | 该集群额外排除的资源（备份和恢复同时生效）；不能用来重新包含 PVC/PV |
| `spec.paused` | 否 | `true` 时拒绝新的备份/恢复，状态标记为 `Paused` |
| `status.phase` | - | `Ready` / `Unreachable` / `Paused` |
| `status.serverVersion` | - | 子集群 Kubernetes GitVersion |
| `status.message` / `status.conditions` / `status.lastCheckedTime` / `status.observedGeneration` | - | 连通性检查详情 |

> 多个 `ManagedCluster` 可以引用同一个 `kubeconfigSecretRef`（同一 Secret 的同一 key）；通过 `kubeconfigContext` 区分不同子集群，或留空共用 `current-context`。`ManagedCluster` 数量无上限。`ManagedCluster` 不包含 bucket/endpoint/凭证等 S3 连接字段——这些统一在 `BackupStorageLocation` 上配置（见 2.3.3）。

### 5.2 Backup（`mc.velero.io/v1alpha1`，原生 CRD）

| 字段 | 必填 | 说明 |
| --- | --- | --- |
| `spec.cluster` | 是 | 目标子集群（`ManagedCluster` 名称，控制器命名空间内）；CRD schema 校验必填 |
| `spec.storagePrefix` | 否 | 仅本次覆盖集群目录前缀（相对 BSL prefix）；默认取 `ManagedCluster.spec.storagePrefix` / `clusters/<cluster>` |
| `spec.ttl` | 否 | 保留时长，用于计算 `status.expiration`，默认 720h（30 天）；**不会自动删除 S3 对象** |
| `spec.storageLocation` | 否 | 选择 BSL（优先级见 4.2） |
| `spec.includedNamespaces` / `spec.excludedNamespaces` | 否 | 命名空间过滤；`includedNamespaces` 为空或含 `*` 表示全部命名空间 |
| `spec.includedResources` / `spec.excludedResources` | 否 | 资源过滤（复数名、单数名、short name、Kind，如 `deployments.apps`、`cm`、`*`）；**PVC/PV 与默认排除项始终跳过** |
| `spec.labelSelector` / `spec.orLabelSelectors` | 否 | 对象标签过滤（二者不能同时设置）；对 Namespace 对象与普通对象分别生效 |
| `spec.includeClusterResources` | 否 | 是否包含集群级资源。不设置时：仅当没有命名空间过滤（未设置 `includedNamespaces` 或为 `*`，且未设置 `excludedNamespaces`）且没有 label 过滤时默认包含；Namespace 对象始终按命名空间范围采集 |

`status` 与 `velero.io/v1` 的 `BackupStatus` 完全同构：`phase`、`progress.totalItems/itemsBackedUp`、`warnings`、`errors`、`startTimestamp`、`completionTimestamp`、`expiration`、`formatVersion`、`failureReason`、`validationErrors`。

未实现（安全忽略）的 `BackupSpec` 字段：`hooks`、`snapshotVolumes`、`volumeSnapshotLocations`、`defaultVolumesToFsBackup`、`defaultVolumesToRestic`、`orderedResources`、`resourcePolicy`、`snapshotMoveData`、`datamover`、`uploaderConfig`、`backupType`、`csiSnapshotTimeout`、`itemOperationTimeout` 等与卷/插件相关的字段。

### 5.3 Restore（`mc.velero.io/v1alpha1`，原生 CRD）

| 字段 | 必填 | 说明 |
| --- | --- | --- |
| `spec.cluster` | 是 | 恢复目标子集群（`ManagedCluster` 名称）；CRD schema 校验必填 |
| `spec.storagePrefix` | 否 | 仅本次覆盖读取备份的目录前缀（相对 BSL prefix），用于跨集群恢复（如 `clusters/prod-a`）；默认取目标集群目录 |
| `spec.backupName` | 是 | 要恢复的备份名（也必须是合法名称，防止路径注入） |
| `spec.includedNamespaces` / `spec.excludedNamespaces` | 否 | 按备份中的原始命名空间过滤 |
| `spec.includedResources` / `spec.excludedResources` | 否 | 资源过滤（按资源复数名或 Kind 匹配）；PVC/PV 与不可恢复资源始终跳过 |
| `spec.namespaceMapping` | 否 | 源命名空间 → 目标命名空间；Namespace 对象自动重命名，目标命名空间不存在时自动创建，RoleBinding/ClusterRoleBinding 的 subjects 命名空间同步重写 |
| `spec.labelSelector` / `spec.orLabelSelectors` | 否 | 按对象标签过滤 |
| `spec.includeClusterResources` | 否 | 默认 `true`；设为 `false` 时跳过集群级资源（Namespace 对象仍按需恢复/创建） |
| `spec.existingResourcePolicy` | 否 | `none`（默认，已存在则跳过）或 `update`（更新已存在对象；Service 保留原 clusterIP 等已分配字段） |
| `spec.preserveNodePorts` | 否 | `true` 时保留备份中的 NodePort，默认清空由目标集群重新分配 |

`status` 与 `velero.io/v1` 的 `RestoreStatus` 完全同构：`phase`、`progress.totalItems/itemsRestored`、`warnings`、`errors`、`startTimestamp`、`completionTimestamp`、`failureReason`、`validationErrors`。

未实现的 `RestoreSpec` 字段：`scheduleName`（请使用 `backupName`）、`restorePVs`（恒不恢复 PV）、`restoreStatus`、`hooks`、`resourceModifier`、`resourcePolicy`、`csiSnapshotTimeout`、`itemOperationTimeout`、`uploaderConfig`、`allowExistingVolumeMismatch` 等。

恢复时对象清理与内置修正（`pkg/multicluster/restore/sanitize.go`，两种 Restore API 通用）：

- **通用**：去掉 `metadata` 中的 `uid`、`resourceVersion`、`generation`、`creationTimestamp`、`deletionTimestamp`、`deletionGracePeriodSeconds`、`ownerReferences`、`managedFields`、`generateName`、`selfLink`、`kubectl.kubernetes.io/last-applied-configuration` 注解，并去掉 `status`。
- **Service**：清空 `clusterIP`、`clusterIPs`、`ipFamilies`、`ipFamilyPolicy`；未开启 `preserveNodePorts` 时清空各端口 `nodePort` 与 `healthCheckNodePort`（`clusterIP: None` 的 Headless Service 保留）。
- **ServiceAccount**：移除 `<name>-token-` 前缀的旧 token Secret 引用。
- **Pod**：清空 `spec.nodeName`、`spec.priority`，移除 `<serviceAccountName>-token-` 的 volume 及对应 volumeMounts。
- **Job**：移除 selector 与 template labels 中的 `controller-uid`、`batch.kubernetes.io/controller-uid`；selector 为空时移除 selector。
- **RoleBinding / ClusterRoleBinding**：subjects 的 namespace 按 `namespaceMapping` 重写。
- **Mutating/ValidatingWebhookConfiguration**（`admissionregistration.k8s.io/v1`）：非法 `sideEffects` 归一化为 `None`。

恢复创建顺序：CustomResourceDefinition（等待 `Established=True`）→ Namespace → StorageClass / PriorityClass / IngressClass / ClusterRole / ClusterRoleBinding / Webhook 配置 → ServiceAccount / Secret / ConfigMap / ResourceQuota / LimitRange / PDB / Role / RoleBinding / Service / NetworkPolicy → Deployment / StatefulSet / DaemonSet / ReplicaSet / Job / CronJob → Pod / HPA / Ingress 等 → 其他资源（同优先级按 group/resource/namespace/name 排序）。

### 5.4 Backup（`velero.io/v1` + 注解，兼容写法）

与 [5.2](#52-backupmcveleroiov1alpha1原生-crd) 等价的 Velero 原生资源写法，`spec` 字段与 5.2 完全相同（直接使用 Velero `BackupSpec`），区别只在如何指定目标集群：

| 注解 | 必填 | 说明 |
| --- | --- | --- |
| `mc.velero.io/cluster` | 是 | 目标子集群（`ManagedCluster` 名称）；没有该注解的 Backup 不会被 velero-mc 处理 |
| `mc.velero.io/storage-location` | 否 | 仅本次覆盖 BSL（优先于 `spec.storageLocation`） |
| `mc.velero.io/storage-prefix` | 否 | 仅本次覆盖目录前缀（相对 BSL prefix） |

### 5.5 Restore（`velero.io/v1` + 注解，兼容写法）

与 [5.3](#53-restoremcveleroiov1alpha1原生-crd) 等价的 Velero 原生资源写法，`spec` 字段与 5.3 完全相同（直接使用 Velero `RestoreSpec`）：

| 注解 | 必填 | 说明 |
| --- | --- | --- |
| `mc.velero.io/cluster` | 是 | 恢复目标子集群（`ManagedCluster` 名称）；没有该注解的 Restore 不会被 velero-mc 处理 |
| `mc.velero.io/storage-location` | 否 | 仅本次覆盖 BSL |
| `mc.velero.io/storage-prefix` | 否 | 仅本次覆盖目录前缀（跨集群恢复时指向备份所在目录） |

### 5.6 强制排除与默认排除的资源

- **强制排除（任何配置都无法绕过，备份与恢复均生效）**：`persistentvolumeclaims`、`persistentvolumes`
- **备份默认排除**：`nodes`、`events`、`events.events.k8s.io`、`backups.velero.io`、`restores.velero.io`、`schedules.velero.io`、`backupstoragelocations.velero.io`、`volumesnapshotlocations.velero.io`、`deletebackuprequests.velero.io`、`downloadrequests.velero.io`、`podvolumebackups.velero.io`、`podvolumerestores.velero.io`、`backuprepositories.velero.io`、`resticrepositories.velero.io`、`serverstatusrequests.velero.io`、`tokenrequests.velero.io`、`csinodes.storage.k8s.io`、`volumeattachments.storage.k8s.io`、`volumesnapshots.snapshot.storage.k8s.io`、`volumesnapshotcontents.snapshot.storage.k8s.io`、`volumesnapshotclasses.snapshot.storage.k8s.io`
- **其他跳过规则**：带 `velero.io/exclude-from-backup: "true"` 标签的对象不备份；`metrics.k8s.io` / `custom.metrics.k8s.io` / `external.metrics.k8s.io` 聚合 API 不采集；没有 `list` 权限的资源类型不会出现在 discovery 中。
- **恢复额外跳过**：`csinodes.storage.k8s.io`、`volumeattachments.storage.k8s.io`、Velero 内部对象等（`pkg/multicluster/restore.NonRestorableResources`）。

### 5.7 状态机与容错

**Backup**：`""/New → InProgress → Completed | PartiallyFailed | Failed | FailedValidation`

| 阶段 | 含义 |
| --- | --- |
| `InProgress` | 已开始采集/上传（重启后会重新执行并覆盖上传） |
| `Completed` | 备份完成且归档已提交（`velero-backup.json` 已上传） |
| `PartiallyFailed` | 归档已提交，但部分对象 list/序列化失败（`status.errors` 计数，明细见 `<name>-logs.gz`） |
| `Failed` | 致命错误（如上传失败、归档失败），`failureReason` 给出原因 |
| `FailedValidation` | 配置校验失败（ManagedCluster 不存在/paused、BSL/kubeconfig/context/目录非法等），`validationErrors` 给出原因 |

**Restore**：`""/New → InProgress → Completed | PartiallyFailed | Failed | FailedValidation`

| 阶段 | 含义 |
| --- | --- |
| `InProgress` | 正在下载/解析/应用（重启后在默认 `none` 策略下跳过已存在对象继续完成） |
| `Completed` | 所有选中对象恢复成功 |
| `PartiallyFailed` | 部分对象恢复失败，其余对象已处理（明细见恢复日志） |
| `Failed` | 致命错误（备份不存在、下载/解析失败等） |
| `FailedValidation` | 配置校验失败（缺 `backupName`、ManagedCluster/BSL/kubeconfig/context 非法等） |

- 终态对象不会被重复执行；需要重试时创建新的 Backup/Restore（或修正配置后重新创建）。
- 状态写入：`mc.velero.io` 用 `UpdateStatus`（`RetryOnConflict`）；`velero.io` 用主资源 `Update`（`RetryOnConflict`）。控制器退出时正在执行的任务保持 `InProgress`，重启后继续。

---

## 6. 本地开发与测试

以下命令在 Velero fork 仓库根目录执行（也可以使用 `make -C velero-mc <target>`）：

```bash
go test ./pkg/multicluster/... ./cmd/velero-mc/... ./cmd/velero-mcctl/...   # 全部测试（无需真实集群 / Docker）
go vet ./pkg/multicluster/... ./cmd/velero-mc/... ./cmd/velero-mcctl/...
go build -o bin/velero-mc ./cmd/velero-mc            # 生成 bin/velero-mc
go build -o bin/velero-mcctl ./cmd/velero-mcctl      # 生成 bin/velero-mcctl
go run ./cmd/velero-mc --kubeconfig=~/.kube/config --namespace=velero --log-level=debug

make -C velero-mc test
make -C velero-mc build
make -C velero-mc docker-build IMAGE=velero-mc:dev
make -C velero-mc run-local KUBECONFIG=~/.kube/config
```

测试覆盖（不依赖真实集群/Docker）：

| 包 | 覆盖内容 |
| --- | --- |
| `pkg/multicluster/cluster` | 多 context kubeconfig 解析：`kubeconfigContext` 选择不同 context（不同 server/token）、空 context 回退 `current-context`、缺失 context / 无 current-context / 空或非法 kubeconfig 报错 |
| `pkg/multicluster/storage` | 前缀校验/防路径穿越、集群目录与对象键布局、AWS INI 凭证解析、BSL → S3 配置（AWS/MinIO/CA/环境变量）、基于 httptest 自包含假 S3 服务（支持 path-style Put/Head/Get 与 aws-chunked 解码）的 Put/Get/Stat 往返与 NotFound 映射 |
| `pkg/multicluster/backup` | 资源匹配器（include/exclude/shortName/group/Kind、PVC/PV 强制排除不可绕过）、label 选择器、归档路径、默认备份归档内容断言（PVC/PV/Event/排除标签不存在、managedFields 剥离、metadata/version）、命名空间+label 过滤、includeClusterResources 默认语义、集群级 `excludedResources`、list 失败降级为部分失败与错误日志 |
| `pkg/multicluster/restore` | 归档解析（版本化路径去重、非法归档/版本拒绝）、PVC/PV 即使存在归档中也不恢复、通用字段清理、Service/SA/Pod/Job/RoleBinding/Webhook 修正、namespaceMapping（含 Namespace 对象重命名、自动建命名空间、subjects 重写）、existingResourcePolicy none/update（Service 保留 clusterIP）、资源/命名空间/label 过滤、CRD 等待 Established 超时 |
| `pkg/multicluster/cli` | `velero-mcctl`：原生/兼容两种 API 的 backup/restore 创建与参数校验、跨 API 的 get/describe/delete、按 BSL/前缀规则从对象存储流式解压 logs、`--wait` 终态轮询与超时/失败原因 |
| `pkg/multicluster/controller` | 端到端 backup(dir-a) → 内存 S3 → 跨集群 restore(dir-b，前缀覆盖)：状态、时间戳、过期时间、目录隔离、velero-backup.json、日志；多个子集群（prod-a/prod-b/prod-c）共用同一份 kubeconfig Secret、按 `kubeconfigContext` 区分并各自备份到独立目录；共用 BSL 与 `storagePrefix` 自定义目录前缀；BSL 选择优先级与每集群目录/覆盖；各类校验失败（缺 ManagedCluster/paused/缺 BSL/缺 kubeconfig/context 不存在/无默认 BSL）；无注解 Backup 忽略；终态不重跑；Restore 校验失败；ManagedCluster 连接状态 Ready/Paused/Unreachable |

目录结构：

```text
cmd/velero-mc/                              控制器入口（Velero 主模块内）
cmd/velero-mcctl/                           命令行客户端入口
pkg/multicluster/apis/mc/v1alpha1/          ManagedCluster 类型与注解常量
pkg/multicluster/cluster/                   kubeconfig（含 context 选择）-> discovery + dynamic 客户端
pkg/multicluster/storage/                   对象键布局、MemoryStore、S3 存储、BSL 解析
pkg/multicluster/backup/                    备份引擎（过滤、采集、归档）
pkg/multicluster/restore/                   恢复引擎（归档解析、资源修正、排序、应用）
pkg/multicluster/controller/                控制器（ManagedCluster/Backup/Restore reconciler）
pkg/multicluster/cli/                       velero-mcctl 命令行实现
pkg/multicluster/logbuf/                    备份/恢复日志收集（上传到 S3）
pkg/multicluster/version/                   版本信息（ldflags 注入）
pkg/multicluster/internal/testutil/         测试用假子集群
velero-mc/README.md                         本文档
velero-mc/Dockerfile                        velero-mc 镜像构建（构建上下文为仓库根）
velero-mc/Makefile                          构建/测试/部署快捷命令
velero-mc/deploy/                           CRD、RBAC、Deployment、kustomization
velero-mc/examples/                         示例 YAML（含 06-shared-kubeconfig.yaml 等）
```

> 与上游 Velero 的关系：所有新增代码都在新目录/新文件中，未改动 Velero 原有 Go 源码与 `go.mod`（`minio-go` 已是 Velero 的间接依赖且版本一致），因此后续 `git rebase`/合并上游 `main` 不会产生冲突。

---

## 7. 限制与后续规划

- **无插件 / 无卷数据面**：不执行 Velero 容器插件、hooks、resource modifiers，不支持 restic/kopia/CSI 数据移动——这也是 PVC/PV 被彻底排除的原因；如需卷备份应在子集群侧使用独立方案。
- **TTL 只记录不回收**：`status.expiration` 仅作元数据，控制器不会自动删除 S3 中的过期备份；可结合 S3 bucket lifecycle 或后续新增 DeleteBackupRequest 控制器实现。
- **单副本运行**：未实现 leader election，Deployment 固定 `replicas: 1`（多副本同时处理同一 Backup 可能导致重复上传）。
- **名字引用不做全局改写**：`namespaceMapping` 只重写对象自身 `metadata.namespace`、Namespace 对象名以及 RoleBinding/ClusterRoleBinding 的 subjects；ConfigMap/Secret 引用、Deployment 引用的 ServiceAccount 名称等保持原名（与 Velero 默认行为一致）。
- **跨集群恢复的 CRD**：恢复 CRD 后会等待 `Established=True`（默认最多 10s）；若 CRD controller 启动较慢，相关 CR 的创建会记录为错误。
- **上游归档兼容性**：可读取上游 Velero 归档中的普通 Kubernetes 资源条目（忽略 plugin 生成的卷数据/辅助文件）；归档遵循 Velero 目录约定，但未实现 `*-resource-list.json.gz`、`*-results.gz` 等辅助文件。
- **kubeconfig 凭证类型**：需自包含（client-certificate-data / token）；exec 类凭证要求控制器容器内存在对应命令。
- **两套 API 并存**：`mc.velero.io/v1alpha1` Backup/Restore（`spec.cluster`）与 `velero.io/v1` Backup/Restore + 注解（兼容）都受支持，能力完全一致；新功能会优先在原生 CRD 上提供。
- **可扩展方向**：把资源变换抽成可注册 action；增加 Schedule 控制器与 TTL GC；增加 Prometheus 指标与 leader election；支持 BSL 状态校验回写；为 `spec.cluster` 增加引用 `ManagedCluster` 的 admission 校验。

---

## 8. 致谢

- Velero（Apache-2.0）：API 类型、CRD、备份格式与恢复行为参考自 `github.com/velero-io/velero`。
- 本项目与 Velero 官方无关，是面向“master 集中管理多集群 + 共用 S3/kubeconfig + 排除 PVC/PV”场景的二次开发实现。

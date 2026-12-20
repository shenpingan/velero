# velero-mc — 基于 Velero 的多集群备份恢复控制器

`velero-mc` 是在开源 Kubernetes 备份工具 **Velero** 基础上做的二次开发（代码已合入本 fork 的 `main`：Go 代码位于 Velero 主模块的 `cmd/velero-mc/` 与 `pkg/multicluster/`，部署与示例位于 `velero-mc/`，复用根目录 Velero 的 `go.mod`，不修改上游已有文件）：在 **master 集群** 部署一个控制器，通过保存在 Secret 中的 **kubeconfig** 管理任意多个 **sub cluster**（子集群，支持多个子集群共用同一份多 context kubeconfig）的备份与恢复；备份统一写入 **S3**，并按集群使用不同目录；子集群的 **PVC / PV 永远不备份、不恢复**。

- 复用 Velero 的 API 类型与 CRD：`velero.io/v1` 的 `Backup`、`Restore`、`BackupStorageLocation`（`velero` CLI 的 YAML 写法可直接使用）
- 复用 Velero 的备份存储布局与归档格式：`backups/<backup>/velero-backup.json`、`<backup>.tar.gz`、`<backup>-logs.gz`、`metadata/version`、`resources/<resource.group>/...`
- 新增唯一 CRD：`mc.velero.io/v1alpha1` `ManagedCluster`，用于在 master 上注册 sub cluster
- 控制器不依赖 master 本地 Velero，也不需要往 sub cluster 安装任何 agent

---

## 1. 需求与实现对照

| 需求 | 实现方式 |
| --- | --- |
| master 通过 kubeconfig 管理 sub cluster 的备份/恢复 | master 上创建 `ManagedCluster`，通过 `spec.kubeconfigSecretRef` 引用保存 kubeconfig 的 Secret；控制器用 client-go `discovery` + `dynamic` 直连 sub cluster 执行备份/恢复（`pkg/multicluster/cluster`） |
| 不备份/恢复 sub cluster 的 PVC/PV | 三层强制：① 备份时 `persistentvolumeclaims` / `persistentvolumes` 硬编码排除，优先级高于 `includedResources`；② 默认排除 `volumesnapshots` 等关联资源；③ 恢复时 `PVC/PV` 永远跳过，即使归档（如上游 Velero 生成的归档）里包含它们也不会创建 |
| master 上可以存到 S3 | 复用 Velero `BackupStorageLocation`（`provider: aws`）描述 bucket、prefix、region、`s3Url`、凭证 Secret；控制器内置基于 minio-go 的 S3 客户端，兼容 AWS S3、MinIO、Ceph RGW 等。**多个 `ManagedCluster` 可以共用同一个 BSL（同一个 S3 bucket/凭证）**，各自通过 `ManagedCluster.spec.storagePrefix`（前缀配置）分目录存放 |
| 不同集群用不同目录，通过 velero backups 配置 | 有效目录 = `<BSL prefix>/<clusterPrefix>`，默认 `clusterPrefix = clusters/<ManagedCluster 名称>`，可在 `ManagedCluster.spec.storagePrefix` 或 Backup/Restore 注解 `mc.velero.io/storage-prefix` 覆盖；Backup 可通过 `spec.storageLocation`（或注解）选择任意 BSL。不同集群即使共用一个 BSL，也会落在不同目录 |
| 备份/恢复 API 兼容 Velero | 直接复用 `velero.io/v1` 的 `Backup` / `Restore` / `BackupStorageLocation` 类型与上游 CRD；用 `mc.velero.io/cluster` 注解指定目标子集群 |
| 支持多个子集群，且可共用同一份 kubeconfig | **子集群数量没有硬编码上限**：每个子集群对应一个 `ManagedCluster` 对象，可注册任意多个；多个 `ManagedCluster` 可以引用同一个 kubeconfig Secret 的**同一个 key**，通过 `spec.kubeconfigContext` 选择 kubeconfig 中不同的 context（省略则使用 `current-context`）。每个子集群默认写入独立目录，互不影响。配置方式见 [4.4](#44-注册-sub-cluster) |

> **子集群数量与并发**：控制器不限制 `ManagedCluster` 数量（仅受 master API Server / 控制器内存等常规资源约束）。所有子集群的备份、恢复、连通性检查分别进入三个工作队列，由 `--workers`（默认 2）控制每类队列的并发 worker 数；子集群较多或需要同时备份多个集群时，调大 Deployment 的 `--workers` 即可。

---

## 2. 架构

```mermaid
flowchart LR
  subgraph Master["Master 集群 (namespace: velero)"]
    MC["ManagedCluster CR"]
    B["Backup CR (velero.io/v1)"]
    R["Restore CR (velero.io/v1)"]
    BSL["BackupStorageLocation CR"]
    K["velero-mc controller"]
    SEC["Secrets: kubeconfig / S3 凭证"]
    MC --> K
    B --> K
    R --> K
    BSL --> K
    SEC -.-> K
  end

  K -- "kubeconfig: discovery + dynamic client" --> S1["Sub Cluster prod-a"]
  K -- "kubeconfig: discovery + dynamic client" --> S2["Sub Cluster prod-b"]
  K -- "Put/Get (S3 API)" --> S3[("S3 Bucket k8s-backups")]

  S3 --- D1["velero/clusters/prod-a/backups/<name>/..."]
  S3 --- D2["velero/clusters/prod-b/backups/<name>/..."]
```

**备份流程（`pkg/multicluster/controller/backup.go` → `pkg/multicluster/backup`）**

1. 监听/读取 master 上带 `mc.velero.io/cluster` 注解的 `Backup`，若已是终态（Completed / PartiallyFailed / Failed / FailedValidation）则跳过。
2. 校验：Backup 名称合法、`ManagedCluster` 存在且未 paused、解析 BSL 与目录前缀、构建 S3 store、读取 kubeconfig Secret。
3. 状态置为 `InProgress`，记录 `startTimestamp`、`expiration`（`spec.ttl`，默认 30 天）。
4. 直连 sub cluster：`ServerPreferredResources` 发现所有可 list 的 API 资源（跳过 subresource、metrics 聚合 API）；按命名空间/资源/label 过滤；**强制跳过 PVC/PV** 以及 `events`、`nodes`、Velero 内部资源、VolumeSnapshot* 等默认项；剥离 `managedFields` 降低体积。
5. 边采集边写入临时 `tar.gz`（Velero 归档布局 + `metadata/version`），条目按资源/命名空间/名称排序，保证归档确定性。
6. 上传：`<prefix>/backups/<name>/<name>.tar.gz` → `<name>-logs.gz`（best effort）→ **最后上传 `velero-backup.json` 作为提交标记**。
7. 更新 `Backup.status`：`Completed` / `PartiallyFailed`（单个资源 list/序列化失败计入 errors）、`Progress`、`FormatVersion=1.1.0`；致命错误为 `Failed`，配置类错误为 `FailedValidation`。

**恢复流程（`pkg/multicluster/controller/restore.go` → `pkg/multicluster/restore`）**

1. 读取带注解的 `Restore`，解析目标 `ManagedCluster`、BSL、备份目录（支持注解 `mc.velero.io/storage-prefix` 指向其他集群目录做跨集群恢复）。
2. 校验 `velero-backup.json` 存在（不存在则失败）并下载 `<backupName>.tar.gz`。
3. 解析归档：兼容 velero-mc 的无版本路径与上游 Velero 的版本化路径（`resources/<gr>/<version>/...`、`<version>-preferredversion`，自动去重并以 preferred 为准），校验 `metadata/version` 主版本为 `1.x`。
4. 过滤：强制跳过 PVC/PV 与不可恢复资源（nodes/events/Velero 内部 CR/CSI 节点对象等）；支持 `includedNamespaces` / `excludedNamespaces` / `includedResources` / `excludedResources` / `labelSelector` / `orLabelSelectors` / `namespaceMapping` / `includeClusterResources`。
5. 按依赖优先级创建：CRD（等待 Established）→ Namespace → StorageClass/ClusterRole 等集群级 → ServiceAccount/Secret/ConfigMap/Role/RoleBinding/Service → Deployment/StatefulSet/DaemonSet/Job/CronJob → Pod 等；目标命名空间不存在时自动创建。
6. 内置与 Velero 等价的资源修正（`pkg/multicluster/restore/sanitize.go`）：清理 UID/resourceVersion/ownerReferences/creationTimestamp/generation/status 等；Service 清空 clusterIP/NodePort/ipFamilies；ServiceAccount 去掉 `*-token-*` Secret；Pod 清空 nodeName/priority 并移除 token volume；Job 移除 `controller-uid` selector/labels；RoleBinding/ClusterRoleBinding subjects 按 namespaceMapping 重写；Webhook `sideEffects` 归一化。
7. 支持 `existingResourcePolicy: none`（默认，已存在则跳过）/ `update`（更新已存在对象，Service 保留原有 clusterIP 等不可变字段）；对 NotFound/Conflict/限流等瞬时错误自动重试。
8. 上传恢复日志到 `<prefix>/restores/<restoreName>/restore-<restoreName>-logs.gz`，更新 `Restore.status`。

---

## 3. 与开源 Velero 的关系（二次开发说明）

| 类别 | 内容 |
| --- | --- |
| 直接复用（本 fork 即 Velero 仓库，主模块 `github.com/velero-io/velero`） | 仓库自带的 `pkg/apis/velero/v1` 的 `Backup` / `Restore` / `BackupStorageLocation` 类型与常量；`velero-mc/deploy/crds/` 下的上游 CRD（`backups.velero.io`、`restores.velero.io`、`backupstoragelocations.velero.io`）；`metadata/version`（`1.1.0`）、`resources/...` 归档结构、`velero-backup.json` / `<name>.tar.gz` / `<name>-logs.gz` 存储布局；内置资源修正逻辑参考 Velero restore actions 实现 |
| 新实现（master 侧控制器） | 从 kubeconfig 构建远程客户端、资源发现与采集、流式归档、S3 对象存储、按集群分目录、恢复引擎（过滤/排序/重试/命名空间映射）、控制器与状态机 |
| 为什么不在 sub cluster 部署原生 Velero | 原生 Velero server 绑定本集群 API 与 CRD，多集群需要每个集群各装一套、各自维护 BSL/凭证/插件；还需在子集群部署 node-agent 才能处理卷。velero-mc 把所有备份集中到 master 和同一个 S3 bucket，并为每个集群强制排除 PVC/PV，正好匹配“master 集中管理 + 无卷备份”的场景 |
| 未包含的 Velero 能力 | 插件体系（BackupItemAction/RestoreItemAction 容器插件）、restic/kopia 文件级备份、VolumeSnapshot 数据面、Backup Hooks、Resource Modifiers、Schedule/自动过期删除、DeleteBackupRequest、多副本 leader election。见 [第 8 节](#8-限制与后续规划) |

---

## 4. 快速开始

### 4.1 构建镜像

以下命令均在 Velero fork 仓库根目录执行（也可以使用 `make -C velero-mc <target>`）：

```bash
go test ./pkg/multicluster/... ./cmd/velero-mc/...      # 运行全部单元/集成测试（无需真实集群）
go build -o bin/velero-mc ./cmd/velero-mc               # 构建控制器二进制
docker build -f velero-mc/Dockerfile --build-arg VERSION=v0.1.0 -t registry.example.com/velero-mc:v0.1.0 .
docker push registry.example.com/velero-mc:v0.1.0
```

### 4.2 在 master 集群部署

```bash
# 安装 4 个 CRD + Namespace + RBAC + Deployment（命名空间默认 velero）
kubectl apply -k velero-mc/deploy

# 将 Deployment 镜像改为 4.1 推送的镜像
kubectl -n velero set image deployment/velero-mc velero-mc=registry.example.com/velero-mc:v0.1.0
kubectl -n velero rollout status deployment/velero-mc

kubectl -n velero get crd | grep -E 'velero.io|mc.velero.io'
```

控制器启动参数：`--namespace`（默认 `velero`）、`--workers`、`--cluster-check-interval`、`--resync-period`、`--log-level`、`--kubeconfig`（本地运行用）。

### 4.3 配置 S3（Velero `BackupStorageLocation`）

```bash
kubectl -n velero apply -f velero-mc/examples/00-s3-bsl.yaml
# 记得把 00-s3-bsl.yaml 里的 ACCESS_KEY_ID / SECRET_ACCESS_KEY 换成真实值
```

凭证 Secret 使用 Velero/AWS 标准 INI 格式（key 为 `cloud`）：

```ini
[default]
aws_access_key_id = xxx
aws_secret_access_key = yyy
# aws_session_token = zzz   # 可选
```

- AWS S3：`region` + 预创建 bucket；不设置 `s3Url`。
- MinIO / Ceph RGW：`config.s3Url: http://minio.velero.svc:9000`，`s3ForcePathStyle: "true"`（默认对自定义 `s3Url` 开启 path-style）。
- 可用 `objectStorage.caCert` 或 `objectStorage.caCertRef` 指定自签 CA。
- 未配置 `spec.credential` 时，回退读取控制器环境变量 `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN`。

### 4.4 注册 sub cluster

每个子集群对应一个 `ManagedCluster` 对象，**注册数量没有上限**。kubeconfig 支持两种组织方式：

**方式一：每个子集群使用独立的 kubeconfig Secret**

```bash
# 在 master 集群创建保存子集群 kubeconfig 的 Secret（与控制器同命名空间）
kubectl -n velero create secret generic kubeconfig-prod-a --from-file=kubeconfig=/path/to/prod-a.kubeconfig

kubectl -n velero apply -f velero-mc/examples/10-managedcluster-prod-a.yaml
kubectl -n velero get managedclusters
# NAME     PHASE   VERSION   STORAGELOCATION   AGE
# prod-a   Ready   v1.31.3   s3-main           10s
```

**方式二：多个子集群共用同一份 kubeconfig（同一 Secret、同一 key）**

一份 kubeconfig 里可以包含多个 `clusters` / `users` / `contexts`，所有 `ManagedCluster` 引用同一个 Secret 的同一个 key，用 `spec.kubeconfigContext` 选择各自的 context：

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
  kubeconfigContext: prod-a    # 选择 kubeconfig 中的 context；留空则用 current-context
  storageLocation: s3-main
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
```

```bash
# 导出一份包含 prod-a / prod-b 两个 cluster/context 的 kubeconfig
kubectl -n velero create secret generic kubeconfig-shared --from-file=kubeconfig=/path/to/all-clusters.kubeconfig
kubectl -n velero apply -f velero-mc/examples/06-shared-kubeconfig.yaml
kubectl -n velero get managedclusters
# NAME     PHASE   VERSION   STORAGELOCATION   AGE
# prod-a   Ready   v1.31.3   s3-main           10s
# prod-b   Ready   v1.32.1   s3-main           10s
```

- `spec.kubeconfigContext` 省略时使用 kubeconfig 的 `current-context`；若 context 在 kubeconfig 中不存在，该 `ManagedCluster` 会进入 `Unreachable`，`status.message` 会指出缺失的 context。
- 增加更多子集群：在 kubeconfig 中再加一组 `cluster` / `user` / `context`，然后新增一个引用该 Secret 的 `ManagedCluster` 即可，无需改动控制器或重启。
- 多个 `ManagedCluster` 也可以指向同一 Secret 的同一 context（逻辑上视为同一个物理集群的不同备份策略/目录），同样支持；备份目录按 `ManagedCluster` 名称隔离。
- 每个子集群的备份仍写入各自目录：`<BSL prefix>/clusters/<ManagedCluster 名称>/...`，互不干扰。
- 完整示例见 `velero-mc/examples/06-shared-kubeconfig.yaml`。

`PHASE` 为 `Ready` 表示 kubeconfig（及所选 context）可用且子集群 API 可达；`Unreachable` 时 `status.message` 会给出具体原因（Secret 不存在、kubeconfig 解析失败、context 不存在、API 不可达等）。kubeconfig 需包含内嵌证书/token（若使用 exec 凭证插件，插件二进制需存在于控制器容器内）。

### 4.5 创建备份

```bash
kubectl -n velero apply -f velero-mc/examples/20-backup.yaml
kubectl -n velero get backups.velero.io -w
kubectl -n velero describe backup.velero.io prod-a-daily-20261220
```

备份完成后 S3 中会有：

```text
k8s-backups/
└── velero/
    └── clusters/
        ├── prod-a/
        │   └── backups/
        │       └── prod-a-daily-20261220/
        │           ├── velero-backup.json        # 最后写入，存在即表示备份完整
        │           ├── prod-a-daily-20261220.tar.gz
        │           └── prod-a-daily-20261220-logs.gz
        ├── prod-b/
        │   └── backups/
        │       └── ...
        └── prod-c/          # 更多子集群同理，按 ManagedCluster 名称分目录
            └── ...
```

### 4.6 恢复

```bash
kubectl -n velero apply -f velero-mc/examples/30-restore.yaml
kubectl -n velero get restores.velero.io -w
kubectl -n velero describe restore.velero.io prod-a-restore-20261220
```

跨集群恢复（用 prod-a 的备份恢复到 prod-b）见 `velero-mc/examples/40-restore-cross-cluster.yaml`：目标 `Restore` 的注解 `mc.velero.io/cluster: prod-b` 指定写入子集群，`mc.velero.io/storage-prefix: clusters/prod-a` 指定从 prod-a 的目录读取备份；恢复日志写入读取备份所用的目录 `.../clusters/prod-a/restores/<restoreName>/`。

---

## 5. 目录布局与配置规则

> **FAQ：多个 ManagedCluster 可以共用一个 S3 吗？前缀配置在哪？**
>
> - **可以共用一个 S3，甚至共用一个 `BackupStorageLocation`。** S3 连接信息（bucket、endpoint、region、凭证、基础目录）配置在 Velero 的 `BackupStorageLocation`（BSL）上；多个 `ManagedCluster` 只要 `spec.storageLocation` 指向同一个 BSL（如 `s3-main`），就共用同一个 bucket，且凭证只需维护一份。
> - **前缀配置是 `ManagedCluster.spec.storagePrefix`**：它是相对 BSL `spec.objectStorage.prefix` 的目录，默认 `clusters/<ManagedCluster 名称>`。BSL 的 `objectStorage.prefix` 是所有集群共用的**基础前缀**，`ManagedCluster.spec.storagePrefix` 是该集群自己的**目录前缀**，两者拼接成有效前缀：`有效前缀 = <BSL prefix>/<storagePrefix>`。即使不写 `storagePrefix`，默认的 `clusters/<集群名>` 也会保证共用同一 BSL 的集群互不覆盖。
> - **为什么 `ManagedCluster` 里没有 bucket / endpoint / accessKey / prefix 等 S3 字段？** 因为 bucket、endpoint、凭证等属于 Velero `BackupStorageLocation` 的职责（原生 Velero API，可被所有子集群复用，也兼容 `velero backup` 的 `spec.storageLocation` 选择）；`ManagedCluster` 只声明“用哪个 BSL（`storageLocation`）+ 用哪个目录前缀（`storagePrefix`）”，无需在每个子集群上重复配置 S3 连接和密钥。若某个集群确实需要独立 bucket 或独立凭证，可为它单独创建 BSL，并把该集群的 `storageLocation` 指向新 BSL。
> - 例：BSL `s3-main`（`bucket: k8s-backups`, `prefix: velero`）+ `ManagedCluster prod-a`（`storageLocation: s3-main`, `storagePrefix: clusters/prod-a`）→ `s3://k8s-backups/velero/clusters/prod-a/backups/<name>/...`；`prod-b`（`storagePrefix: clusters/prod-b`）→ `s3://k8s-backups/velero/clusters/prod-b/backups/<name>/...`。二者共用同一个 BSL/S3，目录互不干扰。

### 5.1 有效前缀计算

```text
effectivePrefix = <bsl.spec.objectStorage.prefix> / <clusterPrefix>
```

- `clusterPrefix` 前缀配置优先级：`Backup/Restore` 注解 `mc.velero.io/storage-prefix` > `ManagedCluster.spec.storagePrefix` > 默认 `clusters/<ManagedCluster 名称>`。
- `bsl.spec.objectStorage.prefix` 为所有共用该 BSL 的集群提供公共基础前缀；`ManagedCluster.spec.storagePrefix` 为每个集群提供独立目录前缀。
- 若 BSL 的 `prefix` 本身已经指向该集群目录（等于 `clusterPrefix` 或以 `/<clusterPrefix>` 结尾），不会重复拼接（适用于“每集群一个专用 BSL”）。
- 前缀必须为相对路径，禁止绝对路径、反斜杠、`.`、`..` 段。

### 5.2 BSL 选择优先级

- **Backup**：注解 `mc.velero.io/storage-location` > `backup.spec.storageLocation` > `ManagedCluster.spec.storageLocation` > 命名空间中 `spec.default: true` 的 BSL。
- **Restore**：注解 `mc.velero.io/storage-location` > `ManagedCluster.spec.storageLocation` > 默认 BSL（`RestoreSpec` 本身没有 `storageLocation` 字段）。

### 5.3 配置示例

| 场景 | 配置 | 落盘路径（bucket `k8s-backups`） |
| --- | --- | --- |
| 多集群共用一个 BSL / 同一个 S3（推荐） | BSL `s3-main`: `prefix: velero`；`ManagedCluster prod-a/prod-b` 都设 `storageLocation: s3-main`，`storagePrefix` 分别设为 `clusters/prod-a` / `clusters/prod-b`（不填时也是这两个默认值） | `velero/clusters/prod-a/backups/<name>/...`、`velero/clusters/prod-b/backups/<name>/...` |
| 修改集群默认目录 | `ManagedCluster prod-a.spec.storagePrefix: teams/payments` | `velero/teams/payments/backups/<name>/...` |
| 单个 Backup 临时改目录/换 BSL | Backup 注解 `mc.velero.io/storage-prefix: teams/payments/adhoc`，或 `spec.storageLocation: s3-prod-a` | 由所选 BSL prefix + 覆盖目录决定 |
| 每集群一个专用 BSL | BSL `s3-prod-a`: `prefix: clusters/prod-a`；`ManagedCluster.spec.storageLocation: s3-prod-a` | `clusters/prod-a/backups/<name>/...`（自动去重，不会出现两层 `clusters/prod-a`） |
| 跨集群恢复 | Restore 注解 `mc.velero.io/cluster: prod-b` + `mc.velero.io/storage-prefix: clusters/prod-a` | 读取 `.../clusters/prod-a/backups/<name>/...`，日志写到 `.../clusters/prod-a/restores/<restoreName>/` |

对象键布局（与 Velero 一致）：

```text
<effectivePrefix>/backups/<backupName>/velero-backup.json
<effectivePrefix>/backups/<backupName>/<backupName>.tar.gz
<effectivePrefix>/backups/<backupName>/<backupName>-logs.gz
<effectivePrefix>/restores/<restoreName>/restore-<restoreName>-logs.gz
```

---

## 6. API 与配置参考

### 6.1 ManagedCluster（`mc.velero.io/v1alpha1`）

| 字段 | 必填 | 说明 |
| --- | --- | --- |
| `spec.kubeconfigSecretRef.name` | 是 | 控制器命名空间内存放 kubeconfig 的 Secret 名称 |
| `spec.kubeconfigSecretRef.key` | 否 | Secret 中的 key，默认 `kubeconfig` |
| `spec.kubeconfigContext` | 否 | 从 Secret 的 kubeconfig 中选择 context（多个子集群共用同一份 kubeconfig 时使用）；为空时使用 kubeconfig 的 `current-context` |
| `spec.storageLocation` | 否 | 该集群默认使用的 `BackupStorageLocation` 名称；为空时使用默认 BSL |
| `spec.storagePrefix` | 否 | **集群前缀配置**：该子集群相对 BSL `spec.objectStorage.prefix` 的目录，默认 `clusters/<name>`；多个 `ManagedCluster` 共用同一 BSL 时用它对目录进行隔离 |
| `spec.excludedResources` | 否 | 该集群额外排除的资源（对备份和恢复同时生效）；不能用来重新包含 PVC/PV |
| `spec.paused` | 否 | `true` 时拒绝新的备份/恢复并标记 `Paused` |
| `status.phase` | - | `Ready` / `Unreachable` / `Paused` |

> `ManagedCluster` 不包含 bucket / endpoint / 凭证等 S3 连接字段：这些统一配置在 Velero `BackupStorageLocation` 上，多个 `ManagedCluster` 通过 `spec.storageLocation` 复用同一个 BSL（同一个 S3 bucket），通过 `spec.storagePrefix` 区分目录。
| `status.serverVersion` | - | 子集群 Kubernetes GitVersion |
| `status.message` / `status.conditions` / `status.lastCheckedTime` | - | 连通性检查详情 |

> 多个 `ManagedCluster` 可以引用同一个 `kubeconfigSecretRef`（同一个 Secret 的同一个 key）；通过 `kubeconfigContext` 区分不同子集群，或留空共用 `current-context`。`ManagedCluster` 数量无上限。

### 6.2 Backup（`velero.io/v1`，由 velero-mc 执行）

必需注解：`mc.velero.io/cluster: <ManagedCluster 名称>`（没有该注解的 Backup 不会被 velero-mc 处理）。可选注解：`mc.velero.io/storage-location`、`mc.velero.io/storage-prefix`。

支持的 `spec` 字段：

| 字段 | 说明 |
| --- | --- |
| `ttl` | 保留时长，用于计算 `status.expiration`，默认 720h（30 天）；不会自动删除 S3 对象 |
| `storageLocation` | 选择 BSL |
| `includedNamespaces` / `excludedNamespaces` | 命名空间过滤；`includedNamespaces` 为空或含 `*` 表示全部命名空间 |
| `includedResources` / `excludedResources` | 资源过滤（支持复数名、单数名、short name、Kind，如 `deployments.apps`、`cm`）；`*` 表示全部。**PVC/PV 始终被强制排除**；默认排除项（见 6.4）也无法通过 include 重新包含 |
| `labelSelector` / `orLabelSelectors` | 对象标签过滤（二者不能同时设置）；对 Namespace 对象与普通对象分别生效 |
| `includeClusterResources` | 是否包含集群级资源。不设置时：仅当没有命名空间过滤（未设置 `includedNamespaces` 或为 `*`，且未设置 `excludedNamespaces`）且没有 label 过滤时默认包含；Namespace 对象始终按命名空间范围采集 |

未实现的 `BackupSpec` 字段（会被安全忽略）：`hooks`、`snapshotVolumes`、`volumeSnapshotLocations`、`defaultVolumesToFsBackup`、`defaultVolumesToRestic`、`orderedResources`、`resourcePolicy`、`snapshotMoveData`、`datamover`、`uploaderConfig`、`backupType`、`csiSnapshotTimeout`、`itemOperationTimeout` 等与卷/插件相关的字段。

### 6.3 Restore（`velero.io/v1`，由 velero-mc 执行）

必需注解：`mc.velero.io/cluster: <ManagedCluster 名称>`。可选注解：`mc.velero.io/storage-location`、`mc.velero.io/storage-prefix`（跨集群恢复时指向备份所在目录）。

支持的 `spec` 字段：

| 字段 | 说明 |
| --- | --- |
| `backupName` | 必填，要恢复的备份名（也必须是合法名称，防止路径注入） |
| `includedNamespaces` / `excludedNamespaces` | 按备份中的原始命名空间过滤 |
| `includedResources` / `excludedResources` | 资源过滤（按资源复数名或 Kind 匹配）；PVC/PV 与不可恢复资源始终跳过 |
| `namespaceMapping` | 源命名空间 → 目标命名空间；Namespace 对象会被重命名，目标命名空间不存在时自动创建，RoleBinding/ClusterRoleBinding 的 subjects 命名空间同步重写 |
| `labelSelector` / `orLabelSelectors` | 按对象标签过滤 |
| `includeClusterResources` | 默认 `true`；设为 `false` 时跳过集群级资源（Namespace 对象仍按需恢复/创建） |
| `existingResourcePolicy` | `none`（默认，已存在则跳过）或 `update`（更新已存在对象；Service 保留原 clusterIP 等已分配字段） |
| `preserveNodePorts` | `true` 时保留备份中的 NodePort，默认清空由目标集群重新分配 |

未实现的 `RestoreSpec` 字段：`scheduleName`（请使用 `backupName`）、`restorePVs`（恒不恢复 PV）、`restoreStatus`、`hooks`、`resourceModifier`、`resourcePolicy`、`csiSnapshotTimeout`、`itemOperationTimeout`、`uploaderConfig`、`allowExistingVolumeMismatch` 等。

恢复时写入子集群的对象会做如下清理/修正（`pkg/multicluster/restore/sanitize.go`）：

- 通用：去掉 `metadata` 中的 `uid`、`resourceVersion`、`generation`、`creationTimestamp`、`deletionTimestamp`、`deletionGracePeriodSeconds`、`ownerReferences`、`managedFields`、`generateName`、`selfLink`、`kubectl.kubernetes.io/last-applied-configuration` 注解，并去掉 `status`。
- Service：清空 `clusterIP`、`clusterIPs`、`ipFamilies`、`ipFamilyPolicy`；未开启 `preserveNodePorts` 时清空各端口 `nodePort` 与 `healthCheckNodePort`（`clusterIP: None` 的 Headless Service 保留）。
- ServiceAccount：移除 `<name>-token-` 前缀的旧 token Secret 引用。
- Pod：清空 `spec.nodeName`、`spec.priority`，移除 `<serviceAccountName>-token-` 的 volume 及对应 volumeMounts。
- Job：移除 selector 与 template labels 中的 `controller-uid`、`batch.kubernetes.io/controller-uid`；selector 为空时移除 selector。
- RoleBinding / ClusterRoleBinding：subjects 的 namespace 按 `namespaceMapping` 重写。
- Mutating/ValidatingWebhookConfiguration（`admissionregistration.k8s.io/v1`）：非法 `sideEffects` 归一化为 `None`。

### 6.4 强制排除与默认排除的资源

- **强制（任何配置都无法绕过，备份与恢复均生效）**：`persistentvolumeclaims`、`persistentvolumes`
- **默认排除（备份）**：`nodes`、`events`、`events.events.k8s.io`、`backups.velero.io`、`restores.velero.io`、`schedules.velero.io`、`backupstoragelocations.velero.io`、`volumesnapshotlocations.velero.io`、`deletebackuprequests.velero.io`、`downloadrequests.velero.io`、`podvolumebackups.velero.io`、`podvolumerestores.velero.io`、`backuprepositories.velero.io`、`resticrepositories.velero.io`、`serverstatusrequests.velero.io`、`tokenrequests.velero.io`、`csinodes.storage.k8s.io`、`volumeattachments.storage.k8s.io`、`volumesnapshots.snapshot.storage.k8s.io`、`volumesnapshotcontents.snapshot.storage.k8s.io`、`volumesnapshotclasses.snapshot.storage.k8s.io`
- **默认跳过其他行为**：带 `velero.io/exclude-from-backup: "true"` 标签的对象不备份；`metrics.k8s.io` / `custom.metrics.k8s.io` / `external.metrics.k8s.io` 聚合 API 不采集；没有 `list` 权限的资源类型不会出现在 discovery 中。
- **恢复时额外不可恢复**：除以上资源外还会跳过 `csinodes`、`volumeattachments`、Velero 仓库对象等（`pkg/multicluster/restore.NonRestorableResources`）。

### 6.5 状态机与容错

- **Backup**：`""/New → InProgress → Completed | PartiallyFailed | Failed | FailedValidation`。`PartiallyFailed` 表示备份已产出并上传，但部分对象 list/序列化失败（详情计数在 `status.warnings/errors`，明细在 `<name>-logs.gz`）；`Failed` 为致命错误（上传失败、归档失败等），`FailedValidation` 为配置错误（ManagedCluster/BSL/kubeconfig/目录非法等）。
- **Restore**：`""/New → InProgress → Completed | PartiallyFailed | Failed | FailedValidation`；对象级失败计入 `errors` 并继续恢复其他对象。
- 终态对象不会被重复执行。控制器重启后，处于 `InProgress` 的 Backup/Restore 会被重新处理：Backup 覆盖重传，Restore 在默认 `existingResourcePolicy: none` 下跳过已创建对象继续完成（近似幂等）。若控制器在启动新任务前收到退出信号，任务保持 `InProgress` 等待重启恢复。
- 状态更新使用 `RetryOnConflict`；所有阶段都会刷新 `startTimestamp` / `completionTimestamp` / `progress`。

---

## 7. 本地开发与测试

```bash
# 在 Velero fork 仓库根目录执行
go test ./pkg/multicluster/... ./cmd/velero-mc/...   # 全部测试
go vet ./pkg/multicluster/... ./cmd/velero-mc/...
go build -o bin/velero-mc ./cmd/velero-mc            # 生成 bin/velero-mc
go run ./cmd/velero-mc --kubeconfig=~/.kube/config --namespace=velero --log-level=debug

# 或者使用封装好的 Makefile
make -C velero-mc test
make -C velero-mc build
make -C velero-mc run-local KUBECONFIG=~/.kube/config
```

测试覆盖（不依赖真实集群/Docker）：

| 包 | 覆盖内容 |
| --- | --- |
| `pkg/multicluster/cluster` | 多 context kubeconfig 解析：`kubeconfigContext` 选择不同 context（不同 server/token）、空 context 回退 `current-context`、缺失 context / 无 current-context / 空或非法 kubeconfig 报错 |
| `pkg/multicluster/storage` | 前缀校验/防路径穿越、集群目录与对象键布局、AWS INI 凭证解析、BSL → S3 配置（AWS/MinIO/CA/环境变量）、基于 gofakes3 假 S3 服务的真实 Put/Get/Stat 往返与 NotFound 映射 |
| `pkg/multicluster/backup` | 资源匹配器（include/exclude/shortName/group/Kind、PVC/PV 强制排除不可绕过）、label 选择器、归档路径、默认备份归档内容断言（PVC/PV/Event/排除标签不存在、managedFields 剥离、metadata/version）、命名空间+label 过滤、includeClusterResources 默认语义、集群级 `excludedResources`、list 失败降级为部分失败与错误日志 |
| `pkg/multicluster/restore` | 归档解析（版本化路径去重、非法归档/版本拒绝）、PVC/PV 即使存在归档中也不恢复、通用字段清理、Service/SA/Pod/Job/RoleBinding/Webhook 修正、namespaceMapping（含 Namespace 对象重命名、自动建命名空间、subjects 重写）、existingResourcePolicy none/update（Service 保留 clusterIP）、资源/命名空间/label 过滤、CRD 等待 Established 超时 |
| `pkg/multicluster/controller` | 端到端 backup(dir-a) → 内存 S3 → 跨集群 restore(dir-b，前缀覆盖)：状态、时间戳、过期时间、目录隔离、velero-backup.json、日志；**多个子集群（prod-a/prod-b/prod-c）共用同一份 kubeconfig Secret、按 `kubeconfigContext` 区分并各自备份到独立目录**；BSL 共用与 `storagePrefix` 自定义目录前缀；BSL 选择优先级与每集群目录/覆盖；各类校验失败（缺 ManagedCluster/paused/缺 BSL/缺 kubeconfig/无默认 BSL/context 不存在）；无注解 Backup 忽略；终态不重跑；Restore 校验失败；ManagedCluster 连接状态 Ready/Paused/Unreachable |

目录结构：

```text
cmd/velero-mc/                              控制器入口（Velero 主模块内）
pkg/multicluster/apis/mc/v1alpha1/          ManagedCluster 类型与注解常量
pkg/multicluster/cluster/                   kubeconfig -> discovery + dynamic 客户端（支持 context 选择）
pkg/multicluster/storage/                   对象键布局、MemoryStore、S3 存储、BSL 解析
pkg/multicluster/backup/                    备份引擎（过滤、采集、归档）
pkg/multicluster/restore/                   恢复引擎（归档解析、资源修正、排序、应用）
pkg/multicluster/controller/                控制器（ManagedCluster/Backup/Restore reconciler）
pkg/multicluster/logbuf/                    备份/恢复日志收集（上传到 S3）
pkg/multicluster/version/                   版本信息（ldflags 注入）
pkg/multicluster/internal/testutil/         测试用假子集群
velero-mc/README.md                         本文档
velero-mc/Dockerfile                        velero-mc 镜像构建（构建上下文为仓库根）
velero-mc/Makefile                          构建/测试/部署快捷命令
velero-mc/deploy/                           CRD、RBAC、Deployment、kustomization
velero-mc/examples/                         示例 YAML（含 06-shared-kubeconfig.yaml 多子集群共用 kubeconfig 示例）
```

> 与上游 Velero 的关系：所有新增代码都在新目录/新文件中，未改动 Velero 原有 Go 源码与 `go.mod`（`minio-go` 已是 Velero 的间接依赖且版本一致），因此后续 `git rebase`/合并上游 `main` 不会产生冲突。

---

## 8. 限制与后续规划

- **无插件/无卷数据面**：不执行 Velero 的容器插件、hooks、resource modifiers，不支持 restic/kopia/CSI 数据移动——这也是 PVC/PV 被彻底排除的原因；如需卷备份应在子集群侧使用独立方案。
- **TTL 只记录不回收**：`status.expiration` 仅作元数据，控制器不会自动删除 S3 中的过期备份；可结合 S3 bucket lifecycle 或后续新增 DeleteBackupRequest 控制器实现。
- **单副本运行**：未实现 leader election，Deployment 固定 `replicas: 1`（多个副本同时处理同一 Backup 可能导致重复上传）。
- **名字引用不做全局改写**：`namespaceMapping` 只重写对象自身的 `metadata.namespace`、Namespace 对象名以及 RoleBinding/ClusterRoleBinding 的 subjects；ConfigMap/Secret 引用、Deployment 里引用的 ServiceAccount 名称等保持原名（与 Velero 默认行为一致，必要时请保持同名对象存在）。
- **跨集群恢复的 CRD**：恢复了 CRD 后会等待 `Established=True`（默认最多 10s）再继续；若 CRD controller 启动较慢，相关 CR 的创建会记录为错误。
- **上游归档兼容性**：可读取上游 Velero 归档中的普通 Kubernetes 资源条目（忽略 plugin 生成的额外文件/卷数据）；velero-mc 写出的归档遵循 Velero 目录约定，但未实现 Velero 的 `*-resource-list.json.gz`、`*-results.gz` 等辅助文件。
- **kubeconfig 凭证类型**：需自包含（client-certificate-data / token），exec 类凭证要求容器内存在对应命令。
- **可扩展方向**：把 `pkg/multicluster/backup` / `pkg/multicluster/restore` 的资源变换抽成可注册 action；增加 Schedule 控制器与 TTL GC；增加指标（Prometheus）与 leader election；支持 BSL 状态校验回写。

---

## 9. 致谢

- Velero（Apache-2.0）：API 类型、CRD、备份格式与恢复行为参考自 `github.com/velero-io/velero` v1.19.0。
- 本项目与 Velero 官方无关，是面向“master 集中管理多集群 + 排除 PVC/PV + S3 分目录”场景的二次开发实现。

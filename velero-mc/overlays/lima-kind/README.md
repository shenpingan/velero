# 在 Lima 中部署 velero-mc 到两个 kind 集群

适用的控制器和 CLI 版本为 `239d39c`，Lima 实例为 `default`，架构为 Linux ARM64。演练默认使用下列环境。

| 位置 | 资源和职责 |
| --- | --- |
| `kind-local-sandbox-1` | master，在 `velero` 中运行控制器和 SeaweedFS 4.17。S3 桶为 `k8s-backups`。 |
| `kind-local-sandbox-2` | ManagedCluster 名为 `sandbox-2`。`mc-access` 保存受限服务账号。`mc-demo` 运行独立的 Nginx 演练应用。 |
| Mac | `velero-mcctl` 只通过 master 提交、查询备份及恢复任务。验收脚本需要另外读取 sandbox-2，校验前后状态。 |

控制器镜像已导入两台节点的 containerd，只有 master 启动控制器。sandbox-2 无 Velero、CRD 或 node-agent。两个 kind 节点需要连接同一 Docker 网络 `kind`，上下文和控制节点名称与 [contexts.sh](contexts.sh) 一致。

## 部署

从 `velero/` 仓库的上一级目录执行以下命令。构建脚本会在该目录下创建 `bin/`。使用部署包时，从解压后的根目录执行相同命令。Lima 需要能通过相同路径读取工作目录。首次部署需有可用的 `standard` StorageClass、kubectl、kind、Docker、Python 3 及 bash。

```bash
D=velero/velero-mc/overlays/lima-kind

# 可选步骤。部署包已包含 Mac ARM64 CLI 和 Linux ARM64 二进制。
# 在完整源码仓库编译时使用 Go 1.27。
# bash "$D/build.sh"

limactl shell default bash "$D/load-images.sh" bin/linux-arm64
limactl shell default bash "$D/deploy.sh"
bash "$D/verify.sh" ./bin/velero-mcctl
```

[镜像脚本](load-images.sh) 使用本地二进制和 Lima 的 CA 文件构建 scratch 镜像 `localhost/velero-mc:239d39c`，不需要私有仓库。两个节点分别执行 `kind load docker-image`。SeaweedFS 使用固定版本和清单摘要，导入时指定 `linux/arm64`，避免多架构索引引用本机没有的层。如果节点或 Docker 尚未缓存镜像，SeaweedFS 和演练应用的 Nginx 需要访问 Docker Hub。

[部署脚本](deploy.sh) 先执行 [bootstrap.sh](bootstrap.sh)，再初始化桶并部署演练应用与 master。可以单独渲染各层。

```bash
kubectl kustomize "$D/member"
kubectl kustomize "$D/demo"
kubectl kustomize "$D/storage"
kubectl kustomize "$D/master"
```

- [member](member/kustomization.yaml) 只在 sandbox-2 部署命名空间、ServiceAccount 和 RBAC。服务账号可以列出命名空间，读取 `kube-system` 和 `mc-demo` 的元数据，在 `mc-demo` 中查询、创建和更新 ConfigMap、Service 和 Deployment。没有读取业务 Secret、删除资源、创建命名空间或操作卷的权限。
- [demo](demo/kustomization.yaml) 只在 sandbox-2 部署演练应用。应用没有对集群外开放端口。
- [storage](storage/kustomization.yaml) 在 master 创建 S3 服务和 2 GiB 的 local-path PVC。S3 接口只通过集群内的 `mc-s3.velero.svc:8333` 访问，内部存储进程监听回环地址。
- [master](master/kustomization.yaml) 复用仓库的 `velero-mc/deploy`、storage、受管集群、BSL 和 [每日计划](master/schedule.yaml)。初始化时分步安装 CRD 和 Secret，因此首次使用请执行部署脚本。凭证不在渲染文件中。

## 备份与恢复

```bash
mcctl() {
  ./bin/velero-mcctl --context=kind-local-sandbox-1 --namespace=velero "$@"
}

mcctl cluster check sandbox-2
mcctl schedule list
mcctl schedule run sandbox-2-daily --wait --timeout 2m
mcctl backup list --schedule sandbox-2-daily
mcctl restore create "check-$(date +%s)" --from-schedule sandbox-2-daily --wait --timeout 2m
mcctl restore list
```

计划按 `Asia/Shanghai` 每天 02:00 运行，TTL 为 168 小时。列表中的 `Z` 表示 UTC。过期自动回收默认关闭，过期后归档会继续占用本地磁盘。默认范围是有 `velero-demo=sandbox-2` 标签的 `mc-demo` 命名空间及演练对象，未纳入 `default` 等业务命名空间。扩展范围时请同时更新成员端 RoleBinding、允许的资源、命名空间标签和计划模板。当前权限要求备份中保留 Namespace 对象，以便在已存在的命名空间里恢复。

修改计划可编辑 `master/schedule.yaml`，再运行 `kubectl --context=kind-local-sandbox-1 apply -f "$D/master/schedule.yaml"`。在 Kubernetes 1.37 上，当前版本的 CLI 执行 `schedule update` 会带上四个未在 Schedule CRD 声明的默认字段。API Server 忽略它们并输出警告，已实测 Cron 修改生效。

## 验收

```bash
# 只读检查。要求已有一次成功的计划备份。
bash "$D/verify.sh" ./bin/velero-mcctl

# 以下为主动恢复演练，只用于这套测试资源。
mcctl schedule run sandbox-2-daily --wait --timeout 2m
bash "$D/verify.sh" ./bin/velero-mcctl --restore-demo
```

[验收脚本](verify.sh) 从存储 Pod 内读取归档并比对 SHA-256，检查资源清单和应用响应。主动演练会先核对备份与现有对象的 UID，再删除 `mc-demo` 中的 `Deployment/mc-web`、`Service/mc-web` 和 `ConfigMap/mc-page`，短暂中断测试应用。从计划恢复时省略目标集群，随后确认三个新 UID、Deployment 就绪和 HTTP 响应一致。若需单独重建演练应用，可执行 `kubectl --context=kind-local-sandbox-2 apply -k "$D/demo"`。

本次实测使用 Kubernetes v1.37.0。临时将该计划调整到每分钟执行，自动生成备份后已恢复每日设置。手动触发和计划触发均成功，4 个对象入档。恢复 `mc-drill-20261223102337` 重建 3 个对象，跳过已存在的命名空间，响应正文为 `restored-by-velero-mc-239d39c`。重启存储 Pod 后，旧归档校验及再次读取通过。向手动备份显式传入 PV/PVC 也不会收录卷资源，临时测试 PVC 已删除。

## 凭证和存储边界

- 脚本仅使用明确的本地上下文。它动态读取 sandbox-2 控制节点的 Docker IP，以节点名校验服务端证书。IP 变化后重新运行 `bootstrap.sh` 更新 master 上的 `mc-sandbox-2` Secret。
- 演练使用单独的长期 ServiceAccount Token，保存在 sandbox-2 的 `mc-access/mc-agentless-token` 和 master 上的 kubeconfig Secret。需要轮换时先删除专用 Token Secret，再运行 `bootstrap.sh` 生成并同步新凭证。S3 凭证首次部署时随机生成并保存在 master 的 `mc-s3-credentials`，重复部署沿用。
- 本地 S3 使用集群内部 HTTP 和单节点存储，适合沙箱演练。PVC 可跨 Pod 重启保留，删除 master 的 kind 节点或 `velero` 命名空间可能导致备份丢失。生产应使用独立的持久对象存储、TLS 和可轮换的最小权限凭证。

# ExecNook Linux 节点部署

本目录把控制面之外的所有节点侧进程装进 systemd：统一的节点 worker（`sandboxd worker`：注册与容量心跳、沙盒初始化与清理、命令执行、文件导入导出）和独立的截止时间 reaper，并提供 `sandboxd doctor` 作为安装前与排障时的自检。节点进程不监听网络端口，只主动访问 PostgreSQL、对象存储、控制面与本机 Docker Engine。

## 文件

| 文件 | 作用 |
| --- | --- |
| `systemd/execnook-doctor.service` | 一次性预检（`sandboxd doctor`），安装后手动运行 |
| `systemd/execnook-worker.service` | 统一节点 worker（`sandboxd worker`），默认启用 |
| `systemd/execnook-import-worker.service` | 旧版拆分布局的导入/导出 worker（`sandboxd import-worker`）；统一 worker 节点上保持停用，仅作对照保留 |
| `systemd/execnook-reaper.service` | 截止时间 reaper（`sandboxd reaper -interval 15s`） |
| `node.env.example` | `/etc/execnook/node.env` 的模板 |

## 前置条件

1. Linux amd64 节点，已安装 Docker Engine，并在 `/etc/docker/daemon.json` 中把 gVisor `runsc` 注册为可用运行时（`runtimes.runsc`）。执行链固定为 Docker Engine + `runsc`，不使用其他运行时。
2. 独立的 XFS 卷以 `prjquota` 挂载到 `/srv/execnook-workspaces`，并已安装 `xfsprogs`（提供 `xfs_quota`）。示例 `/etc/fstab` 条目：

   ```text
   /dev/vdb /srv/execnook-workspaces xfs defaults,prjquota 0 0
   ```

3. 节点状态目录 `/srv/execnook-node-state` 存在，且仅供本节点使用（保存工作区台账、截止记录、日志暂存与恢复日志）。
4. PostgreSQL 已应用 `migrations/` 下的全部迁移，数据库操作员已为本节点创建 worker 记录与节点凭据。`EXECNOOK_NODE_ID` 必须与该 worker ID 一致。
5. 已准备 S3 兼容桶（导入/导出使用），以及一个可达该桶与 PostgreSQL 的账号。
6. 节点本地已构建文件助手镜像 `execnook/sandbox-fs:1`（`import-worker` 通过 Docker 与 `runsc` 启动它）。
7. 节点进程以 root 运行：工作区属主要切换为 65532:65532，`xfs_quota` 项目限额操作需要特权。

## 安装步骤

在仓库根目录执行（构建需要 Go 1.24 或更高版本）：

```sh
# 1. 构建并安装 sandboxd
CGO_ENABLED=0 go build -trimpath -o /usr/local/bin/sandboxd ./cmd/sandboxd
install -m 0755 /usr/local/bin/sandboxd /usr/local/bin/sandboxd

# 2. 构建节点本地的文件助手镜像（与 Dockerfile 中的说明一致）
docker build --platform linux/amd64 -f images/sandbox-fs/Dockerfile -t execnook/sandbox-fs:1 .

# 3. 目录与环境变量文件
install -d -m 0755 /srv/execnook-workspaces /srv/execnook-node-state
install -d -m 0700 /etc/execnook
install -m 0600 deploy/node.env.example /etc/execnook/node.env
# 编辑 /etc/execnook/node.env：至少填写 EXECNOOK_NODE_ID、EXECNOOK_DISK_ID、
# EXECNOOK_CONTROL_PLANE、EXECNOOK_WORKER_TOKEN、EXECNOOK_POSTGRES_DSN 与 EXECNOOK_S3_*

# 4. 安装前自检：必须退出码 0
/usr/local/bin/sandboxd doctor -socket /var/run/docker.sock \
  -workspace-root /srv/execnook-workspaces -state-dir /srv/execnook-node-state

# 5. 安装并启用单元
install -m 0644 deploy/systemd/*.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now execnook-worker.service execnook-reaper.service
# 统一 worker 已在一个进程内领取执行、初始化、清理与文件传输；旧版
# execnook-import-worker.service 在统一 worker 节点上不要启用（二者会重复领取）。
```

## 自检：`sandboxd doctor`

`doctor` 是只读预检，逐项打印 `name status detail`，任一项不是 `ok` 时退出码为 1，并在 stderr 给出失败原因；参数错误退出码为 2。

```sh
sandboxd doctor -socket /var/run/docker.sock \
  -workspace-root /srv/execnook-workspaces -state-dir /srv/execnook-node-state
```

| 参数 | 说明 |
| --- | --- |
| `-socket` | 本机 Docker Engine Unix socket；省略时依次使用 `DOCKER_HOST` 的 Unix 地址、`/var/run/docker.sock` |
| `-timeout` | 每次 Docker Engine 请求超时，默认 `5s` |
| `-workspace-root` | 可选：用真实 `xfs_quota -x -c 'report -p -b -i'` 读取卷的项目配额报告，确认 XFS 卷可用 |
| `-state-dir` | 可选：确认状态目录存在、是目录，并可写入（创建后立即删除一个探针文件） |

检查项：

| 检查 | 含义 | 失败处理 |
| --- | --- | --- |
| `socket` | Unix socket 存在且可连接 | 启动 Docker Engine，授予节点账号 socket 访问权限 |
| `engine` | `GET /info` 返回可解析响应 | 检查 Docker daemon 日志 |
| `os` | 引擎报告 Linux amd64 节点 | 只能部署在 Linux amd64 节点 |
| `runtime` | 已注册 `runsc` 运行时 | 在 `/etc/docker/daemon.json` 注册 `runsc` 后重启 Docker |
| `workspace` | `xfs_quota` 可读出该卷的项目报告（仅传 `-workspace-root` 时） | 以 `prjquota` 挂载 XFS 卷并安装 `xfsprogs` |
| `state` | 状态目录可写（仅传 `-state-dir` 时） | 创建目录并检查权限与属主 |

示例（`systemd` 调用）：

```sh
systemctl start execnook-doctor.service
systemctl status execnook-doctor.service --no-pager
journalctl -u execnook-doctor.service -n 50 --no-pager
```

## 单元与进程

| 单元 | 启动命令 | 说明 |
| --- | --- | --- |
| `execnook-worker.service` | `sandboxd worker -node $EXECNOOK_NODE_ID -disk-id $EXECNOOK_DISK_ID -workspace-root /srv/execnook-workspaces -state-dir /srv/execnook-node-state -socket /var/run/docker.sock -interval 1s` | 统一节点进程：取 `worker` 与 `execution-worker` 两把实例锁 → 启动对账 → 注册与容量心跳 → 领取初始化/清理/执行/导入导出；`ExecStartPre` 运行 `sandboxd doctor` |
| `execnook-import-worker.service` | `sandboxd import-worker -node $EXECNOOK_NODE_ID -workspace-root /srv/execnook-workspaces -state-dir /srv/execnook-node-state` | 旧版拆分布局的导入/导出 worker，复用同一隔离镜像 `execnook/sandbox-fs:1`；**与统一 worker 不能同时启用**（旧命令不持有 `worker` 锁，会重复领取），仅作对照保留 |
| `execnook-reaper.service` | `sandboxd reaper -node $EXECNOOK_NODE_ID -state-dir /srv/execnook-node-state/deadlines -socket /var/run/docker.sock -interval 15s` | 独立于 worker 常驻，结束「截止时间已过但 worker 已失联」的容器；单趟模式（`-interval 0`）可用于排查 |
| `execnook-doctor.service` | `sandboxd doctor ...` | 一次性自检，不随开机启用 |

所有常驻单元使用 `Restart=on-failure` 与 `KillSignal=SIGTERM`：收到 SIGTERM 后 worker 与 reaper 在当前处理结束后退出，不会在退出时继续领取新任务。

## 环境变量

`/etc/execnook/node.env`（由 `deploy/node.env.example` 安装而来，权限 0600）：

| 变量 | 必填 | 用途 |
| --- | --- | --- |
| `EXECNOOK_NODE_ID` | 是 | 节点 worker ID；展开到单元命令行 `-node`，同时用于注册与心跳 |
| `EXECNOOK_DISK_ID` | 是 | 工作区卷的稳定标识；展开到 `-disk-id` 并写入工作区台账，已有状态目录上更换会被拒绝 |
| `EXECNOOK_CONTROL_PLANE` | 是 | 控制面基址，worker 用它注册、续租与领取 |
| `EXECNOOK_WORKER_TOKEN` | 是 | 为 `EXECNOOK_NODE_ID` 签发的节点凭据；只从 `0600` 的环境文件读取，不出现在命令行 |
| `EXECNOOK_POSTGRES_DSN` | 是 | 节点访问控制面 PostgreSQL 的连接串 |
| `EXECNOOK_S3_ENDPOINT` | 是（文件传输） | S3 兼容对象存储地址；设置后统一 worker 才领取导入/导出 |
| `EXECNOOK_S3_BUCKET` | 是（文件传输） | 桶名 |
| `EXECNOOK_S3_REGION` | 否 | 区域，默认 `us-east-1` |
| `EXECNOOK_S3_ACCESS_KEY` / `EXECNOOK_S3_SECRET_KEY` | 是（文件传输） | 对象存储凭据 |
| `EXECNOOK_S3_PREFIX` | 否 | 桶内前缀 |
| `EXECNOOK_S3_SESSION_TOKEN` | 否 | 临时凭据会话令牌 |

## 运维与排障

```sh
systemctl status execnook-worker.service execnook-reaper.service --no-pager
journalctl -u execnook-worker.service -u execnook-reaper.service -n 100 --no-pager
# reaper 单趟排查（退出码非零表示仍有容器未被确认结束，需要再次运行）
sandboxd reaper -node "$EXECNOOK_NODE_ID" -state-dir /srv/execnook-node-state/deadlines
```

- 修改 `/etc/execnook/node.env` 后执行 `systemctl restart execnook-worker.service execnook-reaper.service`。
- 停止节点进程：`systemctl disable --now execnook-worker.service execnook-reaper.service`；状态目录与工作区卷保留，不随卸载删除。
- 单元不注册对外端口；节点需要出站访问 PostgreSQL 与对象存储，以及本地 `/var/run/docker.sock`。

# ExecNook

ExecNook 是一个开发中的代码执行沙盒，使用 Go、Docker Engine 和 gVisor。

## 本地运行

需要 Go 1.24.0 或更高版本。在仓库目录运行服务。

```sh
go run ./cmd/sandboxd api
```

在另一个终端检查服务是否正常。预期返回 HTTP 200，响应正文为 `ok`。

```sh
curl -i http://127.0.0.1:8080/healthz
```

如果使用 Windows PowerShell，可以用 `curl.exe` 运行上面的命令。

服务默认监听 `127.0.0.1:8080`。控制面依赖接入前，`GET /readyz` 返回 HTTP 503。

## API 契约

[v1 OpenAPI 契约](api/openapi.yaml)描述控制面 API。未配置 PostgreSQL 时，服务提供 `/healthz` 和 `/readyz` 两个探针。

应用下列迁移后，通过环境变量 `EXECNOOK_POSTGRES_DSN` 提供控制面数据库连接。重新启动后，`sandboxd api` 提供项目范围内的沙盒创建、列表、查询、续期和删除接口。请求需要具备 `execute` 权限的项目服务令牌或 OIDC 用户访问令牌。创建还需要项目中存在指定的模板版本，配置 `sandboxes` 和 `queued_operations` 限额，并有正常续租且具备资源容量的 Worker。当前资源配置为 `default`，闲置期限默认为 30 分钟，最长寿命为 8 小时。

模板版本由数据库操作员预置。新版本需要项目内唯一的 `id` 和 `(name, version)`，镜像引用格式为 `registry/repo@sha256:<digest>`。创建事务用版本的 `cpu_millicores`、`memory_bytes`、`workspace_bytes` 和 `pids_limit` 筛选 Worker，并将具体版本 ID 和资源值写入沙盒。发布更新时使用新的版本 ID。升级前的旧模板记录保留已有沙盒的引用，新建沙盒需要预置带摘要的新版本。

创建请求接受 `Idempotency-Key`。例如使用环境变量中的项目令牌请求创建。

```sh
curl -sS -X POST http://127.0.0.1:8080/v1/projects/example/sandboxes \
  -H "Authorization: Bearer $EXECNOOK_PROJECT_TOKEN" \
  -H "Content-Type: application/json" -H "Idempotency-Key: build-001" \
  --data '{"template_version_id":"go-ci-1","ttl_seconds":1800}'
```

创建返回 HTTP 202，不阻塞等待节点初始化。到期与删除都会发起清理，`cleanup_status` 会保留节点确认进度。节点确认物理清理完成后释放沙盒配额。没有可用节点或可用容量时，新的创建请求返回 HTTP 503。 Worker 的工作区初始化和物理回收需要节点侧接入。

### 管理模板版本

已有模板保留升级前的可用状态。新建不可变版本默认为 `pending`，完成 OCI 验证并由平台运营者批准后才能用于创建沙盒。在项目下使用 `GET /v1/projects/{projectID}/templates` 查询已批准版本。

平台运营者调用 `PUT /v1/admin/template-versions/{versionID}/approval?project_id=example`，发送 `action` 为 `approve`、`disable` 或 `revoke`。停用阻止新建，紧急撤销还会排队清理使用该版本的活动沙盒，并要求记录原因。对同一地址发起 GET 可查看状态和最近的审核记录。模板运营者凭据由可信数据库操作员独立预配；服务只存凭据摘要。

### OIDC 用户认证

启用 PostgreSQL 后，给 `sandboxd api` 同时配置以下三个环境变量。全部留空时仅启用原有凭据。配置不完整或公钥无效时 API 启动失败。

| 变量 | 值 |
| --- | --- |
| `EXECNOOK_OIDC_ISSUER` | 签发方的 HTTPS 地址，与 `iss` 精确匹配 |
| `EXECNOOK_OIDC_AUDIENCE` | 为本 API 分配的受众，必须包含在 `aud` 中 |
| `EXECNOOK_OIDC_PUBLIC_KEY_FILE` | 签发方的 PEM 格式 RSA 公钥文件，至少 2048 位。轮换公钥后重启 API |

管理员在数据库中将签发方和 `sub` 映射到已有项目成员。例如将项目 `example` 的成员 `alice` 关联到组织账号 `u-42`。

```sql
INSERT INTO project_oidc_members (project_id, issuer, subject, principal_id)
VALUES ('example', 'https://login.example.org', 'u-42', 'alice');
```

通过 HTTPS 在 `Authorization: Bearer` 中提交组织签发的 RS256 JWT 访问令牌。令牌须含有效的 `exp` 和非空 `sub`，提供 `nbf` 或 `iat` 时也检查时间。项目接口按空格分隔的 `scope` 逐项检查 `execute`、`files`、`artifacts:read` 、`audit:read` 或 `usage:read`。无效令牌、未映射的身份及已移除的成员返回 401，已映射但缺少所需权限时返回 403。下载审计将用户记为 `user` 并记录项目成员 ID。Worker 和平台操作员使用各自的凭据。

### 提交执行请求

使用有 `execute` 权限的项目令牌向已就绪的沙盒提交命令。

```sh
curl -sS -X POST "http://127.0.0.1:8080/v1/projects/example/sandboxes/$SID/executions" \
  -H "Authorization: Bearer $EXECNOOK_PROJECT_TOKEN" \
  -H "Content-Type: application/json" -H "Idempotency-Key: exec-001" \
  --data '{"argv":["go","test","./..."],"cwd":"src","timeout_seconds":120}'
```

HTTP 202 返回执行 ID、沙盒 ID 和执行状态。新命令入队时状态为 `queued`，占用项目的 `queued_operations` 配额。同项目使用原沙盒、命令和幂等键重试时，服务返回原执行 ID 和当前状态。若状态为 `interrupted`、原因为 `result_unknown`，请先核实外部副作用。使用新键会提交另一条命令。输入错误的响应消息包含字段名。

`cwd` 默认为工作区根目录。模板版本的 `execution_env_allowlist` 决定请求可传入的环境变量，默认为空。`execution_timeout_seconds` 是该版本允许的最长执行秒数，默认为 300。省略请求的 `timeout_seconds` 时使用该上限，实际截止时间还受沙盒到期时间约束。修改限制时预置新的模板版本。要验证入队和状态转换，使用已迁移的临时库运行下文的 `TestSandboxAPIWithPostgres`。

在项目下使用 `GET /v1/projects/{projectID}/executions/{id}` 查询状态，使用 `POST /v1/projects/{projectID}/executions/{id}/cancel` 请求取消。两条路由都使用项目的 `execute` 权限。取消未领取的任务和清理超时队列项会释放队列配额。对于已领取的任务，取消接口记录取消请求，执行状态在 Worker 确认后更新。

已注册节点可运行执行消费者。它复用节点工作区，启动前订阅输出，用 Docker 实际退出状态区分用户退出、内存超限和平台故障。运行中取消只清理本次容器，后续命令继续使用原工作区。日志完整性描述节点缓冲的捕获结果。

```sh
sandboxd execution-worker -node worker-01 -workspace-root /srv/execnook-workspaces -state-dir /srv/execnook-node-state
sandboxd reaper -node worker-01 -state-dir /srv/execnook-node-state/deadlines -interval 15s
```

### 预留上传会话

向 `POST /v1/projects/{projectID}/sandboxes/{id}/uploads` 发送 JSON，字段为 `path`、`kind`（`file` 或 `archive`）、`size_bytes` 和小写十六进制 `sha256`。请求需要带有 `files` 权限的项目令牌，目标沙盒须处于就绪状态。

HTTP 201 返回会话 ID、状态和到期时间。申请同时预留项目的 `object_bytes` 和一个 `queued_operations` 名额。空文件只占排队名额。额度不足返回 HTTP 429。会话最长有效 15 分钟，且不会超过申请时的沙盒期限。服务定期释放未开始写入对象的过期会话额度。相同 `Idempotency-Key` 和请求返回同一会话。

### 上传暂存内容

给 API 配置已创建的 S3 兼容桶。设置 `EXECNOOK_S3_ENDPOINT`、`EXECNOOK_S3_BUCKET`、`EXECNOOK_S3_ACCESS_KEY` 和 `EXECNOOK_S3_SECRET_KEY`。API 使用路径式寻址，`EXECNOOK_S3_REGION` 默认为 `us-east-1`，可用 `EXECNOOK_S3_PREFIX` 设置桶内前缀。临时凭据通过 `EXECNOOK_S3_SESSION_TOKEN` 提供。HTTPS 用于远程服务，环回地址可以使用 HTTP。

```sh
curl -sS -o /dev/null -w '%{http_code}\n' -X PUT \
  "http://127.0.0.1:8080/v1/projects/example/sandboxes/$SID/uploads/$UPLOAD_ID/content" \
  -H "Authorization: Bearer $EXECNOOK_PROJECT_TOKEN" \
  -H 'Content-Type: application/octet-stream' --data-binary @payload.bin
```

内容符合预留长度和 SHA-256 时返回 HTTP 204，并将会话标为 `received`。重复写入已接收会话返回 HTTP 409。超出预留字节数返回 HTTP 413。长度或摘要不符且分段清理成功时，可在原会话期限内重试。若存储写入结果未知，保留对象键和额度供核对。收到的对象暂存在桶内。

### 确认上传并查询导入进度

内容接收成功后，向 `POST /v1/projects/{projectID}/sandboxes/{id}/uploads/{uploadID}/complete` 发送无请求体的请求。HTTP 202 返回导入操作。重复确认使用原会话 ID，并返回同一操作的当前状态。会话未接收内容时返回 HTTP 409，首次确认时会话已过期则返回 HTTP 410。

使用相同项目的 `files` 令牌查询 `GET /v1/projects/{projectID}/operations/{id}`，其中 `id` 为确认响应中的操作 ID。HTTP 200 返回排队、运行或终态信息。HTTP 202 表示控制面已排队。节点消费者从同一沙盒队列领取导入并使用 gVisor 文件助手校验和原子发布。Worker 确认终态后释放排队额度。

在已注册且持续上报心跳的节点上运行文件操作消费者。使用节点初始化时的 XFS 工作区和状态目录，沿用 API 的 PostgreSQL 与 S3 环境变量。首次启动前在本地构建下文的文件助手镜像。

```sh
sandboxd import-worker -node worker-01 -workspace-root /srv/execnook-workspaces -state-dir /srv/execnook-node-state
```

消费者默认持续轮询，可用 `-once` 处理一项导入或导出任务。进程重启后先处理已过期的本节点导入尝试。已验证发布的文件可恢复为成功，结果未知的操作标记为中断并释放队列额度。

### 导出与查询产物

向 `POST /v1/projects/{projectID}/sandboxes/{id}/exports` 提交工作区相对路径和 `kind`，使用项目的 `files` 权限。消费者通过只读 gVisor 文件助手读取，并在上传前预留实际对象字节。只有大小和 SHA-256 重新核验通过后，操作查询才返回 `artifact_id`。

使用该项目的 `artifacts:read` 权限查询 `GET /v1/projects/{projectID}/artifacts/{id}`，读取来源沙盒、导出操作、源路径、大小、摘要及七天有效期。超过有效期返回 HTTP 410。

用同一权限请求 `GET /v1/projects/{projectID}/artifacts/{id}/content` 下载附件。沙盒删除后仍可下载有效产物，使用元数据中的 `size_bytes` 和 `sha256` 核验文件。过期内容返回 HTTP 410，其他项目的产物返回 HTTP 404。连接中断时应丢弃不完整的文件。

下载响应的 `X-Request-ID` 可关联文件审计记录。数据库中的 `file_audit_events` 通过项目、沙盒、操作及产物 ID 关联导入、导出和下载结果。审计存储任务或令牌标识及结果，不保存文件内容或令牌原文。

### 查询项目用量

使用具有 `usage:read` 作用域的项目服务令牌或 OIDC 用户访问令牌调用 `GET /v1/projects/{projectID}/usage`。响应包含可用沙盒、已启动且未结束的执行、尚未领取的用户操作、可用沙盒的工作区额度，以及未到期产物的计费字节数。

`reserved` 单列正在创建的沙盒及工作区、尚未提交为导入操作的上传队列位，以及进行中的上传和未发布导出的计费字节数。`pending_reclaim` 单列待回收的沙盒及工作区，以及尚占额度的到期对象和已结束导入的暂存对象。工作区字节数表示配置额度，实际磁盘占用由节点计量。待回收对象在清理释放前继续占用配额。

### 项目审计

使用项目服务令牌或已映射的用户凭据，需具备 `audit:read` 权限。调用 `GET /v1/projects/{projectID}/audit-events?limit=50`，再把响应的 `next_cursor` 作为下一页的 `cursor`。每页默认 50 条，最多 100 条。每次读取都重新核验项目权限和可见时间范围。

```sh
./sandboxctl audit list --limit 10 --output json
./sandboxctl audit export > events.jsonl
```

导出逐页读取并按时间倒序写入标准输出，每行一个 JSON 事件。可用 `--cursor` 从给定页继续，`--limit` 控制每页条数。导出失败时输出可能不完整，自动化脚本应检查退出码。

迁移 0022 为每个项目增加 `projects.audit_window_days`，默认展示最近 30 天，允许 1 到 3650 天，每天按 24 小时计算。该设置限制查询与导出，数据库原始记录由运营方另行保留。当前覆盖文件导入、导出、下载及模板审核。主体 ID 带类型前缀，中断映射为失败。缺少请求 ID 时以事件 ID 关联。响应省略模板审核原因、文件内容及凭据。

## sandboxctl

运行 `go build -o sandboxctl ./cmd/sandboxctl`。将具有执行权限的令牌放入环境变量 `EXECNOOK_PROJECT_TOKEN`。以下示例使用已预置的模板版本 ID，命令行参数按原样传给远端程序。

```sh
set -e
export EXECNOOK_API_URL=http://127.0.0.1:8080 EXECNOOK_PROJECT=example
SID=$(./sandboxctl sandbox create --template go-ci-1 --ttl 30m --wait --output id)
trap './sandboxctl sandbox delete "$SID" >&2' EXIT
./sandboxctl sandbox get "$SID" --output json
./sandboxctl sandbox renew "$SID" --ttl 30m
./sandboxctl exec "$SID" --timeout 2m --wait --output json -- go version
```

在有源码的沙盒中使用 `--cwd src`。省略 `--wait` 时创建和执行只等待提交结果，保存 `--output id` 输出后，用 `sandbox wait ID` 等待就绪或 `execution wait ID` 取得退出码。文本与 ID 格式等待期间将 ID 写入标准错误。中断本地等待后仍可续查。用 `execution get ID` 查看状态，`execution cancel ID` 请求取消，`sandbox delete ID` 发起清理。创建、续期和执行默认生成幂等键，跨调用重试同一请求时显式复用 `--key`。

在子命令和所需 ID 后指定 `--project` 覆盖项目，`--output json` 将单个响应写到标准输出。用 `sandbox list --limit 10 --output json` 查询一页，将 `next_cursor` 传给下一次的 `--cursor`。默认显示 ID 与状态。请求成功返回 0，等待创建要求状态为 `ready`。等待执行成功返回 0，用户程序失败透传退出码，超时返回 124，取消返回 130，平台或参数错误返回 125。用户退出码与保留值重合时以 JSON 的 `status`、`reason` 和 `exit_code` 区分。运行 `go test -count=1 ./cmd/sandboxctl` 验证。

### 脚本错误处理和发布前核验

使用 `--output json` 时，成功结果写入标准输出，等待期间省略文本进度。HTTP API 拒绝请求且返回完整错误时，标准错误输出一个 JSON 对象，字段为 `code`、`request_id`、`message`，退出码为 125。本地参数错误和连接故障仍可能输出文本。远端程序的非零退出码与 HTTP 错误分开处理，执行终态仍写入标准输出。

例如，已授权的沙盒过期时，`sandboxctl sandbox wait ID --output json` 报告 `resource_expired`。Go 调用者通过 `errors.As` 提取 `*sdk.APIError`，可同时读取 HTTP 410、业务码和请求 ID。服务端返回非空 `request_id` 时以响应体为准，否则 SDK 尝试使用 `X-Request-ID`。模板审批缺少与镜像匹配的准入记录时，`admin approve` 返回的 API 错误为 HTTP 422 和 `invalid_request`。

在仓库根目录运行 `go test -count=1 -run '^TestRelease' -v ./cmd/sandboxctl`。测试直接读取 [OpenAPI](api/openapi.yaml)，通过实际命令解析、项目 SDK 和 HTTP 路由核对命令覆盖的操作、响应状态、必填字段、枚举、幂等键与错误码；另行重放公开的错误示例。用 `go test -count=1 ./sdk ./cmd/sandboxctl ./internal/httpapi` 复查授权、等待和退出码。命令覆盖范围包括沙盒、执行、文件、产物、审计和模板审核。控制面中未通过 CLI 暴露的接口需另行验证。

### 工作区文件与产物

```sh
./sandboxctl files upload "$SID" ./input.txt --to input.txt --wait
./sandboxctl artifact export "$SID" input.txt --download ./result.txt
./sandboxctl artifact get "$ARTIFACT_ID" --output json
./sandboxctl artifact download "$ARTIFACT_ID" ./copy.txt
```

上传与导出需要 `files` 权限，目录使用 `--kind archive` 和未压缩的 tar 包。复用 `--key` 重试相同请求。省略 `--wait` 时用 `operation get ID` 查看进度或 `operation wait ID --output json` 等待结果并读取导出的 `artifact_id`。导出带 `--download` 会自动等待。读取产物需要 `artifacts:read` 权限。下载期间，控制面每 25 秒复查项目权限，每次查询限时 5 秒。凭据吊销、权限不足或复查失败会中断传输，即使对象源暂停发送也会复查。下载只创建新文件并校验大小和 SHA-256，失败后请丢弃目标文件。

### 模板审核

设置 `EXECNOOK_API_URL`、`EXECNOOK_PROJECT` 和独立的 `EXECNOOK_OPERATOR_TOKEN`，执行 `./sandboxctl admin status VERSION --output json` 查看审核事件。将 `status` 换成 `approve`、`disable` 或 `revoke` 即可提交对应操作，撤销需加 `--reason TEXT`。管理命令只读取运营者令牌。服务端对每次请求检查运营者身份和项目范围，用户命令继续使用项目令牌。

## Go SDK

从 Go 模块导入 `github.com/attention-group/execnook/sdk`。客户端绑定一个项目，使用有 `execute` 权限的 Bearer 令牌。跨主机访问使用 HTTPS。以下示例在已就绪的沙盒中提交命令，调用者为每次逻辑执行生成独立的幂等键。

```go
func run(ctx context.Context, baseURL, project, token, sandboxID, key string) (sdk.Execution, error) {
    client, err := sdk.NewClient(baseURL, project, token, nil)
    if err != nil {
        return sdk.Execution{}, err
    }
    job, err := client.SubmitExecution(ctx, sandboxID, key, sdk.ExecutionRequest{
        Argv: []string{"go", "test", "./..."}, TimeoutSeconds: 120,
    })
    if err != nil {
        return sdk.Execution{}, err
    }
    return client.WaitExecution(ctx, job.ID)
}
```

用 `CreateSandbox` 创建后，调用 `WaitSandbox` 并确认 `Status == "ready"`。可用 `ListSandboxes` 分页、`GetSandbox` 查询、`RenewSandbox` 续期和 `DeleteSandbox` 发起清理。客户端默认每个请求超时 30 秒，可传入自定义 `*http.Client`。用 `context.WithTimeout` 限制整个等待过程。

提交后保存执行 ID。取消本地等待后，用新上下文按 ID 调用 `GetExecution` 或 `WaitExecution` 续查。要停止远端命令，调用 `CancelExecution` 后再等待终态。检查 `Status`、`Reason` 和 `ExitCode` 判断命令结果。HTTP 错误可用 `errors.As` 提取 `*sdk.APIError`，读取状态码、错误码和请求 ID。客户端不会自动重提任务。验证命令为 `go test -count=1 ./sdk`。

### SDK 文件传输

上传和导出需要 `files` 权限，读取产物需要 `artifacts:read`。用 `sdk.WorkspacePath{Path: "src/input.txt", Kind: "file"}` 指定工作区相对路径，目录传输使用 `Kind: "archive"` 和未压缩的 tar 流。

1. 调用 `client.Upload(ctx, sandboxID, uploadKey, target, src)`。SDK 从 `io.ReadSeeker` 的当前位置计算长度和 SHA-256，回到该位置后按流上传并确认导入。重试同一份内容前复位输入，复用原键。
2. 用 `client.WaitOperation(ctx, op.ID)` 等待导入，确认 `Status == "succeeded"` 后再使用文件。用 `client.Export(ctx, sandboxID, exportKey, source)` 提交导出，使用独立的幂等键。可按操作 ID 调用 `GetOperation` 或继续等待。
3. 导出成功后调用 `client.Download(ctx, op.ArtifactID, dst)`。SDK 查询产物元数据，向 `io.Writer` 写入时核验长度和 SHA-256。出错时丢弃已写入的内容。可单独用 `GetArtifact` 查询来源和有效期。

### 用 SDK 和命令行生成构建清单

[Go 示例](examples/batch/main.go) 和 [CI 脚本](examples/batch/ci.sh) 处理同一份[构建目标列表](examples/batch/targets.txt)。每行一个目标，两种客户端各创建一个沙盒，上传输入，执行 `LC_ALL=C sort -u`，再导出并校验 `plan.txt`。样例输出依次为 `api`、`cli`、`sdk`，每行末尾都有换行。

在仓库根目录运行。设置 `EXECNOOK_API_URL`、`EXECNOOK_PROJECT`，通过运行环境提供含 `execute`、`files`、`artifacts:read` 的 `EXECNOOK_PROJECT_TOKEN`。将模板 ID 换成已批准且含 `/bin/sh` 和 `sort` 的版本，需允许 15 分钟沙盒时限和 2 分钟执行。以下命令使用新的输出路径。

```sh
set -eu
template=sh-ci-1
go build -o sandboxctl ./cmd/sandboxctl
export PATH="$PWD:$PATH"
go run ./examples/batch "$template" examples/batch/targets.txt > sdk-plan.txt
sh examples/batch/ci.sh "$template" examples/batch/targets.txt cli-plan.txt
cmp sdk-plan.txt cli-plan.txt
cat cli-plan.txt
```

SDK 示例在内存中校验小文件，成功后才写标准输出。CI 脚本只向新文件下载。只在命令成功后发布产物。执行 ID 写入标准错误，等待中断时可以用 `sandboxctl execution get ID` 查状态，避免重复提交。脚本保留远端程序的失败退出码。两者在拿到沙盒 ID 后立即登记退出清理，即使等待失败也会请求删除，删除请求失败会让作业失败。进程被强制终止时由沙盒到期机制兜底。

在安装了 Go、`sh` 和 `sort` 的开发机上运行 `EXECNOOK_TEST_BATCH_CLI=1 go test -count=1 -v ./examples/batch`。测试使用本机 HTTP 路由、临时工作区和实际编译的 CLI，检查输入、排序、摘要失败与清理。连接真实控制面和节点时使用上面的两条示例命令。

## Worker 注册与容量上报

应用迁移 `0009_worker_registration.sql`，用 `EXECNOOK_POSTGRES_DSN` 连接数据库并启动 `sandboxd api`。跨主机联调通过 TLS 入口访问。Worker 使用独立的节点 Bearer 凭据，由可信数据库操作员按 Worker ID 预配。数据库只保存凭据原文 UTF-8 字节的 SHA-256 摘要。生成独立的高熵凭据后，通过约定的密钥渠道把原文交给 Worker，并由操作员把摘要写入数据库。

```sql
INSERT INTO worker_credentials (worker_id, digest, expires_at)
VALUES (:'worker_id', decode(:'worker_token_sha256', 'hex'), clock_timestamp() + interval '1 day');
```

用 `psql -v worker_id=worker-01 -v worker_token_sha256=...` 提供上面的参数，其中摘要为 64 位十六进制字符串。撤销凭据时设置该摘要记录的 `revoked_at`。

- `PUT /v1/workers/{workerID}/registration` 提交稳定的 `disk_id` 和每次进程启动时生成的 `instance_id` UUID。
- `POST /v1/workers/{workerID}/heartbeat` 带回注册返回的 `session_id`、递增序号、健康状态和完整容量。建议每 15 秒上报，租约为 45 秒。重放最近一次相同报告不会额外延长租约。
- 首次报告 `ready` 才能参与调度。报告四项资源的总容量，控制面扣除已预留资源。操作员设置的排水状态保留，心跳重放也能读取到它。

设置 `EXECNOOK_TEST_POSTGRES_DSN` 指向已迁移的临时库，运行 `go test -count=1 -run TestWorkerAPIWithPostgres ./cmd/sandboxd` 验证真实 HTTP 服务、节点凭据、会话和 PostgreSQL 状态。

## 检查 Linux 工作节点

在 Linux amd64 节点安装 Docker Engine 和 gVisor，将 `runsc` 注册为 Docker 运行时，并确保运行命令的账号可以访问 Docker Unix socket。

```sh
go run ./cmd/sandboxd doctor -socket /var/run/docker.sock
```

`doctor` 默认执行只读预检，分别报告 socket、Docker Engine、节点系统和运行时的检查结果。检查失败时返回非零退出码，并给出处理提示。

省略 `-socket` 时，`doctor` 使用 `DOCKER_HOST` 指定的本地 Unix socket，未设置时使用 `/var/run/docker.sock`。`-timeout` 为每次 Docker Engine 请求设置超时时间，默认 `5s`。

可选参数 `-workspace-root` 通过 `xfs_quota` 检查 XFS 项目配额报表。`-state-dir` 在已有节点状态目录中创建、写入并移除临时文件，验证目录可写。使用示例挂载路径时运行

```sh
go run ./cmd/sandboxd doctor -workspace-root /srv/execnook-workspaces -state-dir /srv/execnook-node-state
```

参见 [Linux 节点部署说明](deploy/README.md) 配置 systemd 服务并查看诊断日志。

当前容器配置固定使用 `runsc`，禁用网络，以非 root 用户和只读根文件系统运行。容器能否实际启动、资源限额是否生效，需要在目标节点另行验证。

## 验证工作节点容器生命周期

在配置好 Docker Engine 和 `runsc` 的 Linux amd64 节点上，准备一个可写的工作区目录。该目录须位于 Docker Engine 所在节点，供测试绑定挂载。镜像须已存在于节点上。默认使用 `alpine:3.20`，也可通过 `EXECNOOK_NODE_IMAGE` 指定镜像。

```sh
EXECNOOK_NODE_SOCKET=/var/run/docker.sock \
EXECNOOK_NODE_WORKSPACE=/srv/execnook-workspaces \
go test -count=1 -run TestNode -v ./internal/runtime/
```

运行时测试覆盖节点预检、参数与工作目录、容器退出码、停止与回收，以及容器进程是否实际使用 gVisor。Worker 的启动测试还检查本地截止记录。未设置 socket 或工作区变量时会跳过这些测试。

```sh
EXECNOOK_NODE_SOCKET=/var/run/docker.sock \
EXECNOOK_NODE_WORKSPACE=/srv/execnook-workspaces \
go test -count=1 -run '^TestNodeStartExecutionRunsArgvAndPersistsDeadline$' -v ./internal/worker/
```

在有 XFS 项目配额的测试卷上，以 root 运行以下测试。它会验证停止命令、确认容器退出，并通过下一条命令读取保留的工作区文件。

```sh
EXECNOOK_NODE_SOCKET=/var/run/docker.sock \
EXECNOOK_NODE_WORKSPACE=/srv/execnook-workspaces \
EXECNOOK_XFS_ROOT=/srv/execnook-workspaces \
go test -count=1 -run TestNodeStopExecution -v ./internal/worker/
```

上面的 `TestNode` 还会检查进程数上限、网络隔离与相邻工作区隔离。验证工作区写入上限时，以 root 在同一节点设置下文的 `EXECNOOK_XFS_ROOT` 并保留 socket 和工作区变量，运行 `go test -count=1 -v -run '^TestNodeExecutionStopsAtWorkspaceQuota$' ./internal/runtime/`。

## 验证 XFS 工作区配额

使用以 `prjquota` 挂载的专用 XFS 测试卷，并安装 `xfs_quota`。以 root 在仓库目录运行测试，将 `EXECNOOK_XFS_ROOT` 指向该卷的绝对挂载路径。测试会创建工作区、写入数据直至触发配额，并清理测试目录及其限额。

```sh
EXECNOOK_XFS_ROOT=/srv/execnook-workspaces-test \
go test -count=1 -run '^TestNodeXFS' -v ./internal/workspace/
```

测试验证字节和 inode 限额、用量读数及重新打开分配器后保留项目 ID。可用 `EXECNOOK_XFS_STATE` 指定专用测试状态目录，默认使用测试临时目录。未设置测试卷或未以 root 运行时会跳过这些测试。

在同一专用测试卷上验证工作区挂载、回收及孤立分配核对。回收测试需要 `mount` 和 `umount`，并要求测试进程能执行绑定挂载。沿用上面的 `EXECNOOK_XFS_STATE` 设置（如有）。

```sh
EXECNOOK_XFS_ROOT=/srv/execnook-workspaces-test \
go test -count=1 -run '^TestNode(Reclaim|Reconcile)' -v ./internal/workspace/
```

这些用例检查挂载期间拒绝回收、解除挂载后释放配额、续做中断的清理，以及隔离未跟踪的目录。容器存活检查使用测试替身。

在同一 XFS 测试卷上验证 Worker 初始化与删除清理。初始化检查真实 XFS 限额。删除清理还需要配置 Docker Engine 和 runsc，并在节点上预置镜像。

```sh
EXECNOOK_XFS_ROOT=/srv/execnook-workspaces-test \
EXECNOOK_NODE_SOCKET=/var/run/docker.sock \
go test -count=1 -run '^TestNode(InitJob|Cleanup)' -v ./internal/worker/
```

## 构建和验证沙盒文件助手

在仓库根目录构建镜像，并将其放到运行测试的 Linux amd64 节点。

```sh
docker build --platform linux/amd64 -f images/sandbox-fs/Dockerfile -t execnook/sandbox-fs:1 .
```

在配置 Docker Engine、runsc 和专用 XFS 测试卷的节点上，以 root 运行文件助手、原子导入、中断恢复与只读导出测试。省略 `EXECNOOK_NODE_SOCKET` 和 `EXECNOOK_FS_IMAGE` 时，分别使用 `/var/run/docker.sock` 和 `execnook/sandbox-fs:1`。

```sh
export EXECNOOK_XFS_ROOT=/srv/execnook-workspaces-test
go test -count=1 -run '^TestNodeFileHelper' -v ./cmd/sandbox-fs/
go test -count=1 -run '^TestNode(AtomicImports|ImportRecovery|Export)$' -v ./internal/files/
```

## 回收超过截止时间的容器

在配置好 Docker 与 `runsc` 的节点上，使用与 Worker 相同的节点 ID 和截止记录目录。执行一次扫描会尝试结束已到期的本节点容器，并报告收集到的退出码。扫描默认执行一次。发生错误或有容器无法确认已结束时，命令返回非零退出码。

```sh
go run ./cmd/sandboxd reaper -state-dir /srv/execnook/deadlines -node worker-01
```

用 `-interval 30s` 设置定期扫描，`-grace` 控制停止后的宽限时间，默认 `5s`，`-timeout` 控制单次 Docker Engine 请求时限，默认 `30s`。省略 `-socket` 时使用 `DOCKER_HOST` 或默认 Unix socket。

## 初始化 PostgreSQL

使用 PostgreSQL 和自带的 `psql` 客户端，按顺序将迁移应用到已创建的 ExecNook 数据库。将 `execnook` 替换为目标库名，使用有建表权限的账号连接。

```sh
psql -X -d execnook -f migrations/0001_initial.sql
psql -X -d execnook -f migrations/0002_project_members.sql
psql -X -d execnook -f migrations/0003_project_service_tokens.sql
psql -X -d execnook -f migrations/0004_sandbox_operations.sql
psql -X -d execnook -f migrations/0005_project_quota.sql
psql -X -d execnook -f migrations/0006_sandbox_lifetime.sql
psql -X -d execnook -f migrations/0007_sandbox_create_keys.sql
psql -X -d execnook -f migrations/0008_sandbox_control_plane.sql
psql -X -d execnook -f migrations/0009_worker_registration.sql
psql -X -d execnook -f migrations/0010_template_versions.sql
psql -X -d execnook -f migrations/0011_execution_requests.sql
psql -X -d execnook -f migrations/0012_upload_reservations.sql
psql -X -d execnook -f migrations/0013_upload_content.sql
psql -X -d execnook -f migrations/0014_upload_completion.sql
psql -X -d execnook -f migrations/0015_execution_lifecycle.sql
psql -X -d execnook -f migrations/0016_execution_memory_outcome.sql
psql -X -d execnook -f migrations/0017_template_approval.sql
psql -X -d execnook -f migrations/0018_workspace_artifacts.sql
psql -X -d execnook -f migrations/0019_file_audit.sql
psql -X -d execnook -f migrations/0020_usage_scope.sql
psql -X -d execnook -f migrations/0021_oidc_members.sql
psql -X -d execnook -f migrations/0022_audit_visibility.sql
```

迁移在事务中创建项目、模板版本和沙盒表，以及项目成员、服务令牌、沙盒操作、领取记录、项目限额及用量预留，并记录已应用的版本，可对同一数据库重复执行。启用沙盒 API 前，请完成全部迁移。

### 从 0021 升级及应用回退

先排水，暂停写入、任务领取、租约更新和对象回收。记录项目、操作、尝试、配额及对象清单，保存同一停写时点的 PostgreSQL 备份与对象快照。保留旧二进制和配套配置。以下脚本面向默认的 `public` 模式，使用独立的 `psql` 连接运行，连接参数沿用上文。

```sh
psql -X -d execnook -f ops/postgres/upgrade_0022.sql
psql -X -qAt -d execnook -f ops/postgres/check_restore.sql
```

升级入口只接受连续的 0001–0021 或 0001–0022。它使用迁移共用锁，锁忙即退出，等待表锁最多 5 秒。0022 在一个事务内添加审计窗口、两个索引和版本记录。中途失败先确认仍为 0021，处理失败原因再重试。已提交后若结构核对失败，保持停写，检查实际列、索引和版本记录。大表建索引期间需要预留停写时间。

兼容窗口限定在 0021 应用与 0022 结构之间。0022 为旧项目和仍按旧字段写入的新项目提供 30 天默认值。新版 API 的 `/readyz` 要求版本 0001–0022 齐全且没有额外版本，并检查审计窗口列。升级后先验证就绪、权限和项目用量，再启用审计查询。若需退回 0021 应用，先停写、关闭审计查询与导出入口并确认客户端可以停用这些功能，保留 0022 结构、版本记录和自定义窗口，切回已验证的旧程序后重验读写。引入下一次结构变更或业务依赖新接口时，须重新验证兼容性。恢复旧快照会丢失快照后的写入，必须单独对账。

### 恢复后只读核对

将备份恢复到隔离的空库。保持 API、Worker、调度及回收进程停止。对 0022 的源库和恢复库各运行一次上面的 `check_restore.sql`，保留输出与退出码。脚本用同一个只读快照报告关键表行数，检查迁移版本、审计列和索引、节点会话、领取记录、执行结果、限额与预留、导入和产物引用。出现阻塞时输出问题类型、项目和资源 ID，并返回非零退出码。对照源端清单核对每个项目的记录及权限，另行验证同批对象快照的键、大小及 SHA-256。相同行数只能用于初筛。

例如以下查询按项目和操作定位执行结果未知的记录及最后一次领取。结合节点记录核实身份、尝试号和执行结果，保留未知状态，禁止自动重跑。核对旧节点已隔离、租约与工作区一致、对象账实相符且所有阻塞都已处理后，重新检查，再依次开放控制面、节点接单与对象回收。

```sql
SELECT o.project_id, o.id, o.attempt_version, a.worker_id, a.lease_expires_at,
       o.result, e.terminal_status, e.reason
FROM sandbox_operations o JOIN execution_requests e USING (project_id,id)
LEFT JOIN operation_attempts a
  ON (a.project_id,a.operation_id,a.version)=(o.project_id,o.id,o.attempt_version)
WHERE e.reason='result_unknown' OR (e.terminal_status IS NULL AND
      (o.result IS NOT NULL OR o.attempt_version>0 OR e.started_at IS NOT NULL));
```

### 验证恢复后的请求重放

在隔离的临时 PostgreSQL 集群上，设置 libpq 的 `PGHOST`、`PGPORT` 和 `PGUSER`，使用具备建库权限的本机账号。确保 `createdb`、`psql`、`pg_dump`、`pg_restore` 在 PATH 中。从仓库根目录运行以下命令。

```sh
EXECNOOK_TEST_RESUME_DRILL=1 go test -count=1 -v -timeout 3m -run '^TestRestoreAndResume$' ./cmd/sandboxd
```

演练创建一个源库和两个独立恢复库，打印库名并保留供核查。第一份快照通过只读核对后，用 SDK 经本地 HTTP 接口重放创建、续期并检查配额。第二份快照含结果未知的执行，要求核对脚本明确阻止放行。仅在隔离副本上验证项目隔离、状态查询、同键重试、参数冲突和禁止重复领取。演练覆盖控制面与 PostgreSQL 的逻辑恢复，节点清理和对象快照仍需独立验证。

### 验证迁移与回退窗口

在专用临时 PostgreSQL 集群上，可用下列命令演练 0021 升级、事务失败回退、重复执行、逻辑备份恢复与异常对账。使用 libpq 的 `PGHOST`、`PGPORT`、`PGUSER` 和本机认证设置，账号需要建库权限。`createdb`、`psql`、`pg_dump`、`pg_restore` 需在 PATH 中。每次演练创建两个随机命名的临时数据库，保留以供核查。测试验证数据库中的对象引用，实际对象内容需另行核验。

```sh
EXECNOOK_TEST_MIGRATION_DRILL=1 go test -count=1 -v -timeout 3m ./tests/integration/migration
```

## 运行测试

设置 `EXECNOOK_TEST_POSTGRES_DSN` 指向已完成迁移的临时库，运行 `go test -count=1 -run TestOIDC ./cmd/sandboxd`，验证签名、签发方、受众、时效、项目映射、权限和下载审计。运行 `go test -count=1 -run TestTelemetry ./internal/worker` 验证 Worker 阶段耗时、节点故障、清理积压和指标序列上限。

```sh
go test ./...
```

在已应用上述迁移的临时 PostgreSQL 数据库上运行集成测试。测试会写入样例数据，覆盖沙盒状态并发更新、项目成员权限隔离和服务令牌的项目归属、作用域、摘要存储、过期及吊销，操作领取后对过期租约和旧尝试版本的写入拒绝，以及项目配额预留的并发、事务回滚和重复释放。

```sh
EXECNOOK_TEST_POSTGRES_DSN='host=/var/run/postgresql dbname=execnook_test' go test -count=1 ./internal/postgres
```

操作队列集成测试还验证同一沙盒内按入队顺序领取。队首被锁定或已领取时，后续操作必须等到队首完成才能领取。

沙盒续期的集成测试验证期限上限、过期拒绝和续期与状态更新的并发处理。

创建请求幂等记录的集成测试覆盖并发重放、跨项目隔离、请求内容冲突与事务回滚。

数据库已初始化时，可以在设置 `EXECNOOK_TEST_POSTGRES_DSN` 后，用 `go test -count=1 -run TestSandboxAPIWithPostgres ./cmd/sandboxd` 验证沙盒 API 和 PostgreSQL 的集成。测试使用临时项目和模拟节点回执。

在单独迁移的空测试库上设置 `EXECNOOK_TEST_POSTGRES_DSN`，运行 `go test -count=1 -v -run '^TestQuotaLifecycleUnderLoadWithPostgres$' ./cmd/sandboxd`。测试通过 SDK 向本机 HTTP 服务每轮并发发出 24 个请求，核对幂等重放、额度耗尽、取消与过期竞态、回收回执重放及容量复用。用例直接调整临时库中的到期时间，调用全库过期扫描，并模拟节点回执。

设置同一测试库环境变量，运行 `go test -count=1 -v -run '^TestRevocationWithPostgres$' ./cmd/sandboxd`。测试通过本地 HTTP 服务和 PostgreSQL 验证跨项目访问拒绝、读取权限、吊销后的新请求与进行中的下载、中断审计和新令牌重试。对象源由本机 HTTP 测试服务模拟，首次下载在首块后暂停，用例需等待一次权限复查。

在已迁移的临时库上设置 `EXECNOOK_TEST_POSTGRES_DSN`，运行 `go test -count=1 -run TestUploadAPIWithPostgres ./cmd/sandboxd` 验证上传申请、项目隔离、幂等、并发额度和过期释放。

用迁移完毕的独立临时库设置 `EXECNOOK_TEST_POSTGRES_DSN`，运行 `go test -count=1 -run TestProjectAuditAPIWithPostgres ./cmd/sandboxd`，验证跨项目拒绝、令牌吊销、同时间分页、窗口收窄及敏感字段排除。用 `go test -count=1 -run TestAuditExport ./cmd/sandboxctl` 验证逐页导出。

在同一测试环境运行 `go test -count=1 -run TestProjectUsageAPIWithPostgres ./cmd/sandboxd` 验证项目用量分类和作用域隔离。运行 `go test -count=1 ./internal/executionlog` 验证节点日志暂存上限、轮转和恢复时的缺口标记。

## 验证 S3 传输与对象写入核对

在专用的 S3 兼容测试服务上运行集成测试。先在当前终端设置 `EXECNOOK_S3_ACCESS_KEY` 和 `EXECNOOK_S3_SECRET_KEY`，使用有权创建和删除测试桶及操作桶内对象的账号。为每次运行指定当前未使用的桶名。测试会创建桶并尝试删除它。

```sh
EXECNOOK_S3_ENDPOINT=http://127.0.0.1:9000 \
EXECNOOK_S3_BUCKET=execnook-integration-local \
go test -count=1 -run '^TestIntegration(AgainstAS3Service|ReconcileObjectWrites)$' -v ./internal/objectstore/
```

`EXECNOOK_S3_REGION` 默认为 `us-east-1`。未设置 `EXECNOOK_S3_ENDPOINT` 时会跳过这两项测试。传输测试覆盖分段上传、下载摘要校验、超限中止和传输限速。写入核对使用真实对象存储与测试记录库，覆盖确认已提交对象、重试缺失对象和清理过期写入。

验证上传 HTTP 接口时，将 S3 配置指向已创建的专用测试桶，并指定已迁移的临时数据库。

```sh
EXECNOOK_TEST_UPLOAD_S3=1 go test -race -count=1 -run '^TestUploadAPIWithPostgres$' -v ./cmd/sandboxd/
```

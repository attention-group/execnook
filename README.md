# ExecNook

ExecNook 是一个开发中的代码执行沙盒，使用 Go、Docker Engine 和 gVisor。

## 本地运行

需要 Go 1.22 或更高版本。在仓库目录运行服务。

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

[v1 OpenAPI 契约](api/openapi.yaml)描述目标控制面 API。当前服务提供 `/healthz` 和 `/readyz` 两个探针。

## 检查 Linux 工作节点

在 Linux amd64 节点安装 Docker Engine 和 gVisor，将 `runsc` 注册为 Docker 运行时，并确保运行命令的账号可以访问 Docker Unix socket。

```sh
go run ./cmd/sandboxd doctor -socket /var/run/docker.sock
```

`doctor` 是只读预检，分别报告 socket、Docker Engine、节点系统和运行时的检查结果。检查失败时返回非零退出码，并给出处理提示。

当前容器配置固定使用 `runsc`，禁用网络，以非 root 用户和只读根文件系统运行。容器能否实际启动、资源限额是否生效，需要在目标节点另行验证。

## 运行测试

```sh
go test ./...
```

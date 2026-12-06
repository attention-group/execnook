# ExecNook

ExecNook 的 Go API 启动骨架。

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

## 运行测试

```sh
go test ./...
```

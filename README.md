# sandbox-lab

一个用 Go 标准库搭建的最小 HTTP 服务，项目方向确定后可以在此基础上继续开发。

## 本地运行

需要 Go 1.22 或更高版本。在仓库目录运行服务。

```sh
go run .
```

在另一个终端检查服务是否正常。预期返回 HTTP 200，响应正文为 `ok`。

```sh
curl -i http://127.0.0.1:8080/healthz
```

如果使用 Windows PowerShell，可以用 `curl.exe` 运行上面的命令。

## 运行测试

```sh
go test ./...
```

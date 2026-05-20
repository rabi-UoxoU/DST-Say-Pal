# CLI 命令

本页记录 `dst-say-pal` 的 API server 和手动 HTTP client 常用命令。

## 启动 API server

使用配置文件启动 API server：

```bash
uv run dst-say-pal-api serve --config api_config.json
```

API 默认从配置文件读取运行参数，也可以通过 CLI 参数覆盖配置文件中的值：

```bash
uv run dst-say-pal-api serve \
  --config api_config.json \
  --host 127.0.0.1 \
  --port 8765 \
  --cluster Cluster_1 \
  --shard Master \
  --steamcmd-dir ~/.local/share/Steam/steamcmd
```

如果只启动 API 控制面，而不在 API 启动时立即启动 DST Server：

```bash
uv run dst-say-pal-api serve --config api_config.json --no-auto-start-server
```

此模式下 API 控制面会先上线，之后可以通过 `start` 控制命令启动 DST Server。

## 手动 HTTP client

`dst-say-pal-client` 可用于从命令行调用本地 HTTP API：

```bash
uv run dst-say-pal-client status
uv run dst-say-pal-client start
uv run dst-say-pal-client announce "Server restart in five minutes"
uv run dst-say-pal-client save
uv run dst-say-pal-client rollback --days 1
uv run dst-say-pal-client regenerate-world
```

除 `start` 和 `stop` 外，依赖在线 Server 的命令不会隐式启动 DST Server。如果 Server 未运行，客户端会收到 `server_unavailable` 错误。

client 还支持以下命令：

- `clear-queue`
- `job`
- `reset`
- `stop`
- `skip`
- `gather-players`
- `count-prefabs`
- `count-tagged`

可以通过 `--base-url` 和 `--timeout` 指向非默认 API：

```bash
uv run dst-say-pal-client --base-url http://127.0.0.1:8765 --timeout 30 status
```

# dst-say-pal

`dst-say-pal` 是饥荒联机版（Don't Starve Together）的游戏助手型Agent。项目拆分为三个协作组件：

- **API**：拥有服务器运行时边界。它负责监督 DST 进程，暴露 health/status/job 等事实状态，推送聊天事件，并接收经过批准的控制请求。
- **MCP**：向 MCP 客户端暴露一组很小的工具接口。工具通过共享的 control client 调用 HTTP API；MCP 层不直接执行 Lua，也不直接接触服务器进程。
- **Agent**：Agent Host 编排层。它把候选事件转换为经过策略检查的决策，并可选择触发 MCP 动作。它不是模型 provider，也不内置 LLM 服务。

Python import package 是 `dst_say_pal`；Python distribution 和 CLI 命令名使用 `dst-say-pal`。

## 安装

在仓库根目录使用 `uv`：

```bash
uv sync --dev
```

如果在其他环境中只做运行时安装，按普通 Python 包安装即可，并提供与 `dst_api_config.json.example` 匹配的配置文件。

## 配置

API 默认从项目根目录的 `dst_api_config.json` 加载 JSON 配置。也可以显式传入配置文件：

```bash
uv run dst-say-pal-api serve --config dst_api_config.json
```

示例：

```json
{
  "install_dir": "~/.local/share/Steam/steamapps/common/Don't Starve Together Dedicated Server",
  "klei_dir": "~/.klei/DoNotStarveTogether",
  "cluster": "Cluster_1",
  "shard": "Master",
  "host": "127.0.0.1",
  "port": 8765,
  "use_console_flag": true
}
```

字段说明：

- `install_dir`：DST dedicated server 安装目录。
- `klei_dir`：包含 cluster 数据的 Klei 数据目录。
- `cluster`：`klei_dir` 下的 cluster 目录名。
- `shard`：shard 名称，通常是 `Master` 或 `Caves`。
- `host`：HTTP API 绑定地址。
- `port`：HTTP API 绑定端口。
- `use_console_flag`：是否用 console flag 启动 DST。

带 `DST_SAY_PAL_` 前缀的环境变量会覆盖配置文件中的值：

```bash
DST_SAY_PAL_INSTALL_DIR=/srv/dst/server
DST_SAY_PAL_KLEI_DIR=/srv/dst/klei
DST_SAY_PAL_CLUSTER=Cluster_1
DST_SAY_PAL_SHARD=Master
DST_SAY_PAL_HOST=127.0.0.1
DST_SAY_PAL_PORT=8765
DST_SAY_PAL_USE_CONSOLE_FLAG=true
```

MCP server 连接配置使用：

```bash
DST_SAY_PAL_MCP_BASE_URL=http://127.0.0.1:8765
DST_SAY_PAL_MCP_TIMEOUT=420
```

## 命令

启动 API server：

```bash
uv run dst-say-pal-api serve --config dst_api_config.json
```

API 命令参数可以覆盖配置文件中的值：

```bash
uv run dst-say-pal-api serve \
  --config dst_api_config.json \
  --host 127.0.0.1 \
  --port 8765 \
  --cluster Cluster_1 \
  --shard Master
```

使用手动 HTTP client：

```bash
uv run dst-say-pal-client status
uv run dst-say-pal-client announce "Server restart in five minutes"
uv run dst-say-pal-client save
uv run dst-say-pal-client rollback --days 1
uv run dst-say-pal-client regenerate-world
```

client 还支持 `clear-queue`、`job`、`reset`、`stop`、`skip`、`gather-players`、`count-prefabs` 和 `count-tagged`。可以通过 `--base-url` 和 `--timeout` 指向非默认 API：

```bash
uv run dst-say-pal-client --base-url http://127.0.0.1:8765 --timeout 30 status
```

运行 MCP stdio adapter：

```bash
uv run dst-say-pal-mcp --base-url http://127.0.0.1:8765 --timeout 420
```

已注册的 MCP tools 包括 `dst_status`、`dst_regenerate_world`、`dst_announce`、`dst_save` 和 `dst_rollback`。

以 stub 模式运行当前 Agent Host 边界：

```bash
uv run dst-say-pal-agent
uv run dst-say-pal-agent --action dst_status
uv run dst-say-pal-agent --action dst_announce --announce-message "Hello from the agent host"
```

默认情况下，agent 命令是 dry-run/stub 编排。`--execute` 会对已配置的 executor boundary 关闭 dry-run，但这一层仍然只是 Agent Host，不是模型 provider。

## API Surface

HTTP API 暴露以下接口：

- `GET /health`
- `GET /status`
- `GET /jobs/{job_id}`
- `POST /queue/clear`
- `POST /stop`
- `POST /regenerate-world`
- `POST /announce`
- `POST /save`
- `POST /rollback`
- `POST /reset`
- `POST /skip`
- `POST /players/gather`
- `POST /prefabs/count`
- `POST /tags/count`
- `WS /ws/chat`

事实状态和事件通过 API 的 status、job、health 和 chat endpoints 向外流出。会修改服务器状态的操作由 API runtime boundary 排队或执行。

## 开发

```bash
uv sync --dev
uv run python -m compileall src tests
uv run pytest
```

真实 DST 端到端测试需要显式 opt-in：

```bash
DST_SAY_PAL_REAL_E2E=1 uv run pytest -m e2e
```

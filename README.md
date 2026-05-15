# dst-say-pal

`dst-say-pal` 是饥荒联机版（Don't Starve Together）的游戏助手型Agent。项目拆分为三个协作组件：

- **API**：拥有服务器运行时边界。它负责监督 DST 进程，暴露 admin/server 状态、job 和原始日志流，并接收经过批准的控制请求。
- **MCP**：向 MCP 客户端暴露一组很小的工具接口。工具通过共享的 control client 调用 HTTP API；MCP 层不直接执行 Lua，也不直接接触服务器进程。
- **Agent**：Agent Host 编排层。它使用内部 Message Bus 分发事件给插件，插件通过 runtime capabilities 调用受控 API 能力。它不是模型 provider，也不内置 LLM 服务。

Python import package 是 `dst_say_pal`；Python distribution 和 CLI 命令名使用 `dst-say-pal`。

## 安装

在仓库根目录使用 `uv`：

```bash
uv sync --dev
```

如果在其他环境中只做运行时安装，按普通 Python 包安装即可，并提供与 `dst_say_pal_api.json.example` 匹配的配置文件。

## 配置

API 默认从项目根目录的 `dst_api_config.json` 加载 JSON 配置。仓库提供 `dst_say_pal_api.json.example` 作为示例；也可以显式传入任意配置文件：

```bash
uv run dst-say-pal-api serve --config dst_say_pal_api.json
```

示例：

```json
{
  "install_dir": "~/.local/share/Steam/steamapps/common/Don't Starve Together Dedicated Server",
  "steamcmd_dir": "~/.local/share/Steam/steamcmd",
  "klei_dir": "~/.klei/DoNotStarveTogether",
  "cluster": "Cluster_1",
  "shard": "Master",
  "host": "127.0.0.1",
  "port": 8765,
  "auto_start_server": true,
  "fix_server_workshop": true,
  "setup_mods": true
}
```

字段说明：

- `install_dir`：DST dedicated server 安装目录，默认 `~/.local/share/Steam/steamapps/common/Don't Starve Together Dedicated Server`。
- `steamcmd_dir`：SteamCMD 目录，默认 `~/.local/share/Steam/steamcmd`。API 会在该目录下查找 `steamcmd.sh`，并从 `linux64/steamclient.so` 和 `linux32/steamclient.so` 修复 Workshop 依赖。包管理器版 Steam 通常使用默认路径；独立 SteamCMD 可设为类似 `/home/steam/steamcmd-standalone`。
- `klei_dir`：包含 cluster 数据的 Klei 数据目录。
- `cluster`：`klei_dir` 下的 cluster 目录名。
- `shard`：shard 名称，通常是 `Master` 或 `Caves`。
- `host`：HTTP API 绑定地址。
- `port`：HTTP API 绑定端口。
- `auto_start_server`：API 启动时是否自动启动 DST Server，默认 `true`。设为 `false` 时 API 控制面会先上线，之后通过 `start` 控制命令启动 Server。
- `fix_server_workshop`：启动 DST Server 前是否修复 Workshop 依赖的 `steamclient.so`，默认 `true`。设为 `false` 或使用 `--no-fix-server-workshop` 可关闭。
- `setup_mods`：启动 DST Server 前是否生成 MOD setup 文件，默认 `true`。设为 `false` 或使用 `--no-setup-mods` 可关闭。

带 `DST_SAY_PAL_` 前缀的环境变量会覆盖配置文件中的值：

```bash
DST_SAY_PAL_INSTALL_DIR=/srv/dst/server
DST_SAY_PAL_KLEI_DIR=/srv/dst/klei
DST_SAY_PAL_CLUSTER=Cluster_1
DST_SAY_PAL_SHARD=Master
DST_SAY_PAL_HOST=127.0.0.1
DST_SAY_PAL_PORT=8765
DST_SAY_PAL_AUTO_START_SERVER=true
DST_SAY_PAL_STEAMCMD_DIR=/home/steam/steamcmd-standalone
DST_SAY_PAL_FIX_SERVER_WORKSHOP=true
DST_SAY_PAL_SETUP_MODS=true
```

MCP server 连接配置使用：

```bash
DST_SAY_PAL_MCP_BASE_URL=http://127.0.0.1:8765
DST_SAY_PAL_MCP_TIMEOUT=420
```

## 命令

启动 API server：

```bash
uv run dst-say-pal-api serve --config dst_say_pal_api.json
```

API 命令参数可以覆盖配置文件中的值：

```bash
uv run dst-say-pal-api serve \
  --config dst_say_pal_api.json \
  --host 127.0.0.1 \
  --port 8765 \
  --cluster Cluster_1 \
  --shard Master \
  --steamcmd-dir ~/.local/share/Steam/steamcmd
```

安装维护接口会根据 `install_dir` 判断安装布局：

- 如果 `${install_dir}/steamapps/appmanifest_343050.acf` 存在，视为 `forced_install`，更新时会传入 `+force_install_dir <install_dir>`。
- 如果 `install_dir` 位于 `steamapps/common` 下，视为 `steam_default_library`，更新时不传入 `+force_install_dir`。
- 如果不属于默认库布局且 manifest 尚不存在，更新时视为 `forced_install_target`，会传入 `+force_install_dir <install_dir>`。
- `GET /admin/server-version` 只读取上述 manifest 位置，不会从 `steamcmd_dir` 或其他 Steam library root fallback。

如果只启动 API 控制面而不立即启动 DST Server：

```bash
uv run dst-say-pal-api serve --config dst_say_pal_api.json --no-auto-start-server
```

使用手动 HTTP client：

```bash
uv run dst-say-pal-client status
uv run dst-say-pal-client start
uv run dst-say-pal-client announce "Server restart in five minutes"
uv run dst-say-pal-client save
uv run dst-say-pal-client rollback --days 1
uv run dst-say-pal-client regenerate-world
```

除 `start` 和 `stop` 外，依赖在线 Server 的命令不会隐式启动 DST Server；如果 Server 未运行，客户端会收到 `server_unavailable` 错误。client 还支持 `clear-queue`、`job`、`reset`、`stop`、`skip`、`gather-players`、`count-prefabs` 和 `count-tagged`。可以通过 `--base-url` 和 `--timeout` 指向非默认 API：

```bash
uv run dst-say-pal-client --base-url http://127.0.0.1:8765 --timeout 30 status
```

运行 MCP stdio adapter：

```bash
uv run dst-say-pal-mcp --base-url http://127.0.0.1:8765 --timeout 420
```

已注册的 MCP tools 包括 `dst_status`、`dst_start`、`dst_regenerate_world`、`dst_announce`、`dst_save` 和 `dst_rollback`。

运行 Agent Host：

```bash
uv run dst-say-pal-agent --config agent_config.json
uv run dst-say-pal-agent --config agent_config.json --log-level DEBUG
```

Agent Host 使用 JSON 配置文件启动。仓库提供 `agent_config.json.example` 作为起点；运行时配置只保留 config path 和 logging verbosity 这类顶层 CLI 选项。

Agent Host 始终使用内部 `AgentEventBus` 和 bus-native 插件 runtime。Event Bus 使用进程内有界队列，不需要外部 broker，只负责事件入队、订阅分发和插件 ACK 记录。插件需要调用本地控制 API 时，通过 `runtime.capabilities` 使用明确的能力方法，而不是让 Bus 解释插件返回值并代为执行动作。旧的 AgentPolicy、MCP-style action executor、dry-run executor 路径已经移除；Agent JSON config 也不再提供 `dry_run`、`action_allowlist` 或 mutating action policy 这类顶层策略字段。插件通过 JSON `plugins` 数组启用；`type` 必须来自内置 registry，不支持外部 Python 模块、import path、entry point 或文件路径加载。

Agent 运行状态只保存在当前进程内，不再读取或写入运行状态文件。进程重启后，已处理事件 ID、事件源 cursor、cooldown 和 audit history 都不会恢复；chat log stream 和 server log stream 默认都从订阅建立后产生的新日志开始发布事件。

最小配置示例：

```json
{
  "api_base_url": "http://127.0.0.1:8765",
  "message_bus": {
    "queue_size": 100,
    "overflow_policy": "reject",
    "plugin_timeout_seconds": 5.0,
    "drain_on_shutdown": true
  },
  "plugins": [
    {"type": "server_chat_log_source", "enabled": true},
    {"type": "server_log_source", "enabled": true},
    {"type": "chat_command_rules", "enabled": true},
    {
      "type": "server_update_check",
      "enabled": true,
      "update_policy": "when_stopped"
    }
  ]
}
```

Event Bus 聊天源会把玩家 `[Say]` 行解析为 `chat.message`，把已知系统聊天公告解析为 `chat.system.*` 事件族：

- `chat.system.join`
- `chat.system.leave`
- `chat.system.death`
- `chat.system.skin`
- `chat.system.uncategorized`

未匹配玩家聊天或已知系统公告的 raw chat log 行会作为 `chat.system.uncategorized` 下发；Agent Host 不对这些 raw line 做噪声、无关或空行判断。插件可以订阅 `chat.system.*` 接收所有系统聊天事件，也可以订阅 `chat.system.join`、`chat.system.leave`、`chat.system.death`、`chat.system.skin` 或 `chat.system.uncategorized` 等具体事件类型。默认 chat command rules 仍只处理 `chat.message`，不会处理系统聊天事件。`message_bus.plugin_timeout_seconds` 只限制插件对事件投递的 ACK 响应时间；插件后续的后台工作、能力调用或事件发布不属于这个超时窗口。

内置插件包括：

- `server_chat_log_source`：从受控 API chat log stream 发布 chat events。
- `server_log_source`：从受控 API server log stream 发布 server log events。
- `chat_command_rules`：确定性匹配事件，例如 `!status` 聊天命令；支持的内置动作通过 runtime capabilities 执行。
- `llm_decision`：通过配置的 decision provider 生成诊断 ACK 和结构化日志，不再通过 Bus 触发动作执行。
- `server_update_check`：检测 DST Dedicated Server public build id，并按策略通知或更新。

`server_update_check` 的 `update_policy` 支持：

- `announce_only`：只按间隔向服务器 announce 版本过期，不执行 stop、update-server 或 start。
- `when_stopped`：服务器运行时只 announce；检测到 server stopped 后调用 `/admin/update-server`。
- `autorestart`：发送倒计时 announce，stop server，执行 update-server，随后 start server。

`server_update_check` 只支持 DST Dedicated Server app id `343050`。插件不会直接运行 SteamCMD、shell 命令或修改安装目录；更新动作通过本地控制 API `/admin/update-server` 执行，仍受 API 侧 server stopped 约束保护。

Agent Host 主要配置字段和本地开发默认值：

- `api_base_url`：本地控制 API base URL，默认 `http://127.0.0.1:8765`。
- `message_bus.queue_size`：Event Bus 有界队列大小，默认 `100`。
- `message_bus.overflow_policy`：队列满时的策略，支持 `reject`、`drop_oldest`、`drop_newest`，默认 `reject`。
- `message_bus.plugin_timeout_seconds`：单条消息 ACK callback 超时时间，默认 `5.0` 秒。
- `message_bus.drain_on_shutdown`：关闭时是否 drain pending events，默认 `true`。
- `plugins[*].type`：内置插件类型。
- `plugins[*].enabled`：是否启用该插件，省略时默认 `true`。
- 插件专用字段保留在对应 `plugins` 数组项内，不放在 JSON 顶层，也不通过 CLI flags 配置。

## API Surface

HTTP API 暴露以下接口：

- `GET /admin/health`
- `POST /admin/reload`
- `GET /admin/server-version`
- `POST /admin/update-server`
- `GET /server/status`
- `POST /server/start`
- `POST /server/stop`
- `POST /server/regenerate-world`
- `POST /server/announce`
- `POST /server/save`
- `POST /server/rollback`
- `POST /server/reset`
- `POST /server/skip`
- `POST /server/players/gather`
- `POST /server/prefabs/count`
- `POST /server/tags/count`
- `GET /server/jobs/{job_id}`
- `POST /server/jobs/clear`
- `GET /server/logs/server`
- `GET /server/logs/chat`
- `WS /server/stream/logs/server`
- `WS /server/stream/logs/chat`

事实状态和事件通过 API 的 admin、server status、job 和 raw log endpoints 向外流出。Raw chat log API 只返回或推送原始日志行，不解析聊天内容，也不提供解析后的 chat event endpoint；系统聊天事件解析发生在 Agent Host 的 Event Bus 聊天源中。会修改服务器状态的操作由 API runtime boundary 排队或执行。

`GET /admin/server-version` 读取本地 DST Dedicated Server manifest 并返回 `app_id`、`build_id`、`install_dir`、`manifest_path` 和 `installationLayout`。manifest 缺失或无效时返回稳定错误；与维护操作竞争时返回 `423 Locked`。

`POST /admin/update-server` 用固定 Steam app id `343050` 更新 DST Dedicated Server。该接口不接受 app id、credentials、命令或 shell 片段；调用时 DST Server 必须处于 `stopped` 状态，否则返回 `409 server_not_stopped`。API 使用 `${steamcmd_dir}/steamcmd.sh` 运行 `+login anonymous +app_update 343050 +quit`，必要时在 `+login anonymous` 前加入 `+force_install_dir <install_dir>`。响应包含 `installationLayout`、`forceInstallDirIncluded`、`steamcmd_dir` 和 `lock_paths`；`lock_paths` 包含 `steamcmd_dir` 与 `install_dir` 对应的维护锁路径。HTTP 响应中的 `output_tail` 是过滤后的限长诊断输出，会移除高频 SteamCMD 进度行；完整 SteamCMD 输出会写入 API 进程控制台并逐行带 `DEBUG:` 前缀。

维护锁冲突使用 `423 Locked`。响应体的 `detail` 包含 `type: "resource_locked"`、`locked_resource`、`retryable: true`、`retry_after_seconds`、`lock_path` 和 `message`；HTTP 头会设置 `Retry-After`，客户端应在该时间后重试。

API 转发 DST Server console output 和 SteamCMD output 到控制台时使用 `DEBUG:` 前缀，以便和 API 自身的 `INFO:` access log 区分。该前缀不写入 DST raw log 文件，也不会出现在 HTTP `output_tail` 字段中。

API runtime 注入到 DST 日志中的内部 marker 使用 `API` 命名，例如 `__API_BEGIN__`、`__API_RESULT__`、`__API_RETURN__`、`__API_HEALTH__` 和 `__API_READY__`，命令 ID 使用 `api_` 前缀。MCP stdio adapter、MCP tool 名称和外部 MCP 配置命名保持不变。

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

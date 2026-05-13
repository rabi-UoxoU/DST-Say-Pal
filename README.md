# dst-say-pal

`dst-say-pal` 是饥荒联机版（Don't Starve Together）的游戏助手型Agent。项目拆分为三个协作组件：

- **API**：拥有服务器运行时边界。它负责监督 DST 进程，暴露 admin/server 状态、job 和原始日志流，并接收经过批准的控制请求。
- **MCP**：向 MCP 客户端暴露一组很小的工具接口。工具通过共享的 control client 调用 HTTP API；MCP 层不直接执行 Lua，也不直接接触服务器进程。
- **Agent**：Agent Host 编排层。它把候选事件转换为经过策略检查的决策，并可选择触发 MCP 动作。它不是模型 provider，也不内置 LLM 服务。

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
uv run dst-say-pal-agent
uv run dst-say-pal-agent --enable-periodic-observation
uv run dst-say-pal-agent --disable-chat-trigger --enable-periodic-observation
uv run dst-say-pal-agent --enable-event-bus
uv run dst-say-pal-agent --enable-event-bus --event-queue-size 200 --event-overflow-policy drop_oldest
```

`run` 是默认模式，用于 long-running Agent Host 编排。未启用 Event Bus 时，它保持兼容的候选事件 pipeline：从 API raw chat log stream 和可选 periodic observation 触发事件，经过 Agent policy、decision provider 和 executor boundary 后才会调用已批准的 MCP-equivalent 动作。

启用 `--enable-event-bus` 后，Agent Host 会启动内部 `AgentEventBus`、聊天事件源和插件 runtime，并常驻运行直到进程取消。Event Bus 使用进程内有界队列，不需要外部 broker。聊天源会订阅 `/server/stream/logs/chat` 的原始 `server_chat_log.txt` 行流，并在 Agent Host 内解析为 Agent Event；server log 源会通过受控 API stream/polling endpoint 接入。Agent Host 不应直接读取任意本地 `server_log.txt` 路径。

Event Bus 聊天源会把玩家 `[Say]` 行解析为 `chat.message`，把已知系统聊天公告解析为 `chat.system.*` 事件族：

- `chat.system.join`
- `chat.system.leave`
- `chat.system.death`
- `chat.system.skin`
- `chat.system.uncategorized`

未匹配玩家聊天或已知系统公告的 raw chat log 行会作为 `chat.system.uncategorized` 下发；Agent Host 不对这些 raw line 做噪声、无关或空行判断。插件可以订阅 `chat.system.*` 接收所有系统聊天事件，也可以订阅 `chat.system.join`、`chat.system.leave`、`chat.system.death`、`chat.system.skin` 或 `chat.system.uncategorized` 等具体事件类型。默认 chat command rules 仍只处理 `chat.message`，不会处理系统聊天事件。

插件分两类：

- 规则插件：确定性匹配事件。例如默认规则插件支持 `!status` 聊天命令并返回 `ProposedAction("dst_status", {})`。
- LLM 插件：通过配置的 `ModelDecisionProvider` 决策，并把模型 no-action/action/malformed response 转成 `NoAction`、`ProposedAction` 或 `AuditOnly`。

插件只返回结构化结果，不能拿到 executor/control client，也不能直接执行动作。所有 `ProposedAction` 仍必须经过 `AgentPolicy` 和 `MCPActionExecutor`/`ControlClientActionExecutor`；`NoAction` 和 `AuditOnly` 只写入审计。

运行 diagnostic/stub mode：

```bash
uv run dst-say-pal-agent --mode diagnostic
uv run dst-say-pal-agent --mode diagnostic --action dst_status
uv run dst-say-pal-agent --mode diagnostic --action none
uv run dst-say-pal-agent --mode diagnostic --action dst_announce --announce-message "Hello from the agent host"
```

diagnostic mode 使用本地 `FakeDecisionProvider` 和 `FakeMCPActionExecutor` 构造单次候选事件，适合验证 Agent Host policy、decision parsing、audit 和 dry-run 执行结果，不需要真实 DST server 或 MCP server。

Agent Host 默认是 dry-run：

```bash
uv run dst-say-pal-agent --mode diagnostic --action dst_status
uv run dst-say-pal-agent --mode diagnostic --action dst_announce --announce-message "Hello from the agent host"
uv run dst-say-pal-agent --mode diagnostic --execute --action dst_announce --announce-message "Execute through configured executor"
```

默认情况下，agent 命令不会执行会修改服务器状态的动作。`--execute` 只关闭 Agent policy 的 dry-run guard；动作仍必须在 allowlist 内，并通过 executor boundary 的参数校验和 API control client。Agent Host 不直接导入 runtime manager，不直接接触 DST 进程，也不暴露任意 Lua 执行能力。

Agent Host 主要配置字段和本地开发默认值：

- `api_base_url` / `--api-base-url`：API base URL，默认 `http://127.0.0.1:8765`。
- `enable_chat_trigger` / `--enable-chat-trigger`、`--disable-chat-trigger`：是否启用 chat stream trigger，默认启用。
- `enable_periodic_observation` / `--enable-periodic-observation`、`--disable-periodic-observation`：是否启用周期性 status observation，默认关闭。
- `enable_event_bus` / `--enable-event-bus`、`--disable-event-bus`：是否启用 Event Bus runtime，默认关闭。
- `enable_chat_source` / `--enable-chat-source`、`--disable-chat-source`：Event Bus runtime 下是否启用 `/server/stream/logs/chat` raw chat log 源，默认启用。
- `enable_server_log_source` / `--enable-server-log-source`、`--disable-server-log-source`：预留给未来 server log API 源，默认关闭；当前实现提供 provider protocol 和 fake provider 用于测试。
- `event_queue_size` / `--event-queue-size`：Event Bus 有界队列大小，默认 `100`。
- `event_overflow_policy` / `--event-overflow-policy`：队列满时的策略，支持 `reject`、`drop_oldest`、`drop_newest`，默认 `reject`。
- `plugin_timeout_seconds` / `--plugin-timeout-seconds`：单个插件处理超时时间，默认 `5.0` 秒。
- `drain_event_bus_on_shutdown` / `--drain-event-bus-on-shutdown`、`--cancel-event-bus-on-shutdown`：关闭时是否 drain pending events，默认 drain。
- `enable_rule_plugins` / `--enable-rule-plugins`、`--disable-rule-plugins`：是否启用内置规则插件，默认启用。
- `enable_llm_plugin` / `--enable-llm-plugin`、`--disable-llm-plugin`：是否启用 LLM 决策插件，默认关闭；需要提供真实 provider 才适合生产使用。
- `observation_interval_seconds` / `--observation-interval-seconds`：周期性 observation 间隔，默认 `30.0` 秒。
- `sustained_unhealthy_seconds` / `--sustained-unhealthy-seconds`：健康状态持续异常多久后生成 observation event，默认 `60.0` 秒。
- `cooldown_seconds` / `--cooldown-seconds`：动作冷却时间，默认 `30.0` 秒。
- `dry_run` / `--dry-run`、`--execute`：是否只产生 dry-run execution result，默认 `true`。
- `mutating_actions_disabled` / `--disable-mutating-actions`、`--allow-mutating-actions`：是否禁用会修改服务器状态的动作，默认 `false`。
- `state_path` / `--state-path`：可选 JSON 状态文件路径；默认不持久化，使用内存状态。
- `action_allowlist` / `--action-allowlist`：允许的动作名，默认 `dst_announce,dst_start,dst_status`。
- `ignored_players`、`ignored_messages`、`ignored_categories`：事件过滤配置，默认空。
- `sensitive_action_policy`、`authorized_players`、`player_roles`、`authorized_roles`：敏感动作授权配置，默认空。
- `max_actions_per_window`、`action_frequency_window_seconds`：动作频率限制，默认不限制动作数量，窗口为 `60.0` 秒。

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

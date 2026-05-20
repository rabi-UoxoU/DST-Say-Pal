# Agent Host

Agent Host 是 `dst-say-pal` 的编排层。它使用内部 `AgentEventBus` 分发事件给插件，插件通过 `runtime.capabilities` 调用受控 API 能力。Agent Host 不是 model provider，也不内置 LLM service。

## 启动

运行 Agent Host：

```bash
uv run dst-say-pal-agent --config agent_config.json
uv run dst-say-pal-agent --config agent_config.json --log-level DEBUG
```

Agent Host 使用 JSON 配置文件启动。仓库提供 `agent_config.json.example` 作为起点；运行时配置只保留 config path 和 logging verbosity 这类顶层 CLI 选项。

## 最小配置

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
      "settings": {
        "update_policy": "when_stopped"
      }
    }
  ]
}
```

## Event Bus 和插件 runtime

Agent Host 始终使用内部 `AgentEventBus` 和 bus-native 插件 runtime。Event Bus 使用进程内有界队列，不需要外部 broker，只负责事件入队、订阅分发和插件 ACK 记录。

插件需要调用本地控制 API 时，通过 `runtime.capabilities` 使用明确的能力方法，而不是让 Bus 解释插件返回值并代为执行动作。旧的 `AgentPolicy`、MCP-style action executor、dry-run executor 路径已经移除；Agent JSON config 也不再提供 `dry_run`、`action_allowlist` 或 mutating action policy 这类顶层策略字段。

插件通过 JSON `plugins` 数组启用；`type` 必须来自内置 registry，不支持外部 Python 模块、import path、entry point 或文件路径加载。

`message_bus.plugin_timeout_seconds` 只限制插件对事件投递的 ACK 响应时间；插件后续的后台工作、能力调用或事件发布不属于这个超时窗口。

## 运行状态

Agent 运行状态只保存在当前进程内，不再读取或写入运行状态文件。进程重启后，已处理事件 ID、事件源 cursor、cooldown 和 audit history 都不会恢复；chat log stream 和 server log stream 默认都从订阅建立后产生的新日志开始发布事件。

## Chat event 分类

Event Bus 聊天源会把玩家 `[Say]` 行解析为 `chat.message`，把已知系统聊天公告解析为 `chat.system.*` 事件族：

- `chat.system.join`
- `chat.system.leave`
- `chat.system.death`
- `chat.system.skin`
- `chat.system.uncategorized`

未匹配玩家聊天或已知系统公告的 raw chat log 行会作为 `chat.system.uncategorized` 下发；Agent Host 不对这些 raw line 做噪声、无关或空行判断。

插件可以订阅 `chat.system.*` 接收所有系统聊天事件，也可以订阅 `chat.system.join`、`chat.system.leave`、`chat.system.death`、`chat.system.skin` 或 `chat.system.uncategorized` 等具体事件类型。默认 chat command rules 仍只处理 `chat.message`，不会处理系统聊天事件。

Raw chat log API 只返回或推送原始日志行，不解析聊天内容，也不提供解析后的 chat event endpoint；系统聊天事件解析发生在 Agent Host 的 Event Bus 聊天源中。

## 内置插件

内置插件包括：

- `server_chat_log_source`：从受控 API chat log stream 发布 chat events。
- `server_log_source`：从受控 API server log stream 发布 server log events。
- `chat_command_rules`：确定性匹配事件，例如 `!status` 聊天命令；支持的内置动作通过 runtime capabilities 执行。
- `server_update_check`：检测 DST Dedicated Server public build id，并按策略通知或更新。

## `server_update_check`

`server_update_check` 的 `update_policy` 支持：

- `announce_only`：只按间隔向服务器 announce 版本过期，不执行 stop、update-server 或 start。
- `when_stopped`：服务器运行时只 announce；检测到 server stopped 后调用 `/admin/update-server`。
- `autorestart`：发送倒计时 announce，stop server，执行 update-server，随后 start server。

`server_update_check` 只支持 DST Dedicated Server app id `343050`。插件不会直接运行 SteamCMD、shell 命令或修改安装目录；更新动作通过本地控制 API `/admin/update-server` 执行，仍受 API 侧 server stopped 约束保护。维护接口、SteamCMD 调用和 maintenance lock 的详细语义见 [维护文档](maintenance.md)。

## 配置字段

Agent Host 主要配置字段和本地开发默认值：

- `api_base_url`：本地控制 API base URL，默认 `http://127.0.0.1:8765`。
- `message_bus.queue_size`：Event Bus 有界队列大小，默认 `100`。
- `message_bus.overflow_policy`：队列满时的策略，支持 `reject`、`drop_oldest`、`drop_newest`，默认 `reject`。
- `message_bus.plugin_timeout_seconds`：单条消息 ACK callback 超时时间，默认 `5.0` 秒。
- `message_bus.drain_on_shutdown`：关闭时是否 drain pending events，默认 `true`。
- `plugins[*].type`：内置插件类型。
- `plugins[*].enabled`：是否启用该插件，省略时默认 `true`。
- `plugins[*].settings`：插件专用配置对象；插件项除 `type`、`enabled`、`settings` 外不支持其他顶层字段。

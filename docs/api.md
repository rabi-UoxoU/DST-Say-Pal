# HTTP API

HTTP API 是 `dst-say-pal` 的本地控制边界。它暴露 admin、server status、job 和 raw log endpoints，用于向外提供事实状态和事件；会修改服务器状态的操作由 API runtime boundary 排队或执行。

维护相关接口的安装布局、SteamCMD 调用和锁语义见 [维护接口](maintenance.md)。

## Endpoint 列表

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

## Runtime 边界

admin、server status、job 和 raw log endpoints 负责暴露事实状态和事件：

- admin endpoints 提供健康检查、配置重载、服务器版本读取和服务器安装更新入口。
- server status endpoints 提供 DST Server 的运行状态，并接收经过 API 控制边界处理的 server 操作请求。
- job endpoints 提供异步或排队操作的 job 状态查询与队列清理。
- raw log endpoints 提供 DST Server 原始日志和原始聊天日志的读取或推送。

除 `start` 和 `stop` 外，依赖在线 Server 的控制命令不会隐式启动 DST Server；如果 Server 未运行，客户端会收到 `server_unavailable` 错误。

## Raw Log 和 Chat Event

Raw chat log API 只返回或推送原始日志行，不解析聊天内容，也不提供解析后的 chat event endpoint。

聊天事件解析发生在 Agent Host 的 Event Bus 聊天源中。Agent Host 会把玩家 `[Say]` 行解析为 `chat.message`，把已知系统聊天公告解析为 `chat.system.*` 事件族；未匹配的 raw chat log 行会作为 `chat.system.uncategorized` 下发。

## Server Version 和 Update

`GET /admin/server-version` 读取本地 DST Dedicated Server manifest，并返回 `app_id`、`build_id`、`install_dir`、`manifest_path` 和 `installationLayout`。manifest 缺失或无效时返回稳定错误；与维护操作竞争时返回 `423 Locked`。

`POST /admin/update-server` 使用固定 Steam app id `343050` 更新 DST Dedicated Server。该接口不接受 app id、credentials、命令或 shell 片段；调用时 DST Server 必须处于 `stopped` 状态，否则返回 `409 server_not_stopped`。完整行为见 [维护接口](maintenance.md)。

## Console Output Prefix

API 转发 DST Server console output 和 SteamCMD output 到控制台时使用 `DEBUG:` 前缀，以便和 API 自身的 `INFO:` access log 区分。

该前缀不写入 DST raw log 文件，也不会出现在 HTTP `output_tail` 字段中。SteamCMD `output_tail` 的过滤和维护诊断说明见 [维护接口](maintenance.md#output-tail-和-debug-prefix)。

## API Marker 命名

API runtime 注入到 DST 日志中的内部 marker 使用 `API` 命名，例如：

- `__API_BEGIN__`
- `__API_RESULT__`
- `__API_RETURN__`
- `__API_HEALTH__`
- `__API_READY__`

命令 ID 使用 `api_` 前缀。

MCP stdio adapter、MCP tool 名称和外部 MCP 配置命名保持不变。

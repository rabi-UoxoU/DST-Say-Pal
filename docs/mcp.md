# MCP

MCP 层向 MCP 客户端暴露一组很小的工具接口。工具通过共享的 control client 调用 HTTP API；MCP 层不直接执行 Lua，也不直接接触服务器进程。

MCP server 连接环境变量见 [配置文档](configuration.md#mcp-连接环境变量)。

## 启动 stdio adapter

运行 MCP stdio adapter：

```bash
uv run dst-say-pal-mcp --base-url http://127.0.0.1:8765 --timeout 420
```

`--base-url` 指向本地 API server，`--timeout` 用于设置请求超时时间。

## 已注册 MCP tools

当前已注册的 MCP tools 包括：

- `dst_status`
- `dst_start`
- `dst_regenerate_world`
- `dst_announce`
- `dst_save`
- `dst_rollback`

# 文档索引

`dst-say-pal` 的详细文档统一放在本目录下。根目录 `README.md` 只保留项目整体介绍和最小启动入口；需要查看具体用法时，从这里进入对应主题页。

## 主题页

- [安装](installation.md)：本地开发安装、运行时安装方式，以及配置文件准备入口。
- [配置](configuration.md)：API 配置文件、配置字段、`DST_SAY_PAL_` 环境变量覆盖和 MCP 连接环境变量。
- [命令](cli.md)：API server、手动 HTTP client 和常用 CLI 命令。
- [HTTP API](api.md)：HTTP API surface、server 状态、job、raw log endpoint 和 API runtime 边界。
- [MCP](mcp.md)：MCP stdio adapter 启动方式和已注册 MCP tools。
- [Agent Host](agent-host.md)：Agent Host、Event Bus、插件 runtime、内置插件和 Agent JSON config。
- [维护操作](maintenance.md)：DST server 安装布局、server version、update server、SteamCMD 和 maintenance lock 语义。
- [开发](development.md)：开发环境同步、编译检查、测试命令和真实 DST e2e opt-in。

## 阅读路径

首次配置本项目时，建议先阅读 [安装](installation.md)，再进入 [配置](configuration.md)。如果只需要启动或调用现有服务，可以直接查看 [命令](cli.md)、[HTTP API](api.md) 或 [MCP](mcp.md)。

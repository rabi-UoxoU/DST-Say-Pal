# 配置

API 默认从项目根目录的 `dst_api_config.json` 加载 JSON 配置。仓库提供 `api_config.json.example` 作为示例；也可以显式传入任意配置文件：

```bash
uv run dst-say-pal-api serve --config api_config.json
```

## JSON 示例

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

## 字段说明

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

## 环境变量覆盖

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

## MCP 连接环境变量

MCP server 连接配置使用：

```bash
DST_SAY_PAL_MCP_BASE_URL=http://127.0.0.1:8765
DST_SAY_PAL_MCP_TIMEOUT=420
```

其中 `DST_SAY_PAL_MCP_BASE_URL` 指向本地控制 API base URL，`DST_SAY_PAL_MCP_TIMEOUT` 控制 MCP 调用等待 API 响应的超时时间。

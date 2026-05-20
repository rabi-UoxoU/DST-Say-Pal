# 维护接口

维护接口负责读取 DST Dedicated Server 本地版本信息，并在受控条件下通过 SteamCMD 更新服务器安装。相关 HTTP endpoint 也列在 [HTTP API](api.md) 中。

## Install Dir Layout 判断

安装维护接口会根据 `install_dir` 判断安装布局：

- 如果 `${install_dir}/steamapps/appmanifest_343050.acf` 存在，视为 `forced_install`，更新时会传入 `+force_install_dir <install_dir>`。
- 如果 `install_dir` 位于 `steamapps/common` 下，视为 `steam_default_library`，更新时不传入 `+force_install_dir`。
- 如果不属于默认库布局且 manifest 尚不存在，更新时视为 `forced_install_target`，会传入 `+force_install_dir <install_dir>`。

`GET /admin/server-version` 只读取上述 manifest 位置，不会从 `steamcmd_dir` 或其他 Steam library root fallback。

## `GET /admin/server-version`

`GET /admin/server-version` 读取本地 DST Dedicated Server manifest，并返回：

- `app_id`
- `build_id`
- `install_dir`
- `manifest_path`
- `installationLayout`

manifest 缺失或无效时返回稳定错误。与维护操作竞争时返回 `423 Locked`，客户端应按响应中的 retry 语义稍后重试。

## `POST /admin/update-server`

`POST /admin/update-server` 用固定 Steam app id `343050` 更新 DST Dedicated Server。

该接口有以下边界：

- 不接受 app id。
- 不接受 credentials。
- 不接受命令或 shell 片段。
- 调用时 DST Server 必须处于 `stopped` 状态。

如果 DST Server 未停止，接口返回 `409 server_not_stopped`。

API 使用 `${steamcmd_dir}/steamcmd.sh` 运行 SteamCMD，并执行：

```text
+login anonymous +app_update 343050 +quit
```

必要时，API 会在 `+login anonymous` 前加入：

```text
+force_install_dir <install_dir>
```

是否加入 `+force_install_dir <install_dir>` 由 [Install Dir Layout 判断](#install-dir-layout-判断) 决定。

响应包含：

- `installationLayout`
- `forceInstallDirIncluded`
- `steamcmd_dir`
- `lock_paths`

`lock_paths` 包含 `steamcmd_dir` 与 `install_dir` 对应的维护锁路径。

## SteamCMD Invocation Constraints

API 只通过配置中的 `steamcmd_dir` 查找并运行 `${steamcmd_dir}/steamcmd.sh`。更新命令固定为 DST Dedicated Server app id `343050` 的 anonymous update，不允许调用方注入额外 SteamCMD 参数、shell 命令、credentials 或其他 app id。

`steamcmd_dir` 默认值和相关配置字段见配置文档；如果使用独立 SteamCMD，可将 `steamcmd_dir` 指向对应目录。

## Maintenance Lock

维护锁冲突使用 `423 Locked`。

响应体的 `detail` 包含：

- `type: "resource_locked"`
- `locked_resource`
- `retryable: true`
- `retry_after_seconds`
- `lock_path`
- `message`

HTTP 头会设置 `Retry-After`，客户端应在该时间后重试。

`GET /admin/server-version` 与 `POST /admin/update-server` 都会受维护锁保护，避免在读取 manifest 或执行 SteamCMD 更新时与其他维护操作竞争。

## Output Tail 和 DEBUG Prefix

`POST /admin/update-server` 响应中的 `output_tail` 是过滤后的限长诊断输出，会移除高频 SteamCMD 进度行。

完整 SteamCMD 输出会写入 API 进程控制台，并逐行带 `DEBUG:` 前缀。API 转发 DST Server console output 到控制台时也使用 `DEBUG:` 前缀，以便和 API 自身的 `INFO:` access log 区分。

`DEBUG:` 前缀不写入 DST raw log 文件，也不会出现在 HTTP `output_tail` 字段中。

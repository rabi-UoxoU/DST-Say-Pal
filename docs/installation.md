# 安装

## 本地开发安装

在仓库根目录使用 `uv` 同步开发环境：

```bash
uv sync --dev
```

该命令会安装项目和开发依赖，适合本地运行 CLI、执行检查和运行测试。

## 运行时安装

如果在其他环境中只做运行时安装，按普通 Python 包安装即可。运行 API server 时需要同时提供与 `api_config.json.example` 匹配的 JSON 配置文件。

配置文件的加载规则、字段说明和环境变量覆盖见 [配置](configuration.md)。

# 开发

在仓库根目录同步开发依赖：

```bash
uv sync --dev
```

常用本地验证命令：

```bash
uv run python -m compileall src tests
uv run pytest
```

真实 DST 端到端测试需要显式 opt-in：

```bash
DST_SAY_PAL_REAL_E2E=1 uv run pytest -m e2e
```

> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 换电站引导推荐线上特征版本演进与冷启兜底 (`charging_rec_feats`)

面向车端换电引导推荐场景的纯 Python 3.11 标准库后端特征服务。系统围绕实时电池队列流与特征算子世代管理，提供严格点时序防未来事件穿越、单条与拼批不变性聚合、Welford 零方差防除零与 OOD 拒识、四级片区历史基线冷启兜底、算子世代绑定边缘缓存门控，以及 SQLite WAL 血缘审计与原子 JSON 导出。

## 目录结构

- `configs/swap_feature_policy.json`：窗口边界、时间栅栏、Welford 物理边界、片区兜底与缓存策略配置
- `src/charging_rec_feats/core/swap_wal_db.py`：SQLite WAL 事务存储、规范摘要与同目录原子 JSON 写入
- `src/charging_rec_feats/swap_event_window/`：M1 半开窗口 `[start, end)` 聚合与单条/拼批不变性组装
- `src/charging_rec_feats/station_schema_evolver/`：M2 WAL CAS 乐观锁算子世代演进与旧版遥测无损桥接
- `src/charging_rec_feats/leakage_time_fence/`：M3 严格点时序未来事件隔离与空事件桶安全处理
- `src/charging_rec_feats/battery_norm_encoder/`：M4 Welford 零方差防除零标准化与 OOD 异常队列拒识告警
- `src/charging_rec_feats/zone_baseline_backup/`：M5 站点离线与新站冷启四级片区基线回退
- `src/charging_rec_feats/edge_cache_validator/`：M6 算子世代与超参摘要绑定的边缘缓存失效与重算门控
- `src/charging_rec_feats/swap_feature_journal/`：M7 特征批血缘审计落盘、原子 JSON 导出与零泄漏对账
- `src/charging_rec_feats/cli.py`：命令行工具（`demo` / `degraded` / `build-features` / `evolve-schema` / `journal-history`）
- `src/charging_rec_feats/server.py`：标准库 `ThreadingHTTPServer` 诊断与特征构建服务
- `sample_data/`：正常与退化/脏数据换电事件样本及片区时段历史基线

## 快速验证

### 1. 运行全套单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. 运行 CLI 示例（正常数据与退化/脏数据）

```bash
PYTHONPATH=src python3 -m charging_rec_feats.cli demo
PYTHONPATH=src python3 -m charging_rec_feats.cli degraded
```

### 3. 演进算子世代与构建特征批

```bash
PYTHONPATH=src python3 -m charging_rec_feats.cli \
  --db-path /tmp/swap_state.sqlite3 \
  evolve-schema --expected-generation 1 --schema-version v2.1 --window-sec 600 --ood-z-threshold 4.5

PYTHONPATH=src python3 -m charging_rec_feats.cli \
  --db-path /tmp/swap_state.sqlite3 \
  --export-dir /tmp/swap_exports \
  build-features --input sample_data/swap_station_events_normal.json --export
```

### 4. 启动标准库 HTTP 服务

```bash
PYTHONPATH=src python3 -m charging_rec_feats.server --host 127.0.0.1 --port 8000 --db-path /tmp/swap_state.sqlite3
```

容器部署配置位于 `Dockerfile` 与 `compose.yaml`（宿主机映射端口 `18314:8000`，兼容 Apple Silicon `linux/arm64` 与 `linux/amd64`，无需联网安装任何第三方依赖）。

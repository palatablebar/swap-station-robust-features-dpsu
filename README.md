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
- `src/charging_rec_feats/guidance_ranking/`：M8 换电站引导排序——缺报字段掩码保留与可恢复补齐、单异常读数的入口裁决（整站兜底 / 保留健康指标压低置信）、排队趋势与仓位压力计入次序并逐站可见
- `src/charging_rec_feats/cli.py`：命令行工具（`demo` / `degraded` / `guidance-demo` / `build-features` / `evolve-schema` / `journal-history`）
- `src/charging_rec_feats/server.py`：标准库 `ThreadingHTTPServer` 诊断与特征构建服务
- `sample_data/`：正常与退化/脏数据换电事件样本、引导排序反例样本（缺报/单异常/趋势压力）及片区时段历史基线

## 引导排序裁决（M8）

`build-features`（CLI `build-features`、`cli demo/degraded/guidance-demo` 与 HTTP `POST /api/features/build`）在原有 M1–M7 管线之后统一执行引导排序，裁决开关走**现特征构建入口**，优先级为：CLI/函数显式参数 > 请求体 `guidance_ranking` / `ranking_policy` 段或 `anomaly_mode` 等顶层键 > `configs/swap_feature_policy.json` 的 `guidance_ranking.anomaly_mode`（默认 `station_fallback`，与历史行为完全一致）。

两种裁决模式：

- `station_fallback`（默认）：任一读数级异常或 M4 OOD 告警命中，整站转 M5 四级片区兜底，置信度取层级值（≤0.85），异常站不可能以满置信排在前列。
- `partial_confidence`：仅当异常是**单个孤立读数**（默认 `max_isolated_anomaly_readings=1`）且仍有健康字段证据、站点非离线/新站冷启/空桶时，按字段隔离坏读数，健康读数重新等权聚合（如 `queue_length=240` 的毛刺不会把均值拖到 81），缺失/被隔离字段经“本站近期健康快照 → 片区同时段 → 邻时 → 片区全天 → 全市保守”恢复并记录 `field_provenance`；站点以新层级 `L0_PARTIAL_CONFIDENCE` 继续排序，置信度默认上限 0.8、每异常字段再降 0.05、下限 0.6（可配）。多读数异常或证据不足时自动升级为整站兜底。

缺报字段不再补零：M1 输出新增 `missing_fields` 与 `field_observed_counts` 掩码，全窗未报的规范字段从 `canonical_features` 中缺席（而非 `0.0`），下游不会把“未上报”误判为 `pack_soh_ratio=0` / `full_charged_bays=0` 而误触越界；恢复值与来源在每条推荐的 `effective_metrics` / `field_provenance` 中可追溯，原始缺报状态始终保留。

排队趋势（窗内 `queue_length` 首末差值）与仓位压力（`mean(queue_length) / max(1, mean(full_charged_bays))`）以有界 logistic 项计入 `guidance_score` 并决定最终次序；每条推荐可见 `rank`、`guidance_score`、`queue_length_trend`（别名 `queue_trend`）、`bay_pressure_index`（别名 `bay_pressure`）、`ranking_factors`（含趋势/压力分项）、`missing_fields`、`field_observed_counts`、`anomaly` 裁决块与 `rank_guard`；批次级 `ranking`（别名 `guidance_ranking`）给出生效策略、`order`、各站排名与异常站清单。缓存键绑定裁决策略摘要，两种模式不会互相命中脏缓存；原子导出与 WAL 摘要使用同一最终次序。

```bash
# 引导排序反例样本：缺报 SOH 恢复、单读数毛刺、排队趋势反转次序
PYTHONPATH=src python3 -m charging_rec_feats.cli guidance-demo
PYTHONPATH=src python3 -m charging_rec_feats.cli guidance-demo --anomaly-mode partial-confidence

# 经现特征构建入口对任意输入文件裁决单异常策略（也可用 --ranking-mode / --anomaly-strategy 别名）
PYTHONPATH=src python3 -m charging_rec_feats.cli \
  --db-path /tmp/swap_state.sqlite3 --export-dir /tmp/swap_exports \
  build-features --input sample_data/swap_station_events_guidance.json \
  --export --anomaly-mode partial-confidence
```

HTTP 等价调用：`POST /api/features/build`，请求体可带 `"anomaly_mode": "partial_confidence"` 或 `"guidance_ranking": {"anomaly_mode": "partial_confidence", "partial_confidence": 0.7}`。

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

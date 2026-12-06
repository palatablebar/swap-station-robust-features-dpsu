# 换电站引导推荐特征服务契约规范（SPEC）

## 1. 系统边界与模块依赖 DAG

系统采用严格无环有向图（DAG）分层组织，跨模块依赖仅允许经由各子包公开门面（`__init__.py`、`contracts.py`、`service.py`），禁止穿透访问兄弟子包内部算法实现文件：

```text
core.swap_wal_db (SQLite WAL + 原子 JSON 落盘)
  └── station_schema_evolver (M2: 算子世代 CAS 演进与旧版字段无损桥接)
        ├── leakage_time_fence (M3: 点时序未来事件栅栏与空桶保护)
        │     └── swap_event_window (M1: 半开窗口聚合与单条/拼批不变性)
        │           └── battery_norm_encoder (M4: Welford 零方差防除零与 OOD 拒识)
        │                 └── zone_baseline_backup (M5: 四级片区历史基线冷启兜底)
        │                       └── guidance_ranking (M8: 缺报掩码恢复 + 异常入口裁决 + 趋势/压力排序)
        ├── edge_cache_validator (M6: 世代+超参摘要缓存门控与脏缓存失效)
        └── swap_feature_journal (M7: 血缘审计台账、原子导出与零泄漏对账)
```

## 2. 规范特征字段与旧版桥接映射

### 2.1 规范特征向量（Canonical Metrics）

| 字段名 | 物理含义 | 单位 | 合法物理边界 |
| --- | --- | --- | --- |
| `full_charged_bays` | 当前可用满电电池仓位数 | 个 | `[0.0, 48.0]` |
| `queue_length` | 站内实时排队待换电车辆数 | 辆 | `[0.0, 120.0]` |
| `queue_wait_sec` | 预计/观测排队等待时长 | 秒 | `[0.0, 7200.0]` |
| `swap_cycle_sec` | 单次换电作业周期时长 | 秒 | `[60.0, 1800.0]` |
| `pack_soh_ratio` | 仓内电池包平均健康度 | 比例 | `[0.50, 1.00]` |
| `grid_load_kw` | 换电站当前电网负载功率 | kW | `[0.0, 2500.0]` |

### 2.2 旧版遥测无损桥接（v1/v2 → Canonical）

- `available_packs` / `ready_batteries` / `charged_slots` → `full_charged_bays` (`* 1.0`)
- `waiting_cars` → `queue_length` (`* 1.0`)
- `avg_wait_min` → `queue_wait_sec` (`* 60.0`)；`queue_wait_ms` → `queue_wait_sec` (`* 0.001`)
- `swap_duration_ms` → `swap_cycle_sec` (`* 0.001`)
- `battery_health_pct` → `pack_soh_ratio` (`* 0.01`)
- `power_draw_w` → `grid_load_kw` (`* 0.001`)
- 所有未在规则表登记的扩展属性（如 `cabinet_firmware`、`ambient_temp_c`）完整保留在 `extra_attributes`，不得静默丢弃。

## 3. 时间窗与点时序因果约束

1. **半开窗口**：对请求时刻 `request_ts` 与窗口时长 `window_sec`，聚合区间严格为 `[request_ts - window_sec, request_ts)`，即 `window_start <= event_ts < request_ts`。
2. **未来事件阻断**：任何 `event_ts >= request_ts` 或 `label_available_ts > request_ts` 的事件必须被 `leakage_time_fence` 拦截并记入 `LeakageViolation`，严禁进入窗口聚合与排序打分。
3. **单条/拼批不变性**：单站聚合只读取本站通过点时序栅栏的规范事件列表，按 `(event_ts, event_id)` 确定性排序，禁止在聚合阶段引入跨站统计量或可变全局状态。

## 4. 四级冷启与离线兜底策略

当站点命中 `new_station_cold_start`、`station_offline`、`empty_time_bucket`、`ood_telemetry_rejected` 或 `stale_heartbeat` 任一条件时，按以下顺序回退并施加置信度衰减：

| 层级 | 标识 | 来源 | 默认置信度 |
| --- | --- | --- | --- |
| L0 | `L0_REALTIME` | 站点实时有效窗口特征 | `1.00` |
| L1 | `L1_STATION_RECENT` | 非新站自身最近健康历史快照 | `0.85` |
| L2 | `L2_ZONE_TIMESLOT` | 同城市片区 + 同小时段（含 ±1h 邻近）+ 工作日/周末基线 | `0.72` |
| L3 | `L3_ZONE_ALLDAY` | 同城市片区全天历史均值基线 | `0.55` |
| L4 | `L4_CITY_CONSERVATIVE` | 全市保守默认换电特征基线 | `0.35` |

## 5. SQLite WAL 持久化表结构与 HTTP 契约

### 5.1 WAL 数据表

- `schema_active_state`：单例行（`singleton_id = 1`），通过 `WHERE singleton_id = 1 AND generation = ?` 执行 CAS 乐观锁更新。
- `schema_generation_history`：全量算子世代演进审计历史。
- `edge_feature_cache`：主键为绑定 `(station_id, window_start, window_end, schema_generation, param_digest, policy_hash)` 的复合摘要键，状态为 `ACTIVE` / `INVALIDATED` / `EXPIRED`。
- `feature_lineage_journal`：记录每批次对账结果（零泄漏检查、世代一致检查、缓存一致检查、有限值检查）、`payload_digest` 及原子导出文件路径。

### 5.2 HTTP 诊断与服务接口

- `GET /healthz`：返回服务状态、SQLite WAL 模式、当前算子世代与缓存计数。
- `GET /routes`：列出所有已注册路由。
- `GET /api/schema`：查看当前活跃算子世代及演进历史。
- `POST /api/schema/evolve`：携带 `expected_generation` 执行 CAS 演进（冲突返回 HTTP `409 Conflict`），成功后自动清理旧世代缓存。
- `POST /api/features/build`：执行点时序栅栏、窗口聚合、Welford 编码、多级片区兜底、缓存门控与血缘落盘。
- `POST /api/cache/sweep`：按当前活跃世代扫描并失效滞后或过期缓存条目。
- `GET /api/journal/recent`：查询近期已对账的特征批血缘台账。

## 6. 引导排序裁决契约（M8 `guidance_ranking`）

### 6.1 缺报字段保留原状（禁止零值覆盖）

- M1 `StationWindowFeatures` 新增 `field_observed_counts: dict[str, int]`（每个规范字段在窗内被上报的读数条数）与 `missing_fields: tuple[str, ...]`（全窗零上报的规范字段，顺序固定为规范字段序）。
- 非空窗口中全窗缺报的字段**从 `canonical_features` 中缺席**，不得写入 `0.0`；空桶仍保留栅栏安全默认值，但 `missing_fields` 为全量六字段且站点必然经 M5 兜底。
- M5 对无兜底原因但存在缺报字段的 L0 站点执行**字段级恢复**：`本站 recent_healthy_metrics`（L1）→ 同片区同时段（含 ±1h 邻时，L2）→ 片区全天（L3）→ 全市保守默认（L4），并在 `ResolvedStationFeature.field_provenance` 逐字段记录来源；`missing_fields` 掩码随推荐结果原样输出，保证缺报状态可追溯、可恢复。
- 缺报字段不得触发 M4 物理边界误判（例如 `pack_soh_ratio` 缺报不再以 `0.0 < 0.5` 产生 `physical_bound_violation`）。

### 6.2 单个异常读数的入口裁决

裁决开关只在**现特征构建入口**解析，优先级：`build_feature_batch(anomaly_mode=..., ranking_mode=..., anomaly_policy=..., ranking_policy=...)` 显式参数 / CLI `--anomaly-mode`（含 `--ranking-mode`、`--anomaly-strategy` 别名）/ HTTP 请求体与 CLI 输入 JSON 的 `anomaly_mode`、`ranking_mode`、`guidance_mode`、`anomaly_strategy`、`anomaly_handling` 顶层键或 `guidance_ranking`、`ranking_policy`、`guidance_policy`、`ranking`、`anomaly_policy` 段 / 策略文件 `guidance_ranking.anomaly_mode`。合法规范值为 `station_fallback`（默认）与 `partial_confidence`，并接受 `fallback`、`partial`、`resilient` 等别名；非法值在入口返回 `ValueError`（HTTP 400 / CLI 退出码 2）。

| 模式 | 单个异常读数的处置 | 置信度 | 输出层级 |
| --- | --- | --- | --- |
| `station_fallback` | 整站转 M5 四级兜底；读数级物理/非有限异常即使被窗均值平均掩盖，也会提升为 OOD 拒识后走同一兜底 | 层级置信度（L1≤0.85、L2=0.72…），恒 `<1` | `L1/L2/L3/L4` |
| `partial_confidence` | 仅当异常读数去重数 ≤ `max_isolated_anomaly_readings`（默认 1）、至少 `min_healthy_fields_for_partial` 个字段有健康值、非空桶且站点非离线/新站时：按字段隔离异常读数，健康值重算均值与趋势/压力，坏/缺字段按 6.1 来源恢复 | `partial_confidence`（默认 0.8）− `confidence_penalty_per_anomaly_field`×异常字段数，下限 `partial_confidence_floor`（0.6），恒 `<1` | `L0_PARTIAL_CONFIDENCE` |

不满足 partial 条件（多读数异常、无健康证据、离线/新站/空桶）时自动升级为整站兜底。**不变式：任何 `anomalous=true` 的推荐 `confidence < 1.0`，且异常站不得占据 `rank=1` 的满置信位置**；ranker 对直接调用方另有满置信异常的确定性降分兜底（`rank_guard.guard_demoted`）。

### 6.3 排队趋势与仓位压力改变次序且可见

- `queue_length_trend`：窗内按 `(event_ts, event_id)` 排序后的排队长度首末差值（辆）；partial 模式使用隔离坏值后的健康序列。
- `bay_pressure_index`：`mean(queue_length) / max(1, mean(full_charged_bays))`，取实际参与打分的有效指标计算。
- `guidance_score = sigmoid(裁剪后的 logistic 加和) × confidence`，logit 在 M5 就绪度四项（仓位/排队/等待/SOH）与换电周期项之外，加入有界趋势项 `-trend_logit_coef·clip(trend, ±trend_full_scale_cars)` 与压力项 `-pressure_logit_coef·min(max(pressure-pressure_tolerance,0),2)`。最终按 `(-guidance_score, station_id)` 确定性排序并赋 1 起 `rank`；单条/拼批、乱序输入产物逐位一致。
- 每条推荐输出：`rank`、`guidance_score`（别名 `rank_score`）、`queue_length_trend`（别名 `queue_trend`）、`bay_pressure_index`（别名 `bay_pressure`）、`ranking_factors`（全部分项）、`missing_fields`、`field_observed_counts`、`field_provenance`、`anomaly`（裁决块：`handling`、异常读数/字段、明细、M4 告警、`quarantined`）、`rank_guard`、`reading_quality`。批次级输出 `ranking`（别名 `guidance_ranking`）含生效策略 `policy`、`order`、`ranks`、`anomalous_station_ids`、`guard_actions`。
- 边缘缓存键在世代/参数摘要/策略哈希之外绑定 `guidance_ranking` 配置摘要（`policy_hash:ranking_digest`），不同裁决模式不共享缓存；WAL 血缘摘要与原子 JSON 导出的 `recommendations` 与 API 返回同一最终次序和字段。

# 架构与核心设计 · 换电站引导推荐线上特征版本演进与冷启兜底 (`charging_rec_feats`)

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| `swap_event_window` | 实时换电排队事件流聚合、严格半开时间窗 `[start, end)` 与单条/拼批不变性特征组装 | `src/charging_rec_feats/swap_event_window/window_aggregator.py` `src/charging_rec_feats/swap_event_window/service.py` `src/charging_rec_feats/swap_event_window/contracts.py` | `tests/test_swap_event_window.py` |
| `station_schema_evolver` | SQLite WAL 特征算子世代 CAS 乐观锁演进与旧版换电遥测字段无损单位桥接 | `src/charging_rec_feats/station_schema_evolver/generation_registry.py` `src/charging_rec_feats/station_schema_evolver/service.py` `src/charging_rec_feats/station_schema_evolver/contracts.py` | `tests/test_station_schema_evolver.py` |
| `leakage_time_fence` | 严格点时序隔离栅栏，阻断未来事件及延迟回流标签穿越，并安全处理空事件桶 | `src/charging_rec_feats/leakage_time_fence/point_in_time_guard.py` `src/charging_rec_feats/leakage_time_fence/service.py` `src/charging_rec_feats/leakage_time_fence/contracts.py` | `tests/test_leakage_time_fence.py` |
| `battery_norm_encoder` | 满电仓位/排队时长 Welford 增量标准化、零方差防除零与 OOD 异常队列拒识告警 | `src/charging_rec_feats/battery_norm_encoder/welford_encoder.py` `src/charging_rec_feats/battery_norm_encoder/service.py` `src/charging_rec_feats/battery_norm_encoder/contracts.py` | `tests/test_battery_norm_encoder.py` |
| `zone_baseline_backup` | 站点离线、新站冷启、空桶或 OOD 拒识时的四级片区同时段历史基线兜底回退 | `src/charging_rec_feats/zone_baseline_backup/baseline_resolver.py` `src/charging_rec_feats/zone_baseline_backup/service.py` `src/charging_rec_feats/zone_baseline_backup/contracts.py` | `tests/test_zone_baseline_backup.py` |
| `edge_cache_validator` | 基于算子世代与窗口超参摘要的边缘特征缓存键校验、脏缓存失效与重算门控 | `src/charging_rec_feats/edge_cache_validator/cache_gatekeeper.py` `src/charging_rec_feats/edge_cache_validator/service.py` `src/charging_rec_feats/edge_cache_validator/contracts.py` | `tests/test_edge_cache_validator.py` |
| `swap_feature_journal` | 换电推荐特征批血缘审计台账 WAL 落盘、同目录原子 JSON 导出与穿越零泄漏对账 | `src/charging_rec_feats/swap_feature_journal/lineage_ledger.py` `src/charging_rec_feats/swap_feature_journal/service.py` `src/charging_rec_feats/swap_feature_journal/contracts.py` | `tests/test_swap_feature_journal.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 滑动/滚动时间窗误用闭区间 `[start, end]` 导致跨窗边界事件被相邻窗口双重计数；强制采用半开区间 `start_ts <= event_ts < end_ts` 并按 `event_id` 幂等去重 | `src/charging_rec_feats/swap_event_window/window_aggregator.py:47` | `tests/test_swap_event_window.py::TestSwapEventWindow::test_adjacent_half_open_windows_never_double_count_boundary` |
| INV-02 | 并发演进特征算子世代未使用乐观锁 CAS 引发写覆盖，或旧版字段桥接静默丢失单位与扩展属性；在 SQLite WAL `BEGIN IMMEDIATE` 中按 `expected_generation` 做 CAS 校验，桥接时按比例换算并保留未知属性 | `src/charging_rec_feats/station_schema_evolver/generation_registry.py:129` | `tests/test_station_schema_evolver.py::TestStationSchemaEvolver::test_optimistic_lock_cas_blocks_stale_concurrent_writer` `tests/test_station_schema_evolver.py::TestStationSchemaEvolver::test_lossless_legacy_field_bridging_preserves_units_and_unknown_tags` |
| INV-03 | 满电仓位恒定或零排队导致 Welford 样本方差为 0（或样本数 < 2）时触发除零异常或产生 `NaN`/`Inf`；引入方差下限与最小样本门限，零方差字段直接输出有限 `0.0` 并登记保护标记 | `src/charging_rec_feats/battery_norm_encoder/welford_encoder.py:125` | `tests/test_battery_norm_encoder.py::TestBatteryNormEncoder::test_zero_variance_constant_stream_never_divides_by_zero` `tests/test_battery_norm_encoder.py::TestBatteryNormEncoder::test_single_sample_reference_guarded_safely` |
| INV-04 | 未来换电事件（`event_ts >= decision_ts`）或晚于决策时刻才回流的排队标签（`label_available_ts > decision_ts`）穿越进入历史特征窗；点时序栅栏严格阻断并记录 `LeakageViolation` 供对账校验 | `src/charging_rec_feats/leakage_time_fence/point_in_time_guard.py:50` | `tests/test_leakage_time_fence.py::TestLeakageTimeFence::test_blocks_future_event_and_exact_decision_boundary` `tests/test_leakage_time_fence.py::TestLeakageTimeFence::test_blocks_retroactive_future_label_available_ts` |
| INV-05 | 站点时间窗无有效事件（空桶）时直接求均值/分位数触发 `ZeroDivisionError` 或输出 `NaN` 污染排序；空桶显式置 `bucket_empty=True` 并提供有限安全默认值以衔接片区兜底 | `src/charging_rec_feats/leakage_time_fence/point_in_time_guard.py:99` | `tests/test_leakage_time_fence.py::TestLeakageTimeFence::test_empty_bucket_returns_finite_defaults_without_zero_division` |
| INV-06 | 传感器异常上报负满电仓位、超大排队时长或 `NaN`/`Inf` 未拒识导致标准化数值爆炸并误导推荐排序；先做有限性与物理边界校验再做统计 Z 值 OOD 判定，触发告警、截断输出并转交兜底 | `src/charging_rec_feats/battery_norm_encoder/welford_encoder.py:89` | `tests/test_battery_norm_encoder.py::TestBatteryNormEncoder::test_physical_impossibility_sensor_glitch_rejected_with_alerts` `tests/test_battery_norm_encoder.py::TestBatteryNormEncoder::test_non_finite_nan_and_inf_metrics_are_rejected` |
| INV-07 | 单站实时推理组装与多站拼批组装混用跨站状态或受输入乱序影响引发特征漂移；单站切片纯函数化并按 `(event_ts, event_id)` 规范排序，确保单条与乱序拼批产物按位一致 | `src/charging_rec_feats/swap_event_window/window_aggregator.py:71` | `tests/test_swap_event_window.py::TestSwapEventWindow::test_single_vs_shuffled_batch_assembly_invariance` |
| INV-08 | 边缘缓存仅以 `station_id` + 时间窗为键，算子世代升级或窗口/归一化超参变更后继续命中旧世代脏缓存；缓存键强制绑定 `schema_generation`、`param_digest` 与 `policy_hash`，旧世代条目立即置 `INVALIDATED` 并强制重算 | `src/charging_rec_feats/edge_cache_validator/cache_gatekeeper.py:78` | `tests/test_edge_cache_validator.py::TestEdgeCacheValidator::test_schema_generation_bump_invalidates_stale_cached_batch` `tests/test_edge_cache_validator.py::TestEdgeCacheValidator::test_policy_hash_drift_prevents_silent_cache_reuse` |

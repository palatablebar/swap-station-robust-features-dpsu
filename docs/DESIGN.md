# 系统设计文档 · 换电站引导推荐线上特征版本演进与冷启兜底（`charging_rec_feats`）

## 1. 系统定位与架构概览

- 领域分类：`AI/ML - 搜索与推荐`
- 核心业务对象：车端换电引导实时电池队列流与特征算子世代 → 防未来事件穿越且带片区基线兜底的推荐特征批
- 跨模块状态传播：`station_schema_evolver` 在 SQLite WAL 中推进算子世代与参数摘要 → 传播至 `leakage_time_fence`（点时序截断）、`edge_cache_validator`（旧世代缓存失效与重算门控）和 `zone_baseline_backup`（离线/新站多级片区兜底）→ `swap_feature_journal` 完成零泄漏对账、WAL 落盘与原子 JSON 导出。
- **业务对象与输出**：对象：车端换电引导实时电池队列流与特征算子世代；结果：防未来事件穿越且带片区基线兜底的推荐特征批
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| `swap_event_window` | 实时换电排队事件流聚合、严格半开时间窗 `[start, end)` 与单条/拼批不变性特征组装 | 模块门面 `service.py` | `src/charging_rec_feats/swap_event_window/window_aggregator.py` `src/charging_rec_feats/swap_event_window/service.py` `src/charging_rec_feats/swap_event_window/contracts.py` | `tests/test_swap_event_window.py` |
| `station_schema_evolver` | SQLite WAL 特征算子世代 CAS 乐观锁演进与旧版换电遥测字段无损单位桥接 | 模块门面 `service.py` | `src/charging_rec_feats/station_schema_evolver/generation_registry.py` `src/charging_rec_feats/station_schema_evolver/service.py` `src/charging_rec_feats/station_schema_evolver/contracts.py` | `tests/test_station_schema_evolver.py` |
| `leakage_time_fence` | 严格点时序隔离栅栏，阻断未来事件及延迟回流标签穿越，并安全处理空事件桶 | 模块门面 `service.py` | `src/charging_rec_feats/leakage_time_fence/point_in_time_guard.py` `src/charging_rec_feats/leakage_time_fence/service.py` `src/charging_rec_feats/leakage_time_fence/contracts.py` | `tests/test_leakage_time_fence.py` |
| `battery_norm_encoder` | 满电仓位/排队时长 Welford 增量标准化、零方差防除零与 OOD 异常队列拒识告警 | 模块门面 `service.py` | `src/charging_rec_feats/battery_norm_encoder/welford_encoder.py` `src/charging_rec_feats/battery_norm_encoder/service.py` `src/charging_rec_feats/battery_norm_encoder/contracts.py` | `tests/test_battery_norm_encoder.py` |
| `zone_baseline_backup` | 站点离线、新站冷启、空桶或 OOD 拒识时的四级片区同时段历史基线兜底回退 | 模块门面 `service.py` | `src/charging_rec_feats/zone_baseline_backup/baseline_resolver.py` `src/charging_rec_feats/zone_baseline_backup/service.py` `src/charging_rec_feats/zone_baseline_backup/contracts.py` | `tests/test_zone_baseline_backup.py` |
| `edge_cache_validator` | 基于算子世代与窗口超参摘要的边缘特征缓存键校验、脏缓存失效与重算门控 | 模块门面 `service.py` | `src/charging_rec_feats/edge_cache_validator/cache_gatekeeper.py` `src/charging_rec_feats/edge_cache_validator/service.py` `src/charging_rec_feats/edge_cache_validator/contracts.py` | `tests/test_edge_cache_validator.py` |
| `swap_feature_journal` | 换电推荐特征批血缘审计台账 WAL 落盘、同目录原子 JSON 导出与穿越零泄漏对账 | 模块门面 `service.py` | `src/charging_rec_feats/swap_feature_journal/lineage_ledger.py` `src/charging_rec_feats/swap_feature_journal/service.py` `src/charging_rec_feats/swap_feature_journal/contracts.py` | `tests/test_swap_feature_journal.py` |
| `guidance_ranking` | M8 引导排序：缺报字段掩码保留与字段级基线恢复、单异常读数在现入口裁决（整站兜底 vs 隔离坏读数+压低置信续排）、排队趋势与仓位压力计入 `guidance_score` 并逐站可见、异常站满置信禁列前茅与缓存策略摘要绑定 | 模块门面 `service.py`；唯一交付入口为 `SwapFeaturePipeline.build_feature_batch`（CLI `build-features`/`guidance-demo` 与 HTTP `/api/features/build` 同路径） | `src/charging_rec_feats/guidance_ranking/contracts.py` `src/charging_rec_feats/guidance_ranking/quality_scanner.py` `src/charging_rec_feats/guidance_ranking/ranker.py` `src/charging_rec_feats/guidance_ranking/service.py` | `tests/test_guidance_ranking.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 半开时间与数值区间边界 | 滑动/滚动时间窗误用闭区间 `[start | end]` 导致跨窗边界事件被相邻窗口双重计数；强制采用半开区间 `start_ts <= event_ts < end_ts` 并按 `event_id` 幂等去重 | `src/charging_rec_feats/swap_event_window/window_aggregator.py:47` | `tests/test_swap_event_window.py::TestSwapEventWindow::test_adjacent_half_open_windows_never_double_count_boundary` |
| 并发更新乐观锁冲突拦截 | 并发演进特征算子世代未使用乐观锁 CAS 引发写覆盖 | 或旧版字段桥接静默丢失单位与扩展属性；在 SQLite WAL `BEGIN IMMEDIATE` 中按 `expected_generation` 做 CAS 校验，桥接时按比例换算并保留未知属性 | `src/charging_rec_feats/station_schema_evolver/generation_registry.py:129` | `tests/test_station_schema_evolver.py::TestStationSchemaEvolver::test_optimistic_lock_cas_blocks_stale_concurrent_writer` `tests/test_station_schema_evolver.py::TestStationSchemaEvolver::test_lossless_legacy_field_bridging_preserves_units_and_unknown_tags` |
| 单趟方差归约与零方差保护 | 满电仓位恒定或零排队导致 Welford 样本方差为 0（或样本数 < 2）时触发除零异常或产生 `NaN`/`Inf` | 引入方差下限与最小样本门限，零方差字段直接输出有限 `0.0` 并登记保护标记 | `src/charging_rec_feats/battery_norm_encoder/welford_encoder.py:125` | `tests/test_battery_norm_encoder.py::TestBatteryNormEncoder::test_zero_variance_constant_stream_never_divides_by_zero` `tests/test_battery_norm_encoder.py::TestBatteryNormEncoder::test_single_sample_reference_guarded_safely` |
| 时序防穿越与折外隔离 | 边界输入与退化状态处理（时序防穿越与折外隔离） | 未来换电事件（`event_ts >= decision_ts`）或晚于决策时刻才回流的排队标签（`label_available_ts > decision_ts`）穿越进入历史特征窗；点时序栅栏严格阻断并记录 `LeakageViolation` 供对账校验 | `src/charging_rec_feats/leakage_time_fence/point_in_time_guard.py:50` | `tests/test_leakage_time_fence.py::TestLeakageTimeFence::test_blocks_future_event_and_exact_decision_boundary` `tests/test_leakage_time_fence.py::TestLeakageTimeFence::test_blocks_retroactive_future_label_available_ts` |
| 空集与零正样本安全评测 | 边界输入与退化状态处理（空集与零正样本安全评测） | 站点时间窗无有效事件（空桶）时直接求均值/分位数触发 `ZeroDivisionError` 或输出 `NaN` 污染排序；空桶显式置 `bucket_empty=True` 并提供有限安全默认值以衔接片区兜底 | `src/charging_rec_feats/leakage_time_fence/point_in_time_guard.py:99` | `tests/test_leakage_time_fence.py::TestLeakageTimeFence::test_empty_bucket_returns_finite_defaults_without_zero_division` |
| 置信度校准与分布外拒识 | 传感器异常上报负满电仓位、超大排队时长或 `NaN`/`Inf` 未拒识导致标准化数值爆炸并误导推荐排序 | 先做有限性与物理边界校验再做统计 Z 值 OOD 判定，触发告警、截断输出并转交兜底 | `src/charging_rec_feats/battery_norm_encoder/welford_encoder.py:89` | `tests/test_battery_norm_encoder.py::TestBatteryNormEncoder::test_physical_impossibility_sensor_glitch_rejected_with_alerts` `tests/test_battery_norm_encoder.py::TestBatteryNormEncoder::test_non_finite_nan_and_inf_metrics_are_rejected` |
| 单条与拼批推理结果一致性 | 单站实时推理组装与多站拼批组装混用跨站状态或受输入乱序影响引发特征漂移 | 单站切片纯函数化并按 `(event_ts, event_id)` 规范排序，确保单条与乱序拼批产物按位一致 | `src/charging_rec_feats/swap_event_window/window_aggregator.py:71` | `tests/test_swap_event_window.py::TestSwapEventWindow::test_single_vs_shuffled_batch_assembly_invariance` |
| 版本与参数变更缓存自动失效 | 边缘缓存仅以 `station_id` + 时间窗为键 | 算子世代升级或窗口/归一化超参变更后继续命中旧世代脏缓存；缓存键强制绑定 `schema_generation`、`param_digest` 与 `policy_hash`，旧世代条目立即置 `INVALIDATED` 并强制重算 | `src/charging_rec_feats/edge_cache_validator/cache_gatekeeper.py:78` | `tests/test_edge_cache_validator.py::TestEdgeCacheValidator::test_schema_generation_bump_invalidates_stale_cached_batch` `tests/test_edge_cache_validator.py::TestEdgeCacheValidator::test_policy_hash_drift_prevents_silent_cache_reuse` |
| 缺报字段零值覆盖不可恢复 | 窗内某规范字段全窗缺报时聚合器直接写 `0.0`，使满电仓位读成 0、`pack_soh_ratio=0` 跌破物理下界触发误判越界，且缺报状态被零值抹掉 | 聚合器输出 `missing_fields`/`field_observed_counts` 掩码，全缺字段从数值向量缺席而非补零；M5 对 L0 缺报做字段级 L1→L4 恢复并写 `field_provenance`，掩码随推荐结果原样导出 | `src/charging_rec_feats/swap_event_window/window_aggregator.py:142` `src/charging_rec_feats/zone_baseline_backup/baseline_resolver.py`（`_complete_live_metrics`/`recover_field_value`） | `tests/test_guidance_ranking.py::TestMissingFieldMask` |
| 单个异常读数的入口裁决与异常站置信护栏 | 单个传感器毛刺被等权平均稀释（均值仍在界内）或直接污染均值；要么整站误兜底，要么异常站以满置信占据推荐前列 | 读数级物理/有限性扫描产出隔离报告；裁决策略由现构建入口解析：`station_fallback` 整站 M5 兜底（读数异常提升为 OOD 拒识），`partial_confidence` 仅对孤立单读数隔离坏字段、保留健康均值并以 `<1` 的策略置信续排（多异常/无健康证据自动升级兜底）；ranker 对满置信异常另有降分兜底，排序分含趋势/压力项 | `src/charging_rec_feats/guidance_ranking/quality_scanner.py` `src/charging_rec_feats/guidance_ranking/ranker.py` `src/charging_rec_feats/__init__.py`（`_resolve_station_with_entry_policy`） | `tests/test_guidance_ranking.py::TestAnomalyAdjudicationAtEntry` `tests/test_guidance_ranking.py::TestAnomalyRankGuard` |
| 排队趋势与仓位压力必须改变次序且可见 | 旧排序只使用均值标准化就绪分，窗内排队恶化趋势与高仓位压力不影响顺序，且结果中看不到这两个信号 | `guidance_score` 在就绪 logistic 上叠加有界趋势项（首末排队差）与仓位压力项（排队/满电仓位比超容差），按分数确定性排序并输出 `rank`、`queue_length_trend`、`bay_pressure_index` 与 `ranking_factors`；样本中趋势反转使 ST-GUIDE-STABLE 越过均值分更高的 ST-GUIDE-TRENDUP | `src/charging_rec_feats/guidance_ranking/ranker.py`（`compute_guidance_score`） | `tests/test_guidance_ranking.py::TestTrendAndPressureOrderVisibility` |

## 4. 核心不变式与一致性约束

- **版本与缓存一致性**：每次策略、词典、特征契约或权限配置发生发布或回滚，均生成确定性配置指纹并同步失效关联子系统缓存。
- **并发写原子性**：所有状态切换均在 SQLite WAL 事务内执行版本校验与原子落盘，过期提交直接拒绝并保留错误码。
- **数值与边界稳定性**：概率归一化、方差归约与空集指标计算均经过极端值保护，确保无 `NaN` / `Inf` 或除零异常。

## 5. 运行边界与非目标范围

- 本系统定位为单机离线自足的检索/推荐核心引擎（CLI + 标准库 HTTP 服务），不依赖外部消息队列、分布式向量库或第三方 Python 运行时包。
- 持久化状态默认写入本地 SQLite WAL 数据库与原子 JSON 快照文件；容器部署支持纯标准库跨架构（`arm64` / `amd64`）无网运行。

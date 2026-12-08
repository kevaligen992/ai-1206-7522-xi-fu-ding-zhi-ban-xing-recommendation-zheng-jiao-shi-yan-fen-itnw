# tailor_fit_ab 技术规格与数据结构契约

## 1. 核心数据契约

### 1.1 量体与分流契约 (`bespoke_req_router.contracts`)
- `FitMeasurement`
  - `chest_cm: float` — 净胸围（合法区间 `[70.0, 160.0]`）
  - `waist_cm: float` — 净腰围（合法区间 `[55.0, 150.0]`）
  - `drop_cm: float` — 胸腰差，恒等于 `round(chest_cm - waist_cm, 2)`
  - `shoulder_slope_deg: float` — 肩斜度（合法区间 `[-10.0, 12.0]`）
  - `posture_code: str` — 体型姿态枚举：`ERECT` | `STANDARD` | `STOOPED`
  - `garment_cut: str` — 剪裁体系：`SAVILE_ROW` | `NEAPOLITAN` | `MILANESE` | `STRUCTURED_BRITISH`
  - `canvas_grade: str` — 衬布等级：`FULL_CANVAS` | `HALF_CANVAS` | `UNCONSTRUCTED`
- `FlightWindow`
  - 时间区间按 UTC 整数秒归约，采用左闭右开语义 `[start_epoch, end_epoch)`：当且仅当 `start_epoch <= request_epoch < end_epoch` 时窗口生效。
  - 同 `layer_id` 或同 `exclusivity_domain` 内两窗口满足 `max(a.start, b.start) < min(a.end, b.end)` 即判定为区间重叠。

### 1.2 正交与互斥仲裁契约 (`block_ortho_matrix.contracts`)
- `LayerCandidate`：`exp_id`, `layer_id`, `exclusivity_domain`, `pattern_block`, `priority_rank: int`, `layer_weight: float`, `config_hash: str`, `is_orthogonal: bool`
- 仲裁排序全序键：`(-priority_rank, -layer_weight, exp_id)`，保证候选输入列表任意重排后胜出实验与 `order_invariant_digest` 严格一致。

### 1.3 SRM 与 Welford 遥测契约 (`fit_srm_watchdog.contracts`)
- Pearson 卡方统计量：
  $$\chi^2 = \sum_{i=1}^{k} \frac{(O_i - E_i)^2}{E_i}, \quad E_i = N \cdot \frac{r_i}{\sum_j r_j}$$
- Welford 单趟在线归约：
  - 递推均值 $\mu_n = \mu_{n-1} + \frac{x_n - \mu_{n-1}}{n}$
  - 平方和累计 $S_n = S_{n-1} + (x_n - \mu_{n-1})(x_n - \mu_n)$，总体方差 $\sigma^2 = \max(0, S_n / n)$
  - 标准残差 $z = \frac{\mu_n - \text{target}}{\sqrt{\sigma^2 + \varepsilon}}$（$\varepsilon = 10^{-12}$ 置入根号内，避免零方差队列除零）

### 1.4 熔断器与自由能 OOD 契约 (`alter_fault_breaker.contracts`)
- 平移稳定对数指数和（`temperature = T > 0`）：
  $$\text{LogSumExp}_T(x) = m + \ln \sum_{j} \exp\left(\frac{x_j}{T} - m\right), \quad m = \max_j \frac{x_j}{T}$$
- Helmholtz 自由能：
  $$E_{\text{free}}(x; T) = -T \cdot \text{LogSumExp}_T(x)$$
  - 当 $E_{\text{free}} > E_{\max}$（默认 `-2.5`）或 $|\text{z\_norm}| > z_{\max}$（默认 `3.5`）或返修率 `alteration_rate > max_alteration_rate`（默认 `0.085`）时，熔断器触发并回切至 `baseline_bespoke_block`。
- 数值误差容限：在 `±500` 极端 Logits 输入下，`shifted_logsumexp` 相对 50 位 `Decimal` 参考实现最大绝对误差 `< 1e-6`。

### 1.5 实验注册与台账契约 (`suit_exp_registry` & `bespoke_ab_ledger`)
- SQLite WAL 事务使用 `BEGIN IMMEDIATE` 校验 `rev_no == expected_rev`，版本不匹配抛出 `RevisionConflictError`。
- 每次状态变更重算全局 `config_hash` 并同步清理 `block_ortho_matrix`、`alter_fault_breaker`、`bespoke_ab_ledger` 的配置缓存。
- 退化原因码表：
  - `EMPTY_COHORT`：对照组或实验组样本数为 0
  - `ALL_NEGATIVE_BUCKET`：两组均无成功合身成交或全部发生返修
  - `ALTERATION_RATE_BREACH`：成衣返修率超出护栏阈值
  - `HELMHOLTZ_OOD_REJECT`：模型输出自由能过高，判定为分布外罕见样本
  - `TELEMETRY_ZNORM_OOD`：Welford 标准化偏移超限
  - `STALE_REVISION_CONFLICT`：乐观锁版本号过期
  - `DEGRADED_STORAGE_FALLBACK`：主库路径被阻塞或不可写，已自动切换至临时目录 SQLite 库

### 1.6 门店截单扩量决策契约 (`scaleup_decision`)
- 返修证据按 `(exp_id, order_id)` 唯一键落库，证据状态机为 `PENDING`（仍在改衣）→ `CLOSED_CLEAN`（一次合身成交）/ `ALTERATION`（发生返修）→ `WITHDRAWN`（撤回）。同状态重复回传只累加 `retry_count`，`ingest_action = RETRY_DEDUPED`，绝不重复计入返修；`WITHDRAWN` 终态拒绝任何重新打开证据的上报，抛 `AlterationStateConflictError`。
- 截单扩量结论 `ScaleupDecision` 冻结三类版本与依据：实验版本（`experiment_rev_no`、`config_hash`、`active_block`、`experiment_status`）、证据摘要 `evidence_digest`（对 `(order_id, evidence_status, event_id)` 规范化排序后取 SHA-256，输入顺序无关）、逐订单 `evidence_orders` 快照。
- 证据充分性三闸门（`ScaleupGuardrailConfig`，默认 `min_closed_orders=30`、`max_pending_ratio=0.15`、`max_closed_alteration_rate=0.085`）：
  - 结案量 `closed_orders = CLOSED_CLEAN + ALTERATION` 不足 → `HOLD_INSUFFICIENT_EVIDENCE`，原因码 `MIN_CLOSED_ORDER_VOLUME_NOT_MET`；
  - 待改衣占比 `pending_orders / total_evidence_orders` 超限 → 同一 HOLD 结论追加 `PENDING_ALTERATION_RATIO_TOO_HIGH`；
  - 结案返修率 `alteration_orders / closed_orders` 越限 → `SCALE_UP_GUARDRAIL_BLOCKED`，原因码 `CLOSED_ALTERATION_RATE_BREACH`，优先级高于 HOLD；
  - 无任何证据 → HOLD 且带 `NO_EVIDENCE_AVAILABLE`。仅全部闸门通过才给 `SCALE_UP_APPROVED`，建议试做量 = 当前量 + `scale_up_step`。
- 结论写入在单个 `BEGIN IMMEDIATE` 事务内复核：实验必须仍为 `ACTIVE`，否则抛 `ExperimentNotActiveError`，已撤下（`ROLLED_BACK`/`TRIPPED`）版本拿不到扩量结论；事务内重算证据摘要与服务侧快照不一致时抛 `EvidenceConflictError`，服务侧重载快照后只重试一次。
- 迟到撤回 `WITHDRAWAL` 在同一事务内把所有经 `scaleup_evidence_refs` 引用该订单且仍 `reusable=1` 的结论置为失效（`invalidation_trigger=LATE_WITHDRAWAL`）；实验 `ROLLBACK`/`TRIP` 翻转状态的同一事务批量失效该实验全部可复用结论（`EXPERIMENT_ROLLBACK` / `EXPERIMENT_BREAKER_TRIP`），失效动作写入 `scaleup_invalidation_log`。
- 回读结论时实时复核实验版本与逐订单证据状态，漂移写入 `readback_warnings`（`EXPERIMENT_REV_DRIFT`、`EXPERIMENT_CONFIG_HASH_DRIFT`、`EXPERIMENT_NOT_ACTIVE_ANYMORE`、`EVIDENCE_STATE_DRIFT`），但冻结快照本身不可变，审计可同时看到结论当时依据与当前实况。

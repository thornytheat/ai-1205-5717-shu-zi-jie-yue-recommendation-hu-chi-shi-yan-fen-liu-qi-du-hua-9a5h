# 技术规格契约 (`docs/SPEC.md`)

## 1. 数据结构与接口契约

### 1.1 `shelf_mutex_slots` 槽位与规则契约
- **流量总槽位**：默认 `TOTAL_LAYER_SLOTS = 10000`，有效索引集合为半开区间 `[0, 10000)`。
- **半开区间定义**：`SlotInterval(slot_start, slot_end)` 满足 `0 <= slot_start < slot_end <= total_slots`，相邻实验区间满足 `prev.slot_end <= next.slot_start`，同一时刻任何槽位至多归属于 1 个实验与 1 个变体。
- **整数分摊守恒**：对于任意实验权重集 $\{(e_i, w_i)\}$ 与目标槽位总数 $T$，Hamilton 最大余额法先取整 $q_i = \lfloor w_i T / \sum_k w_k \rfloor$，再按余数降序（同余数按 `experiment_id` 字典序升序）逐一补足 $T - \sum_i q_i$，保证 $\sum_i \text{slots}_i \equiv T$。
- **规则冲突裁决**：多条 `TargetingRule` 命中同一 `(layer_id, audience_segment)` 时，按固定序 `(-priority_score, -RULE_TYPE_WEIGHTS[rule_type], rule_id)` 选举唯一胜出者并生成 `RuleConflictRecord`，与输入列表排列顺序完全无关。

### 1.2 `reader_fnv_assigner` 分桶契约
- **哈希算法**：64-bit FNV-1a，初始偏置 `14695981039346656037`，素数 `1099511628211`，掩码 `0xFFFFFFFFFFFFFFFF`，输入键格式为 UTF-8 编码的 `f"{hash_salt}:{layer_id}:{reader_id}"`，槽位索引 `slot_index = digest % total_slots`。
- **熔断兜底优先级**：当目标 `SlotInterval.is_tripped_to_control == True` 时，无论命中 FNV 槽位还是 `force_variant` 定向规则，一律强制分流至 `control_variant_id` 并标记 `routing_reason = "BREAKER_TRIPPED_TO_CONTROL"`。

### 1.3 `dropout_burn_monitor` 数值与防穿越契约
- **Welford 单趟在线统计**：以增量均值 $\mu_n = \mu_{n-1} + (x_n - \mu_{n-1}) / n$ 与中心化二阶矩 $M_{2,n} = M_{2,n-1} + (x_n - \mu_{n-1})(x_n - \mu_n)$ 计算样本方差与协方差，彻底消除大偏置常数下的灾难性抵消，并对浮点下溢负噪声截断至 `0.0`。
- **Pre-Experiment 协变量隔离**：对每个读者记录，仅聚合严格满足 `event_ts < exposure_ts` 的历史章完读率作为协变量 $X_i$；所有 `event_ts >= exposure_ts` 的未来/借阅后事件会被拦截并计入 `filtered_post_events_count`。
- **CUPED 调整量**：仅在对照组历史借阅样本上拟合回归斜率 $\theta = \text{Cov}(Y, X) / (\text{Var}(X) + \varepsilon)$；若样本不足或 $\text{Var}(X) \le \varepsilon$，安全回退至 $\theta = 0.0$ 并标出 `CUPED_ZERO_PRE_VARIANCE` 诊断码。调节后弃读率为 $Y_i^{\text{cuped}} = Y_i - \theta (X_i - \bar{X}_{\text{ctrl}})$。
- **退化空桶与全弃读状态码**：显式区分 `BUCKET_EMPTY_EXPOSURE`、`BUCKET_ZERO_BORROW`、`BUCKET_ALL_DROPOUT`、`BUCKET_ALL_RETAINED` 与 `BUCKET_OK`，并用连续性修正 Wilson 区间兜底零方差场景的误差估计。

### 1.4 `borrow_srm_detector` 数值稳定契约
- **LogSumExp 稳健归一化**：$\text{LSE}(x) = m + \log \sum_i \exp(x_i - m)$，其中 $m = \max_i x_i$，支持 $\pm 500$ 极端对数几率输入不发生上溢或下溢。
- **卡方尾概率精度**：通过正规化上不完全 Gamma 函数 $Q(k/2, \chi^2/2)$（$x < a + 1$ 采用幂级数展开，$x \ge a + 1$ 采用改进 Lentz 连分数）计算精确单侧 $p$ 值，相对解析参考值（$df=1,2$）绝对误差 `< 1e-11`。

### 1.5 `dropoff_trip_switch` / `ebook_exp_catalog` / `ebook_ab_audit` 传播与持久化契约
- **复合缓存失效键**：`CacheInvalidationKey(catalog_version, config_hash)`，其中 `config_hash` 为规范化 JSON 的 SHA-256 摘要。任何熔断触发或目录更新均递增 `catalog_version`、重算 `config_hash`，并沿校验过无环性的失效 DAG 广播至 `shelf_mutex_slots`、`reader_fnv_assigner` 与 `dropout_burn_monitor`。
- **WAL 持久化与只读回退**：SQLite 启用 `PRAGMA journal_mode=WAL; synchronous=NORMAL; busy_timeout=5000`；当目标路径不可写（如只读挂载 `/work`）时，自动探测并回退至系统临时目录，JSON 报告采用临时文件 `fsync` + `os.replace` 原子落盘。
- **防篡改哈希链**：`ebook_ab_audit` 中每条生效快照与熔断凭证均按 `entry_digest = sha256(previous_digest + canonical_payload)` 串联成链，支持全表逐行校验。

### 1.6 `whitelist_targeting`（跨槽白名单定向发布与回读）契约
- **发布即原子事务**：`WhitelistTargetingService.publish_targeting` 在单条 `BEGIN IMMEDIATE` WAL 事务内同时提交 `catalog_snapshots`、`catalog_head`、`targeting_publications` 幂等账本与 `experiment_registry` 注册表；校验/裁决均在事务前完成。规则或白名单指令指向 `status=offline` 的实验时抛 `ERR_RULE_TARGET_EXPERIMENT_OFFLINE`，目标实验在本层无槽段时抛 `ERR_RULE_TARGET_EXPERIMENT_UNKNOWN`，`target_variant_id` 不在目标实验变体/注册推荐组内时抛 `ERR_INVALID_RECOMMENDATION_GROUP`；任一违例发布失败且目录头、历史版本与内存生效快照均保留原版（版本号不递增）。
- **幂等发布与重启重放**：每次发布携带 `publication_id`（或 `idempotency_key`），并以 `canonical_config_hash(TargetingPublishRequest.routing_fingerprint())` 作为 `request_hash`。同一 `publication_id` + 同一指纹的重试（含进程重启后新建服务实例）直接返回账本中已提交的 `(catalog_version, config_hash)` 与快照，`idempotent_replay=true`，不新增 `catalog_snapshots` 行、不重复写审计链；同 id 不同指纹抛 `ERR_PUBLICATION_ID_CONFLICT`（HTTP 409）。
- **跨槽流量来源裁决**：对白名单每个 `reader_id` 先用 `f"{hash_salt}:{layer_id}:{reader_id}"` 的 FNV-1a 槽位解析其自然归属区间（流量来源）。自然归属即目标实验记 `WHITELIST_DIRECT_TARGET`/`SELF_TARGET_SLOT`；自然槽位属于另一已提交固定槽段记 `CROSS_SLOT_WHITELIST_REDIRECT`/`CROSS_SLOT_COMMITTED_SEGMENT`，来源键 `segment:{source_experiment_id}`；落入未分配区间记 `CROSS_SLOT_UNALLOCATED_POOL`。裁决按 `(-priority_score, -RULE_TYPE_WEIGHTS[rule_type], directive_id)` 为重叠名单选出唯一指令，与输入顺序无关；输出 `CrossSlotTransferRecord` 流水与 `TrafficSourceAdjudication.source_breakdown/primary_source`（计数降序、来源键升序确定性平局）。定向覆盖层**不修改**任何 `SlotInterval` 的端点/变体切片，`conserved_slot_sum` 与槽位布局摘要保持不变，固定槽段实验的承诺曝光不受跨槽引流影响。目标实验处于熔断切控制状态时，白名单覆盖同样按 1.2 强制回控制组并标记 `BREAKER_TRIPPED_TO_CONTROL`，来源归属仍入流水。
- **同版归属与防并发陈旧**：发布/撤销/单读者分流经同一把可重入锁线性化，`assign_active_reader` 在锁内装载当前目录头绑定的发布视图（快照 + 指令），返回决策一律携带该视图的 `(catalog_version, config_hash)`；新版发布提交后才发起的请求只能读到新版，撤销后旧白名单覆盖不再生效。`attribute_dropout` 用回读决策把 `BorrowOutcomeRecord` 按 `reader_id` 重映射到**实际曝光** `(experiment_id, variant_id, is_control)`，再以同一个 `CacheInvalidationKey` 调用 `dropout_burn_monitor`，并校验每份报告的版本键与分流决策完全一致（不一致抛 `ERR_TARGETING_VERSION_ATTRIBUTION_MISMATCH`）。
- **HTTP/CLI 门面**：`POST /api/v1/ebook/targeting/publish|readback|revoke|attribute`、`GET /api/v1/ebook/targeting/publication`、`GET /api/v1/ebook/targeting/registry`；`/api/v1/ebook/slots/allocate` 在请求含 `publication_id`/`targeting_directives`/`experiment_registry` 等字段时改走本发布器（响应为旧字段超集）。CLI 提供 `targeting-publish`、`targeting-readback`、`targeting-revoke` 与 `cross-slot` 演示子命令。兼容导入路径：`ebook_ab_breaker.whitelist_targeting`（规范实现）与 `ebook_ab_breaker.cross_slot_targeting`（同名再导出包）。

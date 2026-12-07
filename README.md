> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# ebook_ab_breaker — 数字借阅推荐互斥实验分流与弃读滑坡熔断

面向公共数字图书馆书单推荐系统的纯 Python 3.11 标准库实验分流与实时护栏工程库（纯后端 CLI + `ThreadingHTTPServer` HTTP API，无外部依赖、无前端页面）。

## 核心能力与工程对象

- **核心对象**：公共数字图书馆书单推荐互斥流量槽位 `[slot_start, slot_end)`（总容量 `10000`）与借阅首章弃读率实时护栏。
- **交付结果**：零重叠互斥槽位生效快照、基于盐值 64-bit FNV-1a 的确定性分流决策，以及带 SHA-256 哈希链防篡改凭证的负向弃读止损熔断记录。

## 模块架构（7 个独立领域子包）

| 子包 | 职责 | 公开门面 |
|---|---|---|
| `shelf_mutex_slots` | 半开区间 `[slot_start, slot_end)` 零重叠校验、Hamilton 最大余额整数分槽、多规则确定性优先级裁决 | `ShelfMutexSlotsService` |
| `reader_fnv_assigner` | 盐值 64-bit FNV-1a 读者分桶、规则覆盖与熔断切回控制组、版本化决策缓存 | `ReaderFnvAssignerService` |
| `dropout_burn_monitor` | 单趟 Welford 在线方差/协方差、严格防穿越 Pre-Experiment CUPED 方差缩减、零借阅/全弃读空桶安全评估 | `DropoutBurnMonitorService` |
| `borrow_srm_detector` | LogSumExp 稳健对数几率归一化、不完全 Gamma 尾概率精确 Chi-Square 与 G-test 样本比例失衡 (SRM) 检测 | `BorrowSrmDetectorService` |
| `dropoff_trip_switch` | 首章弃读滑坡熔断状态机（连续违约/重度恶化/全弃读/SRM 立即止损、冷却滞回与凭证签发） | `DropoffTripSwitchService` |
| `ebook_exp_catalog` | SQLite WAL 实验目录与快照版本库、乐观锁并发校验、DAG 缓存失效拓扑校验、定向发布幂等账本与实验注册表 | `EbookExpCatalogService` |
| `ebook_ab_audit` | 生效槽位快照与熔断凭证防篡改哈希链账本、只读挂载自动回退临时目录与原子 JSON 导出 | `EbookAbAuditService` |
| `whitelist_targeting`（兼容包 `cross_slot_targeting`） | 白名单跨槽定向发布、规则目标（下线实验/无效推荐组）原子校验失败保留原版、跨槽流量来源裁决与流水、白名单实际入组回读、撤销并发同版归属、`publication_id` 重启幂等重放 | `WhitelistTargetingService` / `CrossSlotTargetingService` |

## 快速运行

### 1. 运行全量单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
```

### 2. CLI 正常演示与退化/熔断演示

```bash
# 正常分流与基线评估（零重叠 10000 槽位、未触发熔断）
PYTHONPATH=src python3 -m ebook_ab_breaker.cli demo

# 退化与熔断场景（规则优先级冲突、未来时间特征过滤、零借阅空桶安全评估、SRM 偏斜与弃读滑坡熔断并传播缓存失效）
PYTHONPATH=src python3 -m ebook_ab_breaker.cli degraded

# 跨槽白名单定向：发布 -> 回读白名单实际入组 -> 跨槽流量来源裁决 -> 同版 CUPED 弃读归属
PYTHONPATH=src python3 -m ebook_ab_breaker.cli --state-dir /tmp/eb_cross cross-slot
```

### 3. 启动 HTTP API 服务（容器或本机）

```bash
PYTHONPATH=src python3 -m ebook_ab_breaker.server --host 0.0.0.0 --port 8000
```

或使用 Docker Compose（默认宿主机端口 `18617` 映射到容器 `8000`）：

```bash
docker compose up --build
```

常用接口：
- `GET /healthz`：服务健康检查与当前目录头版本
- `GET /routes`：路由索引
- `GET /api/v1/ebook/catalog`：查看当前生效互斥槽位快照与历史版本
- `POST /api/v1/ebook/slots/allocate`：分配互斥槽位并写入目录快照
- `POST /api/v1/ebook/assign`：批量执行 FNV-1a 读者分流
- `POST /api/v1/ebook/dropout/evaluate`：执行 CUPED 首章弃读率护栏评估
- `POST /api/v1/ebook/srm/check`：执行样本比例失衡卡方检验
- `POST /api/v1/ebook/breaker/trip`：触发熔断并传播 `(catalog_version, config_hash)` 缓存失效
- `POST /api/v1/ebook/pipeline/run`：运行端到端全链路编排
- `GET /api/v1/ebook/audit/records`：查询防篡改快照账本与止损熔断凭证
- `POST /api/v1/ebook/targeting/publish`：发布跨槽白名单定向（目标校验、来源裁决、回读、`publication_id` 幂等）
- `POST /api/v1/ebook/targeting/readback`：回读白名单读者实际进入的实验组/推荐组
- `POST /api/v1/ebook/targeting/revoke`：撤销定向并发布不含该指令的新版本
- `POST /api/v1/ebook/targeting/attribute`：按实际曝光重映射借阅结局并用同版键评估弃读
- `GET /api/v1/ebook/targeting/publication?publication_id=...`：查询幂等发布账本
- `GET /api/v1/ebook/targeting/registry?layer_id=...`：查询实验在线/下线状态与有效推荐组

### 跨槽白名单定向约定

发布体在普通分槽字段（`experiments` / `targeting_rules` / `total_slots` / `hash_salt`）之外携带：

```json
{
  "publication_id": "pub_20261207_booklovers",
  "targeting_directives": [
    {
      "directive_id": "dir_booklovers",
      "experiment_id": "exp_genre_diversity",
      "target_variant_id": "mmr_diverse_top10",
      "priority_score": 200,
      "rule_type": "curation_whitelist",
      "reader_ids": ["wl_booklover_0002", "wl_booklover_0004"],
      "traffic_source_policy": "natural_owner"
    }
  ],
  "experiment_registry": [
    {"experiment_id": "exp_genre_diversity", "status": "active",
     "recommendation_groups": ["control_base", "mmr_diverse_top10"]},
    {"experiment_id": "exp_retired", "status": "offline", "recommendation_groups": ["legacy_top5"]}
  ]
}
```

- 白名单读者的 FNV 槽位若落在其他固定槽段，回读决策为 `CROSS_SLOT_WHITELIST_REDIRECT`，并带 `source_experiment_id` / `traffic_source` 流水；槽位快照区间永不被定向改写，固定实验承诺槽位守恒。
- 规则指向下线实验（`ERR_RULE_TARGET_EXPERIMENT_OFFLINE`）、未知实验（`ERR_RULE_TARGET_EXPERIMENT_UNKNOWN`）或无效推荐组（`ERR_INVALID_RECOMMENDATION_GROUP`）时整次发布 422 失败，目录头与内存生效版本保留原版。
- 同一 `publication_id` + 相同请求指纹重试（含重启后）返回 `idempotent_replay=true` 与原版本，不重复升版；同 id 不同载荷返回 409 `ERR_PUBLICATION_ID_CONFLICT`。
- 撤销发布后新发起的分流只认新版本；`/targeting/attribute` 与分流决策共用 `(catalog_version, config_hash)`，弃读监测按实际曝光归属聚合。

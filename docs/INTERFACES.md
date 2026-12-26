# 三层接口与交互契约规范（`INTERFACES.md`）

> **定位**：v2.5.5 正式封板契约（基于 v2.5.1–v2.5.3 合入 TA-Lib 0.8.4 / DuckDB 2.0.1 / pandas 3.1.2 / pyarrow 27 / PyYAML 6.0.5 / mypy 2.5.0 实测修正、排除表 33 项签字、`ASOF ORDER BY m.ts`、`BUILD_ID` 大小写双路校验与全 21 品种压测收口）。本文档定义单 Repo 三子目录（`data_layer/`、`backtest_engine/`、`strategy_search/`）之间**全部跨层交互边界、数据格式、CLI 入口、资源约束与校验规则**。
>
> **配套文档**：`DECISIONS.md`（架构、Negative List 与反过度工程铁律）
>
> **更新日期**：2026-12-23（并入 Stage -1 全部实测结论与 `AUDIT_REPLY_03/04/05` 收口，排除表 33 项签字，不新建独立 probe.md）

## 一、仓库结构与跨层交互总览

### 1. 目录、Git 与物理隔离约定
- **Git 仓库内部（Monorepo，单 Repo，跟踪代码/脚本/文档/测试）**：
  - `data_layer/`：原始 `1m` 行情同步校验、`5m`/`1h` 聚合（直接聚合原始 `mid_*`）、全量 TA-Lib 计算（含 tick volume 与 `CDL*`）、4 道门禁、逐标的宽表物化、DuckDB 视图生成与 `catalog.yaml` 导出；单一日期切分常量模块（`TRAIN_START = '2020-07-01'`、`BLIND_START = '2025-01-01'`）仅存在于此目录。
  - `backtest_engine/`：YAML 规则解析与校验、向量化信号求值、纯 NumPy `asi8` 撮合游标、`report.yaml` 统计与固定 Runner（仅 `run-train` 追加 `trials.jsonl`）。
  - `strategy_search/`：固定相对路径工作区；**仅代码/模板进 Git**（极简 Web AI 打包/拆分脚本、CLI 用法、Gemini API 脚本与固定 `prompt.md`，零抽象层、零适配器）。
  - `docs/`：`DECISIONS.md`、`INTERFACES.md`（双文档单一事实源，禁建双语镜像或重叠 review 仓库）。
  - `tests/`：三层单测、`tests/conftest.py`（强制隔离真实目录）+ 单文件 `tests/test_boundaries.py` 静态导入/边界测试。
- **核心资产 `.gitignore` 规则（全部走 OCI 备份，严禁进入 Git，严禁 `!strategies/**` 反包含写法）**：
  - `strategy_search/_drafts/`
  - `strategy_search/custom_features/`
  - `strategy_search/strategies/`
  - `strategy_search/reports/`
  - `strategy_search/trials.jsonl`
  - `strategy_search/notes.jsonl`
  - `strategy_search/catalog.yaml`
- **仓库外部隔离目录（不进 Git，由 `QUANT_CONFIG` 环境变量指向的 `config.yml` 指定；单 OS 账号，坚决不使用 OS 双账号隔离）**：
  - `config.yml`、原始 `1m` Parquet、宽表 Parquet、`BUILD_ID`、`duckdb_dir`（`train.duckdb` / `blind.duckdb`）、`blind_reports_dir` 及人工 `--dump-trades` 导出文件。
- **运行规模前提**：21 个品种、64GB RAM / 500GB 数据盘 / 128GB 系统盘；`data_layer/` `build` 与 `backtest_engine/` 回测均按**单标的逐个处理**，严禁将全品种全列同时加载进内存（不设人工磁盘容量估算门禁）。
- **静态边界测试判据（`tests/test_boundaries.py` 强制执行）**：
  1. 仅 `data_layer/` 允许读取 Parquet / 出现 `read_parquet`；
  2. 仅 `backtest_engine/` 允许只读连接 `train.duckdb` / `blind.duckdb`，禁止 `import data_layer`；
  3. `strategy_search/` 禁止 `import backtest_engine`、`import data_layer`、`duckdb`、`pyarrow`，回测只能通过子进程调用 `python -m backtest_engine.runner run-train`；
  4. `strategy_search/` 源码中禁止出现 `blind` 或 `--dump-trades` 字符串（子串匹配：该目录 `.py` 代码与注释中须避开 `blind` 英文子串，如勿写 `blind_spot`）；
  5. 日期切分字面量 `'2020-07-01'` 与 `'2025-01-01'` 全仓仅允许出现在 `data_layer/` 的唯一常量定义模块内；
  6. `report.yaml` 输出及构造代码严禁包含账户资金模型禁用字段（`equity`、`margin`、`leverage`、`cash_pnl`、`commission`、`financing`）；
  7. `scripts/oci_backup.py` 静态断言不得包含 `wide_parquet_dir`/`raw_parquet_dir`/`duckdb_dir`/`blind_reports_dir`/`.parquet`/`.duckdb`（独立于三层之外的最小红线护栏）。

### 2. 跨层交互矩阵

| 编号 | 交互方向 | 为什么交互 | 交互内容 | 交互载体 / 入口 |
| :--- | :--- | :--- | :--- | :--- |
| **I-1** | `data_layer` → `backtest_engine` | 引擎不碰 Parquet、不重复算指标 | 单连接逐标的投影查询 `5m`/`1h` 宽表、`build_meta` | 只读 DuckDB 视图 `features_5m`、`features_1h`、`build_meta` |
| **I-2** | `data_layer` → `strategy_search` | AI 需要合法列名、量纲提示与版本 | `build_id`、标的、基础列、精确指标命名与 `hint` | 只读静态文件 `strategy_search/catalog.yaml` |
| **I-3** | `strategy_search` → `data_layer` | 新特征必须先过防未来门禁再入库 | `_drafts/` 成对 `.md` + `.py`；返回门禁 JSON | `check-feature`（4 门禁）+ `build`（Gate 1/2 + 全量物化） |
| **I-4** | `strategy_search` → `backtest_engine` | AI 提交待测策略，不控执行与数据集 | `strategies/` 下 YAML + `track_id` + `iter` + `hypothesis` | 固定 Runner 单向入口 `run-train` |
| **I-5** | `backtest_engine` → `strategy_search` | AI 依据汇总统计归因迭代，禁看明细 | `report.yaml` + 紧凑 stdout + 精简 `trials.jsonl` | `reports/{track_id}_{iter}.yaml` + 只追加 `trials.jsonl` |

---

## 二、I-1：`data_layer` → `backtest_engine`（DuckDB 只读视图与聚合契约）

### 1. DuckDB 连接辅助约束与入口视图（单一时间切分常量 `2020-07-01` / `2025-01-01`）
- **连接辅助函数 `open_duckdb(...)`**：`data_layer/` 与 `backtest_engine/` 各自维护独立的 ~10 行极简 helper（禁跨层 import），所有 DuckDB 连接必须经此打开并全程使用 `with` 上下文管理关闭：
  - 强制执行 **`SET TimeZone = 'UTC'`**（防宿主机如 `+11` 时区与 CI `UTC` 发生跨月/跨年/快照漂移）；
  - 显式配置 `memory_limit`、`threads`、`temp_directory`；
  - 所有 SQL 路径、表名、列名拼接一律经过 **`_quote_ident` / `_quote_literal`** 转义（禁止裸 f-string 拼入 SQL）。
- **底层 Parquet 时间范围**：连续存储 **`2020-01-01` 起至今全部完整数据**（2020 上半年用于预热 `EMA_240`、`ADX_120` 等长窗口递归指标）。
- **双独立入口视图库**：
  - 训练入口：`train.duckdb`（主视图 **`WHERE ts >= '2020-07-01' AND ts < '2025-01-01'`**，4.5 年训练搜索期；`by_year["2020"]` 仅涵盖下半年）。
  - 盲测入口：`blind.duckdb`（主视图 **`WHERE ts >= '2025-01-01'`**；按 DuckDB 分支 A 设计：首次冷启动不存在时由 `build` 创建，常规 `build` **不删除且不写打开**已存在文件，`SELECT * FROM read_parquet(...)` 重开即自动见新列；唯一允许删除逃生口为 DuckDB 跨主版本格式不兼容时人工删库冷启动重建；`build` 严禁与 `run-train` 或 `run-blind` 并行）。
- **暴露视图**：
  - **`features_5m`**：`5m` 主回测视图（含 `5m` 基础列、`5m` 全量特征，以及已 `ASOF LEFT JOIN` 合入且带 **`_1h` 后缀**的闭合 `1h` 特征；不含 `1h` 基础列与裸 `1h` 特征列）。
  - **`features_1h`**：`1h` 主回测视图（含 `1h` 基础列与裸名 `1h` 特征，供纯 `1h` 策略直接回测）。
  - **`build_meta(build_id VARCHAR)`**：单行视图，**动态读取宽表目录下的 `BUILD_ID` 文本小文件**（DuckDB 2.0.1 实测 `read_text()` 为表函数、无 `file_exists`/`list_files`、`trim()` 不剥 `\n`/`\t`/`\r`、0 字节空文件返回 1 行 `''`；视图 SQL 固定为 `SELECT trim(t.content) AS build_id FROM read_text('<path>') AS t WHERE (SELECT count(*) FROM glob('<path>')) > 0 AND trim(t.content) <> ''`，**仅允许 `AS t`，禁写 `AS t(content)` 防 `BinderException`**；`BUILD_ID` 缺失或为空时视图返回 **0 行**而非报错，落盘严禁带尾空白）。`run-train` / `run-blind` 启动时必须做**无条件双路校验**（Python 读 `BUILD_ID` 文件不做 `.strip()` 直接 `re.fullmatch(r"[0-9a-f]{12}", raw)`，且 `build_meta.build_id == raw`；打开库前先断言 `Path.exists()`），否则报 `error_kind: dataset_unavailable`（`BUILD_ID` 写入端必须保证为 **12 位小写 hex 且无尾随空白**；实测上述缺失、0 字节、13 位、大写 12 位、带 `\n`/`\t`/`\r`、多行等非法情形均报 `dataset_unavailable`，仅合法 12 位小写 hex 通过）。

### 2. `1m` → `5m` / `1h` 聚合与基础列契约
- **原始 `1m` 校验（逐文件全量检查，严禁只嗅探首个文件）**：
  - 必须逐一校验所有原始 `1m` Parquet 文件的 schema（含 2 个键列 + `bid_*` + `ask_*` + **`mid_*`** + `volume`）；
  - 若 `ts` 为 `tz-aware UTC` 则剥离为 `tz-naive UTC datetime64[us]`（非 UTC、非时间类型或 `ns` 未强转即报错）；
  - **每个 `symbol` 内 `ts` 严格递增**、**`(symbol, ts)` 全局唯一**、`symbol` 满足 `re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", symbol)`；
  - 质检 SQL 统一采用 **`NOT (valid_expr)`** 并显式写出 `IS NOT NULL AND isfinite(...)`（禁写易反转的 `AND isfinite(...)` 违规条件）：`bid_*`、`ask_*`、`mid_*` 全部正数有限、`ask_open >= bid_open`、`ask_close >= bid_close`、**三侧（bid/ask/mid）各自**同侧 OHLC 满足 `high >= max(open, close)` 且 `low <= min(open, close)`；
  - **`volume` 允许为 `NULL/NaN`，非空值必须 `>= 0` 且有限（`float64`，禁截断为整型）**。
- **`volume` 异常诊断检查（非阻断，供人工排查）**：
  - `build` 期间统计各标的 `1m` 中满足 `volume IS NULL` 或 **`volume == 0` 且价格有变动**（`bid_high != bid_low OR bid_close != bid_open OR mid_high != mid_low OR mid_close != mid_open`）的行数；
  - 若计数 `> 0`，在 `build` stdout JSON 的 **`warnings`** 数组中追加 `{"symbol": "...", "code": "volume_null_or_zero_with_move", "count": <int>}`（**绝不回显价格或时间戳**，不阻断 `build` 退出码 `0`），由人工决定如何处理。
- **聚合规则（逐标的执行，禁 `ARRAY_AGG`）**：
  - 按 UTC floor 分桶，`ts` 为桶起点开盘时间；桶内 $\ge 1$ 根 `1m` 即成 bar（允许周末/圣诞/休市自然稀疏，不补空 bar，不设 `n_bars` 门禁）；
  - **`bid_*`、`ask_*`、`mid_*` 全部直接由原始 `1m` 列聚合**（**严禁用 `(bid+ask)/2` 重算 `mid_*`**），强制使用 **`FIRST`/`LAST`（或 `ARG_MIN`/`ARG_MAX`）/`MAX`/`MIN`**（严禁 `ARRAY_AGG`）；
  - `volume` 强制使用 **`COALESCE(SUM(volume), 0.0)`**；
  - **每个 `symbol` 各自裁剪末尾未满桶**（保留 `ts + 周期 <= max_symbol(1m_ts) + 1min`）。
- **`ASOF LEFT JOIN`（逐标的内存执行，不落盘 `wide_5m.parquet` / `wide_1h.parquet`，仅合入 `1h` 特征列，排除 `features_1h` 的 13 个基础列；不设陈旧度上限）**：

```sql
-- mem_5m / mem_1h_feats 均为当前标的内存帧（已由 Python 显式拼写 col AS col_1h 重命名，
-- 仅含 1h 特征列，严禁读取尚未 close 的 features_1h.parquet）
SELECT m.*, h_feats.* EXCLUDE (symbol, ts)
FROM mem_5m m
ASOF LEFT JOIN mem_1h_feats h_feats
  ON m.symbol = h_feats.symbol
 AND (m.ts + INTERVAL '5 minutes') >= (h_feats.ts + INTERVAL '1 hour')
ORDER BY m.ts;
```
  - **收盘边界唯一语义**：`1h` 指标在 `1h` bar 收盘时刻可见，故 `00:50` 的 `5m` bar 看不到 `00:00` 的 `1h` 指标（取 `23:00` 或 `NULL`），**`00:55`、`01:00`、`01:05` 三根 `5m` bar 看到同一根 `00:00` 的 `1h` 指标**（`h.ts + 1h <= m.ts + 5m`，无未来函数）。**落盘 SQL 末尾必须显式追加 `ORDER BY m.ts`**（实测 DuckDB 2.0.1 `ASOF LEFT JOIN` 不保持左表行序，`EUR_USD` 千列测试首个乱序下标 `212`，须强制排序保证行组有序与统计裁剪有效）。

- **Parquet 落盘强规范**：
  - **非有限 `NaN` → SQL `NULL`**：落盘前**必须逐列 `pa.array(arr, type=pa.float64(), mask=np.isnan(arr))`** 掩码为 PyArrow/SQL `NULL`（**严禁把 `inf` 一并掩码**，防 DuckDB 中 `NaN IS NULL = FALSE`、`NaN > 70 = TRUE` 误判；禁把 `from_pandas=True` 当等效替代；pandas 3 `str` 列转 Arrow 为 `large_string`，须显式对齐 schema）；
  - 时间列统一 **`TIMESTAMP[us]`**（无时区 UTC），严禁 `ns` 或 `TIMESTAMPTZ`；空表与非空表 schema 严格一致；
  - 数值列全部 **`float64`**，严禁 `float32`；全部断言 **`0 inf`**（报错仅输出列名，绝不回显 2025+ 数值/时间戳）；
  - **跨阶段标的覆盖一致性断言**：`symbols(raw_1m) == symbols(features_5m) == symbols(features_1h)`（防静默少跑标的；全程不产生 `wide_5m.parquet` / `wide_1h.parquet` 中间文件）。
- **并发锁与顺序落盘**：
  - `build` 全程持有内核级 **`fcntl.flock(LOCK_EX | LOCK_NB)`** 非阻塞排他锁（禁 PID 文件锁 / `.reserved` 锁文件；持锁期间禁 `fork`；遇并发快速失败不挂死）；
  - 失败时保留已写出的部分产物供排查，但 **`BUILD_ID` 必不存在**；
  - **`BUILD_ID` 必须在全部 Parquet、`train.duckdb`、`blind.duckdb`（首次创建时）与 `catalog.yaml` 全部写入成功后最后一步落盘**。
- **投影查询与单连接硬约束**：回测引擎**每轮仅开 1 次只读 DuckDB 连接**，按 `symbol` 循环执行 `SELECT <投影列> FROM <view> WHERE symbol = ? ORDER BY ts`（**严禁 `SELECT *`**，仅查 `ts`、`symbol`、8 个报价列与策略 YAML 实际引用的特征列）。
- **基础列清单（2 个键列 + 13 个数值基础列，共 15 列）**：`symbol`（`VARCHAR`）、`ts`（`TIMESTAMP[us]` UTC 无时区 `datetime64[us]`）、`bid_open`、`bid_high`、`bid_low`、`bid_close`、`ask_open`、`ask_high`、`ask_low`、`ask_close`、`mid_open`、`mid_high`、`mid_low`、`mid_close`、`volume`（全 `float64`）。

### 3. 全量 TA-Lib 注册表约定
- **开放范围**：全量 TA-Lib 指标（含基于 `volume` 的量价指标与 `CDL*` 形态识别），`1h` 镜像同集（在 `features_1h` 中为裸名，合入 `features_5m` 统一加 `_1h` 后缀）。
- **维持原厂口径**：**不做** `STOCH` 平坦窗口源头掩码、**不做** `MFI` 零量掩码，保留 TA-Lib 原厂输出尺度与预热 `NaN`（已知特性仅通过 `catalog.yaml` 的 `hint` 告知 AI）。
- **显式排除（全仓唯一事实源，共 33 项已签字冻结，严禁 `inf -> NaN` 静默掩码）**：基线 5 项：`MAXINDEX`、`MININDEX`、`MINMAXINDEX`（输出绝对行号）、`MAVP`（需序列型 `periods` 输入）、`ZIGZAG`（含绝对 bar 下标输出 `pivotidx`）；运行累加器 9 项：`AD`、`ASI`、`CUMSUM`、`NVI`、`OBV`、`PVI`、`PVT`、`VWAP`、`WAD`；`±inf`/溢出/巨值毒性 6 项：`SORTINO`、`RVOL`、`SHARPE`、**`COSH`、`EXP`、`SINH`**（后 3 项在高价品种 `BTC_USD`/`HK33_HKD` 触发 `exp(709)` 全列溢出 `inf`）；双输入非单品种算子 6 项：`ADD`、`SUB`、`MULT`、`DIV`、`BETA`、`CORREL`；趋势不衰减/Hilbert 6 项：`HT_DCPERIOD`、`HT_DCPHASE`、`HT_PHASOR`、`HT_SINE`、`HT_TRENDLINE`、`MAMA`；慢收敛 1 项：`KVO`。剔除后保留 **217** 函数（**827** 组合，展开 `N_5m = N_1h = 1,027`，最终宽表 `features_5m = 2,069` 列、`features_1h = 1,042` 列）。
- **周期白名单（替换原厂默认周期）**：`PERIODS = [6, 12, 24, 48, 60, 120, 240]`；非周期参数（`matype=0`、`nbdev=2`、`SAR` `acceleration=0.02, maximum=0.2` 等）固定原厂默认。
- **多周期精选组合（防笛卡尔积爆炸）**：
  - `MACD`：`fast ∈ {6, 12, 24}`、`slow ∈ {12, 24, 48}`（且 `fast < slow`）、`signal ∈ {6, 12}` → `macd_{f}_{s}_{sig}` / `macd_signal_{f}_{s}_{sig}` / `macd_hist_{f}_{s}_{sig}`（12 组）
  - `STOCH`：`fastk ∈ {6, 12, 24}`、`slowk ∈ {6, 12}`、`slowd ∈ {6, 12}`、`slowk_matype=0, slowd_matype=0` → `stoch_k_{fk}_{sk}_{sd}` / `stoch_d_{fk}_{sk}_{sd}`（12 组）
  - `ULTOSC`：`t1=6, t2=12, t3=24` 及 `t1=12, t2=24, t3=48`（2 组）
  - 其余函数冻结规则（防笛卡尔积爆炸，精确元组以 `data_layer/talib_registry.py` 模块级静态常量字典签字版为准）：① 单周期 + 非周期默认参数函数（如 `BBANDS`/`ALMA`/`T3`/`STDDEV`/`VAR`/`PERCENTILE`/`SWAK_BP` 等）：周期对齐 `PERIODS`（可精选 `{12, 24, 48, 120}` 控制总列数），非周期参数固定原厂默认；② 2 周期函数（如 `APO`/`PPO`/`ADOSC`/`STOCHF` 等）：每函数精选 2～3 组 `PERIODS` 对齐元组（`STOCHF` 的 `fastd` 取 `6`）；③ $\ge 3$ 周期复合函数（如 `STOCHRSI`/`KST`/`ICHIMOKU` 等）：每函数精选 1～2 组 `PERIODS` 对齐元组；④ 无周期函数（如 `FRACTAL`/`SAR`/`SAREXT`/`SI`）各 1 组原厂默认（须通过全注册表右端截断因果测试）。
- **精确输出分派与版本锁定**：多输出指标按精确输出名/索引分派（严禁静默回退第 0 列）；TA-Lib 输入须为连续 `np.float64`（`int64` 会抛错）；`registry.warmup_bars >= 实测 lookback`（TA-Lib 0.8.4 无 `abstract` 模块、`get_unstable_period()` 非 lookback，一律以干净序列实测前导 `NaN` 计数为准；内置 **`t3_240`** 实测 `lookback = 1,434`，须登记 `warmup_bars = 1434`，不受 Gate 2 自定义特征 `warmup_bars <= 720` 限制；全 21 品种 `h1_2020` 最短 `HK33_HKD` 为 `2,041` 根 `1h` bar，故 `2020-07-01` 首根 bar 非预期 `NaN = 0`；次长为 `adxr_240`/`trix_240` `718`、`tema_240` `717`、`t3_120` `714`）；**展开列名严禁含小数点 `.`**（非周期参数已固定原厂默认，严禁拼入列名，如规范命名 `alma_6`、`t3_240`、`percentile_120`，全部列名须满足 `re.fullmatch(r"[a-z][a-z0-9_]{0,63}", col)` 且不在 PyYAML 保留词集合内）；`build_id` 纳入 `raw` 逻辑指纹（按 symbol 排序的 `(symbol, rows, min_ts, max_ts)`）、`git rev-parse HEAD:data_layer`（`cwd=repo_root`）、`talib.__version__` 与防御式 `talib.__ta_version__`（实测为 `bytes`，须先 `decode` 再取首个空格前版本号）、**`requirements.lock` sha256** 及自定义 `.md/.py` 流式哈希；全部输出统一 `float64`（含 `CDL*`、`SUPERTREND` direction、`FRACTAL` 等全部非 `float64` 输出均须强转）；内置 `CDL*` 离散列 `{-100, 0, 100}` 不受自定义特征 `nunique > 8` 约束。

---

## 三、I-2：`data_layer` → `strategy_search`（只读 `catalog.yaml`）

- **只增不改原则**：已入库列名与计算口径永不原地修改；`build` 开始时先作废旧 `catalog.yaml`，全部构建成功后重新生成（该文件在 `.gitignore` 内，随核心资产走 OCI）。
- **Schema（`base_columns` 仅列 13 个数值列 + `talib` 扁平基名映射 + `hint` 纯信息性提示）**：
  - `talib` 键为列基名（`tf: "5m|1h"` 表示 `5m` 与 `1h` 镜像同集：在 `features_5m` 中为裸名 `5m` 列及带 `_1h` 后缀的闭合 `1h` 列，在 `features_1h` 中为裸名 `1h` 列）。
  - `hint` 为纯信息性说明（零阻断校验，不违反无单位隔离约束），用于提示易踩坑指标的量纲/极性/原厂特性（如 `roc_*`: `pct x100`；`willr_*`: `[-100, 0]`；`max_*`/`min_*`: `含当前bar, 突破需shift(1)`；`mom_*`/`trange`/`atr_*`: `原始价格差`；`mfi_*`: `volume==0时返回0.0`；`stoch_*`: `原厂输出, 平坦窗后可能混入0`；`ema_240`/`adx_120`: `H1 2020预热`；`sarext`: `negative value encodes short-side SAR level`；`acos`/`asin`: `domain [-1, 1]; NaN when |mid| > 1`；`fractal_*`: `0.0 = none, 100.0 = fractal detected (not +-1)`）。

```yaml
build_id: "a1b2c3d4e5f6"
git_tree: "<40hex>"
talib_version: "0.8.4 (C 0.8.4)"
raw_fingerprint_sha256: "<64hex>"
requirements_lock_sha256: "<64hex>"
symbols: ["EURUSD", "XAUUSD"]
timeframes: ["5m", "1h"]
periods: [6, 12, 24, 48, 60, 120, 240]
base_columns:
  - bid_open
  - bid_high
  - bid_low
  - bid_close
  - ask_open
  - ask_high
  - ask_low
  - ask_close
  - mid_open
  - mid_high
  - mid_low
  - mid_close
  - volume
talib:
  # 扁平映射：列基名 -> { tf: "5m|1h", warmup_bars: <int>, hint?: <str> }（含 MACD/STOCH/CDL* 全名单）
  rsi_12: { tf: "5m|1h", warmup_bars: 12 }
  roc_24: { tf: "5m|1h", warmup_bars: 24, hint: "pct x100 (0.5 = 50 bps)" }
  max_24: { tf: "5m|1h", warmup_bars: 24, hint: "includes current bar; use shift(1) for breakout" }
custom:
  # 键名为 features_5m 视图最终列名（1h 自定义特征带 _1h 后缀；features_1h 中使用裸名）
  zscore_close_24: { tf: "5m", warmup_bars: 24, desc: "mid_close 24周期Z分数; 0/0填0.0" }
```

---

## 四、I-3：`strategy_search` → `data_layer`（`_drafts/` 草稿、模板与 4 道门禁）

### 1. `.md` 自定义特征标准化模板（头部必须为 ```yaml 围栏块）

````markdown
```yaml
name: zscore_close_24            # [a-z][a-z0-9_]{0,63} 且禁 PyYAML 保留词
timeframe: "5m"                  # "5m" | "1h"
periods: [24]                    # 必须全部属于 PERIODS；无周期填 []
depends_on: ["mid_close"]        # 仅允许基础列或内置 TA-Lib 列，严禁引用自定义特征
outputs: ["zscore_close_24"]     # 基名，禁以 _1h 结尾，不与已有列撞名
warmup_bars: 24                  # 非负整数，<= 720
degenerate_fill:                 # 仅在 .md 校验为含非空 note 的 dict；不参与与 META 的 6 键判等
  note: "std==0 时返回 0.0，确保预热后无 NaN/inf"
  zero_denominator: 0.0
```

## 数学定义与直觉
<公式说明>
````

### 2. `.py` 契约（AI 写入 `strategy_search/_drafts/`；通过门禁后移入 `strategy_search/custom_features/` 不可变）

```python
META = {
    "name": "zscore_close_24",
    "timeframe": "5m",
    "periods": [24],
    "depends_on": ["mid_close"],
    "outputs": ["zscore_close_24"],
    "warmup_bars": 24,
}

def compute(df):
    """输入仅含 META['depends_on'] 列（单标的 ts 升序 float64）；
    输出仅含 META['outputs'] 列（索引对齐、全 float64、禁 bool）。
    数组初始化禁 np.empty（用 np.zeros / np.full(..., np.nan)）；
    多输出衍生列必须以主线有限性协同掩码，禁在预热期泄露假 0/1/-1。"""
    ...
```

- **`build` 运行切片约定**：`build` 运行自定义 `compute(df)` 时，从该标的 `depends_on` 首次全部非 `NULL` 的行起切片喂入（配 `RangeIndex`），前导行填回 `NaN`；若整列全 `NULL` 则输出全 `NaN`。

### 3. CLI 命令、JSON 返回与退出码
- **路径与符号链接通用硬约束**：`check-feature` 与 `build` 读取 `_drafts/`、`custom_features/` 时，同样强制父目录及目标 `.md`/`.py` 文件均非符号链接（`not p.is_symlink()`）且 `resolve().is_relative_to(base_dir.resolve())`；`<feature_name>` / `outputs` 强制 **`re.fullmatch(r"[a-z][a-z0-9_]{0,63}", name)`** 且不在 `{on,off,yes,no,true,false,null}` 中（防 PyYAML `0x1f`/`1_000`/`007`/`12:30` 与布尔碰撞）。
- **单特征即时门禁（作用于 `strategy_search/_drafts/`，跑完整 4 道门禁）**：
  `python -m data_layer.cli check-feature <feature_name>`
  - **Gate 1（`≤ 120 行` 单一 `ast.NodeVisitor` + 并列 `≤ 10 行` 源码/注释文本预扫描，合计预算 `≤ 130 行`，不运行代码）**：文本预扫描拦截源码及注释中 `blind`/`--dump-trades` 子串（同归 `failed_gate: "gate_1"`）。AST 仅允许导入 `numpy`、`pandas`、`talib`、`math`（无 `scipy.signal`，禁止 `from ... import *`）；`visit_ImportFrom` 同步检查被导入符号名（`alias.name`，含 `as` 别名）不得命中禁用集合；封禁 `§二.3` 全部排除的 TA-Lib 函数、内置名 `getattr`/`setattr`/`delattr`/`eval`/`exec`/`compile`/`__import__`/`open`/`globals`/`locals`/`vars`/`dir`/`breakpoint`/`input`/`type`/`object`/`slice`；禁所有 `attr.startswith("_")`（全面封禁 dunder 属性访问）、`talib.abstract`/`talib.set_*`、`empty`/`empty_like`/`bfill`/`ffill`/`interpolate`/`roll`/`eval`/`query`/`rank`/`sort_index`/`sort_values`/`flip`/`flipud`/`gradient`/`convolve`/`cumsum`/`cumprod`/`cummax`/`cummin`/`expanding`/`resample`/`groupby`/`asfreq`/`aggregate`/`random`/`default_rng`/`RandomState`/`seed`/`time`/`now`/`today`/`uuid`/`fromfile`/`io`/`tofile`；禁 `read_*`/`to_*` I/O 方法（**明确豁免 `.to_numpy`/`.to_frame`/`.to_dict`/`.to_list`**）及无前缀 NumPy I/O 函数 `save`/`savez`/`savez_compressed`/`savetxt`/`load`/`loadtxt`/`genfromtxt`/`fromregex`；禁 `fillna(method=...)`、`rolling(center=True)`、`[::-1]`、负数或变量参数 `shift`/`diff`/`pct_change`（**须同时检查位置参数 `args` 与关键字参数 `keywords`**）；节点 $\le 300$。
  - **Gate 2（契约/依赖/参数，不运行代码）**：`.md` 头部 YAML 同用拒重复键/alias/merge `SafeLoader`，只比对 `.md` 头部 YAML 与 `META` **同名 6 键严格相等**（另验 `degenerate_fill` 为含非空 `note` 的字典）；`name`/`outputs` 满足 `[a-z][a-z0-9_]{0,63}` 且禁 PyYAML 保留词、`outputs` 禁以 `_1h` 结尾与撞名；`depends_on` 禁引用自定义特征且禁含 `ts`；**仅在已知周期参数位（`rolling`/`ewm`/`talib.*`/`META["periods"]`）** 校验 `PERIODS` 整数字面量（`talib.*` 禁非周期 kwargs）；`ewm(...)` 仅允许使用 `span=<PERIODS整数字面量>` 且必传 `adjust=False`（禁 `alpha`/`com`/`halflife`，允 `min_periods`/`ignore_na`）；`shift(k)` 为正整数且 `k <= warmup_bars`，`warmup_bars <= 720`。
  - **Gate 3（沙箱试跑，`subprocess.run(timeout=...)` + `resource.setrlimit(RLIMIT_AS)`）**：子进程环境变量强制设置 `OPENBLAS_NUM_THREADS=1`、`OMP_NUM_THREADS=1`、`MKL_NUM_THREADS=1`、`MALLOC_ARENA_MAX=2`，有效 `RLIMIT_AS = min(target, hard_limit)`（默认目标 `>= 1024MB`，不开 `-W error`）；**`numpy.load(..., allow_pickle=False)` 只读传数**；**双标的采样**（`train` 视图内取「字母序首标的 + 有效 train bar 最多的标的」，去重；单标的夹具退化为 1 个），自各自 `depends_on` **首次全部非 `NULL` 行**起按 `ts` 升序取至多 `5000` 根有效 bar（不足取全部；若 **`int(n * 0.3) <= warmup_bars`** 则报 `failed_gate: "insufficient_sample"` 拒跑）；输出索引对齐、全 `float64`（禁 `bool`）、0 `inf`、`warmup_bars` 后 0 `NaN`、每列 `nunique > 8`（预热期 `NaN` 满足 SQL `NULL` 掩码约定）。
  - **Gate 4（确定性因果检验）**：同一受限子进程内，固定切点 **`[max(1, warmup_bars // 2), int(n*0.3), int(n*0.6), int(n*0.9)]`** 去重，执行 (a) 固定种子 `default_rng(20250101)` 切点后 `× (1 + uniform(-1e-9, 1e-9))`、(b) 切点后 `× 10.0` 大扰动、(c) `cut > warmup_bars` 时直接传 `df.iloc[:cut]` 截断对比；所有切点均须断言 `NaN` 掩码完全一致且重叠有限行 `max|Δ| == 0`，仅 **`cut > warmup_bars` 的切点（含截断测试）**强制断言有限重叠行数 `> 0`（严禁空集默认 `0` 误过）。
  - PASS 后自动将成对 `.md` + `.py` 移入 `strategy_search/custom_features/`（同名直接拒绝）。
  - stdout 固定 **JSON**（`json.dumps(..., allow_nan=False)`；退出码：`0`=pass，`1`=门禁失败，`2`=用法/样本不足/IO 错误）：
    `{"status": "pass|fail", "feature": "...", "failed_gate": "md_schema|meta_mismatch|gate_1|gate_2|gate_3|gate_4|insufficient_sample|internal_error|null", "reason": "..."}`
- **全量重建**：
  `python -m data_layer.cli build`
  - 全程持有 **`fcntl.flock(LOCK_EX | LOCK_NB)`** 非阻塞排他锁；**重建完成并校验通过前不删除历史产物**，且空 `raw_parquet_dir`（0 文件或 0 品种）必须报错拒跑；
  - 对 `custom_features/` 仅重跑轻量 **Gate 1 + Gate 2**；逐标的完成原始校验（含 `volume` 空/零有波动诊断汇总，非阻断写入 `warnings`）、`FIRST`/`LAST` 聚合（含原始 `mid_*`）、特征计算（`np.isnan`→SQL `NULL`）、`ASOF LEFT JOIN` 与同目录 `.tmp` 宽表 Parquet 流式写出，全阶段**严禁回显 2025+ 数值或时间戳**；断言全数值列 `0 inf` 与跨层标的集合完全一致；预检及构写 `.tmp` 阶段（lock/git/config/symlink/raw_validate/非空校验/Gate 1-2/写 `.tmp`/跨层标的一致性/计算 `build_id`）任一失败时，删除 `.tmp` 并保留原有一致的宽表、`train.duckdb`、`catalog.yaml` 与 `BUILD_ID`；
  - 校验通过进入提交阶段后，先删 `BUILD_ID`，再 `os.replace` 替换 `features_5m.parquet` / `features_1h.parquet`、重建 `train.duckdb`（`blind.duckdb` 仍遵循分支 A：仅首次不存在时创建，常规 `build` 不删除且不写打开）、写 `catalog.yaml`（无中间宽表文件需清理），**最后一步写入新 `BUILD_ID`**（此阶段失败确保 `BUILD_ID` 不存在）；对 `custom_features/` 新列失败时精确报 **`feature_name + symbol`**；URL 经 `redact()` 脱敏为 `<REDACTED_PAR_URL>`。
  - stdout 固定 **JSON**（`json.dumps(..., allow_nan=False)`；退出码：`0`=成功，`1`=阶段失败，`2`=配置或 IO 错误）：
    `{"status": "ok|error", "build_id": "a1b2c3d4e5f6", "catalog_path": "...", "stage": "raw_validate|aggregate|features|merge|asof|view|null", "warnings": [], "reason": null}`

---

## 五、I-4 & I-5：`strategy_search` ↔ `backtest_engine`（策略、Runner 与报告）

### 1. 策略 YAML Schema（单文件 $\le 16\text{KB}$，禁重复键/别名/未知字段，空文件或根节点非 `dict` 报 `yaml_schema`）

```yaml
strategy_id: "strat_eurusd_001"
timeframe: "5m"                  # 选填: "5m" | "1h"，默认 "5m"
symbols: ["EURUSD"]              # 必填、非空、元素唯一（重复报 yaml_schema），必须在视图 DISTINCT symbol 中

long:                            # long / short 至少启用一个；启用方向 entry 与 exit 必填
  stop_loss_pct: 0.01            # 选填: [0.002, 0.005, 0.01, 0.015, 0.02]；省略=0.02(system_stop)
  take_profit_pct: 0.02          # 选填: [0.002, 0.005, 0.01, 0.015, 0.02, 0.03, 0.05]；省略=不启用
  max_hold_bars: 48              # 选填: [6, 12, 24, 48, 60, 120, 240]；省略=不启用
  entry:                         # 单方向 entry+exit 合计节点 <= 8，嵌套深度 <= 3（根=1）
    and:                         # and / or 至少 2 个子节点；无 not
      - { cross_above: ["rsi_12", 30] }            # 第一操作数必为列，第二操作数可为列或常量（仅 int/float，转 float64）
      - { greater: ["mid_close", "ema_24"] }
  exit:
    or:
      - { cross_below: ["mid_close", "ema_24"] }
      - { greater_equal: ["rsi_12", 70] }
```

- 特征名不存在时报 `error_kind: feature_not_registered`，并在 `error_message` 中通过标准库 `difflib.get_close_matches` 附带最多 3 个相近合法列名（`did-you-mean`）提示。

### 2. 固定 Runner CLI（路径白名单校验，拒符号链接，单连接逐标的执行）
- **AI 唯一允许入口（锁死 `train.duckdb`，硬拒 `--dump-trades`）**：
  `python -m backtest_engine.runner run-train --strategy <filename.yaml> --track-id <id> --iter <n> --hypothesis "<text>"`
  - `track_id` 与 `strategy_id` 强制 **`re.fullmatch(r"[a-z][a-z0-9_]{0,63}", id)`**（禁 PyYAML 保留词；策略 YAML 与 config YAML 均须在 Loader 层禁重复键[顶层/嵌套/数组]、anchor `&`、alias `*`、merge key `<<` 及未加引号 `on`/`off`/`yes`/`no`/`true`/`false`/`null` 键与值），`filename.yaml` 仅允许基名（禁路径分隔符），`iter` 为非负整数（拒绝 `bool`）；
  - 校验 `strategies/`、`reports/` 父目录以及目标 `strategy` / `report` 文件均非符号链接（`not p.is_symlink()`），且 `p.resolve().is_relative_to(base_dir.resolve())`；
  - **报告路径由 Runner 自动派生**：`strategy_search/reports/{track_id}_{iter}.yaml`（强制 `open(report_path, "x", encoding="utf-8")` 原子防覆盖；落盘顺序：先写 `report.yaml`，再加 `fcntl.flock` 追加 `trials.jsonl`）；
  - **异常与退出码**：严禁宽泛 `except Exception` 吞掉代码 bug（未预期异常记 `error_kind: "internal"` 并返回 `exit 1`）；任一策略 `symbol` 在视图中 `0` 行或全标的失败必须返回 `exit 1`；退出码 `0`=ok，`1`=error（仍输出 `report.yaml` 与错误行 `trials.jsonl`）；
  - **紧凑 stdout**：仅输出 `< 1KB` 单行 JSON 摘要（`json.dumps(..., allow_nan=False)`），严禁倾倒整份 `report.yaml` 或交易明细。
- **人工盲测入口（绝不写 `trials.jsonl`）**：
  `python -m backtest_engine.runner run-blind --strategy <filename.yaml> --out-report <path> [--dump-trades <path>]`
  - `--strategy` 强制落在 `strategy_search/strategies/` 内；`--out-report` 与 `--dump-trades` **均强制落在 `blind_reports_dir` 内**（全部经 symlink 与 `is_relative_to` 校验）。
  - **`--dump-trades` 中 `exit_ts` 固定语义**：开盘平仓（`exit_sig`）与盘中触发（`system_stop`/`stop_loss`/`take_profit`）记**该 bar 开盘 `ts`**；收盘平仓（`max_hold_bars`/`eod_close`）记**该 bar 收盘时间 `ts + timeframe`**。

### 3. 撮合前置断言与游标契约
- 单轮回测只打开 **1 次**只读 DuckDB 连接（强制 `SET TimeZone='UTC'`），按 `symbol` 逐个执行 `WHERE symbol = ? ORDER BY ts`；
- 撮合入口断言：单标的 `symbol` 非 `None`、`ts` 严格递增且唯一、8 个报价列正数有限且 `ask_open >= bid_open`、`ask_close >= bid_close` 及同侧 OHLC 合法、`entry_sig`/`exit_sig` 严格 `ndim == 1` 且 `dtype == bool`、时间数组先剥离至 naive UTC 后统一 `us` 精度；
- 主循环采用 **`pd.DatetimeIndex(ts).as_unit("us").asi8`**（或 tz-naive `ts.to_numpy(dtype="datetime64[us]").view("int64")`；禁对 `Series` 直接调 `.as_unit`）整数时钟去装箱，平仓记录时才重建时间戳；严格维持 `assert not (exited and pending_entry)` 两态机不变量；
- 统计函数入口强制 **`np.all(np.isfinite(r))`**，`-0.0` 归一化为 `0.0`，一切比较判定在**未舍入 `float64`** 上完成；断言 `sum(exit_reasons.values()) == trade_count`；**YAML 落盘前递归将 NumPy 标量转为 Python 原生 `float`/`int`/`bool`、非有限浮点转 `None`**，并断言产出 YAML 文本不含 `.nan`/`.inf`/`!!python/`。

### 4. `report.yaml` Schema（`run-train` 与 `run-blind` 同构）

```yaml
status: "ok"                     # "ok" | "error"
error_kind: null                 # "yaml_schema" | "feature_not_registered" | "dataset_unavailable" | "internal" | null
error_message: null              # status == "error" 时输出脱敏错误文本（未知特征含 did-you-mean）
strategy_id: "strat_eurusd_001"  # 解析 YAML 前失败则为 null
dataset: "train"                 # "train" | "blind"
build_id: "a1b2c3d4e5f6"
cost_model: "spread_only"
actual_start_ts: "2020-07-01T00:00:00"
actual_end_ts: "2024-12-31T23:55:00"
signal_warnings: []              # 仅纯事实诊断（无业务门禁），如某引用列全窗 n_valid==0、never_fired 或 always_true

overall:                         # 0 笔交易时，依赖交易样本的统计字段为 null
  trade_count: 142
  win_rate: 0.5211               # count(r_i > 0) / N
  total_return_sum: 0.1704       # Σ r_i（逐笔算术和）
  total_return_compound: 0.1773  # expm1(Σ log1p(r_i))；任一 1+r_i <= 0 钳位 -1.0；Σlog1p > 709 记 null
  avg_return: 0.0012             # mean(r_i)
  geo_mean_return: 0.00115       # expm1(mean(log1p(r_i)))；任一 1+r_i <= 0 钳位 -1.0
  profit_factor: 1.48            # 0笔或全平盘->null; 无亏有盈->999.0; 无盈有亏->0.0
  sharpe: 0.1135                 # mean(r)/std(r, ddof=1) 逐笔不年化; n<2或np.all(r==r[0])或std==0->null
  max_drawdown_ledger: 0.0412    # 各 (symbol, direction) 独立账本累计和回撤最大值
  max_drawdown_combined: 0.0412  # 无资金权重逐笔合并排序累计和回撤参考值
  avg_hold_bars: 18.4
  reentry_signal_count: 27       # 最后一根 bar 平仓不计入
  exit_reasons:                  # 之和必须 == trade_count
    system_stop: 0
    stop_loss: 21
    take_profit: 34
    max_hold_bars: 19
    exit_sig: 67
    eod_close: 1

by_direction:
  long: { ... }                  # 结构同 overall；已启用0笔则 trade_count: 0 其余 null
  short: null                    # 未启用方向为 null

by_year:                         # 瘦身：仅 6 项核心字段（按入场 bar UTC 年份，每年重置 C_0=0，省略 0 笔年份；"2020" 仅下半年）
  "2020":
    trade_count: 31
    win_rate: 0.5161
    total_return_sum: 0.042
    profit_factor: 1.41
    sharpe: 0.102
    max_drawdown_ledger: 0.025

by_symbol:                       # 瘦身：6 项核心字段 + stop_hit_rate（防高硬止损率如 BTC 62% 被总览掩盖）
  EURUSD:
    trade_count: 142
    win_rate: 0.5211
    total_return_sum: 0.1704
    profit_factor: 1.48
    sharpe: 0.1135
    max_drawdown_ledger: 0.0412
    stop_hit_rate: 0.1479        # (system_stop + stop_loss) / trade_count；0笔则 null
```

### 5. `trials.jsonl`（Runner 独占追加）与 `notes.jsonl`（AI 事后归因）
- **`strategy_search/trials.jsonl`（仅 `run-train` 追加，仅用标准库 `fcntl.flock` + `json.dumps(..., allow_nan=False)`）**：
  - `ts` 必须为真实 UTC ISO-8601（`...Z`）；`strategy_sha256` 为原始策略 YAML 字节流 SHA-256 十六进制前 12 位；解析 YAML 前失败时 `strategy_id`/`strategy_sha256`/各统计字段为 `null`，`directions` 为 `[]`。

```json
{"ts": "2026-12-19T12:00:00Z", "track_id": "trk_01", "iter": 3, "directions": ["long"], "strategy_id": "strat_eurusd_001", "strategy_sha256": "9f86d081884c", "build_id": "a1b2c3d4e5f6", "status": "ok", "trade_count": 142, "total_return_sum": 0.1704, "win_rate": 0.5211, "profit_factor": 1.48, "max_drawdown_ledger": 0.0412, "hypothesis": "...", "report_path": "strategy_search/reports/trk_01_3.yaml"}
```

- **`strategy_search/notes.jsonl`（AI 读完 `report.yaml` 后自行追加的事后归因）**：

```json
{"track_id": "trk_01", "iter": 3, "attribution": "negative: 2022 震荡市止损过密，下一步尝试 1h EMA 过滤"}
```

---

## 六、仓库外 `config.yml` Schema（由 `QUANT_CONFIG` 环境变量唯一定位，不进 Git）

- **严格校验**：拒绝任何未知键（拼错键名立即报错）；YAML 解析报错必须使用 `raise ... from None`（防 PyYAML 在 traceback 中回显 `par_url`）；严禁将 `--par-url` 或 `--token` 作为 CLI 参数传入。
- **脱敏纯函数 `redact(text: str, par_url: str) -> str`**：
  ```python
  def redact(text: str, par_url: str) -> str:
      if par_url:
          text = text.replace(par_url, "<REDACTED_PAR_URL>")
      return re.sub(r"https?://[^\s\"'<>)\]]*objectstorage\.[^\s\"'<>)\]]+", "<REDACTED_PAR_URL>", text)
  ```
  （排除引号/括号等边界字符，避免破坏 stdout JSON 转义。）
- **通用文件工具**：文件哈希一律使用流式 `hashlib.file_digest()`（禁整文件 `read_bytes()`）；脚本内部路径与 **`git` 子命令 `cwd=repo_root`** 均基于 `__file__` / 仓库根目录解析（禁依赖调用者 CWD）。

```yaml
oci:
  par_url: "https://objectstorage...."      # 经 redact() 脱敏为 <REDACTED_PAR_URL>
  backup_prefix: "quant_v2_backup/"         # 仅独立人工/定时 OCI 备份工具消费，三层运行期代码不读

paths:
  # 仓库外隔离路径（AI 禁读）
  raw_parquet_dir: "/data/raw_parquet"
  wide_parquet_dir: "/data/wide_parquet"    # 存放 features_5m.parquet / features_1h.parquet / BUILD_ID
  duckdb_dir: "/data/duckdb"                # 存放 train.duckdb / blind.duckdb
  blind_reports_dir: "/data/blind_reports"  # 存放盲测报告与人工 --dump-trades 导出
```

---

## 七、测试、CI 与独立运维脚本约定

1. **测试环境强制隔离（`tests/conftest.py`）**：启动即检测 `QUANT_CONFIG` 与任何数据读写路径，凡落入 `tmp_path` 之外的真实目录直接报错拒跑（防单测误删真实数据）。
2. **防假通过硬规则**：
   - 所有 `pytest.raises(...)` 必须带 `match=`；
   - 平盘测试必须使用**真平盘**（`open == high == low == close`），严禁用 `±1e-7` 模拟；
   - 必含覆盖：`len=0/1/2`、首根 `t=0` 无负索引绕回、**价格镜像对称测试**（翻转价格验证多空对称）、3～5 根极小真实 `bid`/`ask` 切片手算 golden test、预热期 `IS NULL = TRUE` 与预热后 `0 NaN`、`2020-06-30T23:55:00` vs `2020-07-01T00:00:00`、`2024-12-31T23:55:00` vs `2025-01-01T00:00:00`、跨年 `22:00–23:59Z` 归属、空表与非空表时间戳 schema 一致、示例策略 YAML 真值表方向断言；所有 fake/mock 必须忠实于真实外部 schema。
3. **CI 与依赖锁**：`pyproject.toml` Python 版本与 ruff/mypy 配置保持一致并在 CI 实际执行；CI 包含干净 venv 安装 smoke test 且全部检查不静默跳过（使用 `if: always()` 或等效机制）；可选交叉验证库（如 `tulipy`、`pandas-ta-classic`、`truststore`）严禁混入主运行时依赖锁文件。
4. **`scripts/oci_backup.py` 备份契约与原始数据拉取说明（不属三层运行期代码）**：
   - **仅备份/恢复 `strategy_search/` 7 项核心资产**（`_drafts/`、`custom_features/`、`strategies/`、`reports/`、`trials.jsonl`、`notes.jsonl`、`catalog.yaml`）；精确相对路径白名单、拒绝越界与 symlink（`os.walk` 不跟 symlink）；一切生成数据（`raw_parquet/`、`features_*.parquet`、`*.duckdb`）严禁入备份；
   - 备份归档 `trials.jsonl` 前须持 `fcntl.flock(LOCK_SH)`，归档内必含 **`manifest.sha256`**（相对路径 + sha256）；
   - 恢复**必须显式传 `--to <dir>`**（无参数报错，非空目标拒覆除非 `--force`），严格按 **`.partial` → `testzip()` → 验 `manifest.sha256` → 仅落盘白名单且默认不覆盖已存在文件** 顺序执行；
   - 严禁仅凭字节 `size` 判同跳过；OCI 返回 **`401/403` 立即失败**（禁无限重试）；全部日志/错误/清单输出必须经 `redact()` 脱敏（无 `objectstorage`）；
   - **上游原始数据重建（与 `oci_backup.py` 解耦，步骤写入 `README.md`）**：`raw_parquet/` 由 OCI 既有原始 CSV 归档源独立拉取/重建（若编写拉取脚本，按 UTC 月分片 + `.empty` 空月标记 + 翻页重叠 1 根去重 + `.partial` 原子 `replace` + `PAR md5` 先判 32 位 hex 再解 24 位 base64）；`config.yml` 不入备份，新机手工引导；恢复验收附 Git 内 **1 条 canary 策略参考结果**（`1e-12` 相对容差），若 `BUILD_ID` 变化则历史 `trials.jsonl`/`reports/` 不可变封存、新搜索开新 `track_id`。
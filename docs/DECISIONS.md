# 系统架构与工程决策清单（含 Negative List）

> **状态**：v2.5.5 正式封板（基于 v2.5.1–v2.5.3 合入 TA-Lib 0.8.4 / DuckDB 2.0.1 / pandas 3.1.2 / pyarrow 27 / PyYAML 6.0.5 / mypy 2.5.0 实测修正、排除表 33 项签字与全 21 品种压测收口）
>
> **下一步**：按「单 Repo 骨架 + `.gitignore` + `tests/conftest.py` / `test_boundaries.py` → `data_layer/` → `backtest_engine/` → `strategy_search/`」顺序开工编码
>
> **更新日期**：2026-12-23
>
> **核心结构**：单 Repo 三子目录（`data_layer/` + `backtest_engine/` + `strategy_search/`）+ 仓库外运行时隔离目录（单 OS 账号，21 品种，64GB RAM / 500GB 数据盘 / 128GB 系统盘）

## 一、顶层架构与全局约束

1. **三层硬解耦与单向接口访问**

   系统采用**单 Repo 三子目录**组织，严格拆分为**数据基座（`data_layer/`）**、**回测引擎（`backtest_engine/`）**、**策略搜索引擎（`strategy_search/`）**三层，接口是层间唯一通道（子模块内部不设抽象基类/工厂接口）：

   * **Parquet 对回测层与搜索层严格不可见（读禁止）**：Parquet 是数据基座内部存储格式，回测层与搜索层严禁传 Parquet 路径、扫描数据目录或读取底层行情/特征 Parquet。（唯一例外：回测引擎仅在人工显式调用 `run-blind --dump-trades` 时导出单次逐笔明细，默认不落盘。）

   * **搜索层不直接连库读行情**：搜索层严禁直连 `train.duckdb` 或 `blind.duckdb`，只能调用固定 Runner `run-train` 提交策略并读取 `report.yaml`、查阅只读 `catalog.yaml`，以及读取自身历史策略 YAML、自定义特征文件与 `trials.jsonl`，并维护事后归因文件 `notes.jsonl`；搜索层严禁读取或触发导出逐笔明细。

2. **AI 作用域边界、单 OS 账号与物理隔离**

   AI 仅存在于**策略与特征生成侧**（生成 `strategy_search/_drafts/` 下的 `.md`/`.py`、`strategy_search/strategies/` 下的策略 YAML 及 `strategy_search/notes.jsonl`）。**AI 不参与回测执行过程，不持有 `blind.duckdb` 连接**。`blind.duckdb`、盲测输出、`config.yml` 与原始 Parquet 一律放在仓库外部的隔离目录中；回测由固定 Runner 统一执行，且**仅 `run-train`** 由 Runner 独占追加写入 `trials.jsonl`。

   * **执行机制与权限边界说明**：**坚决不使用 OS 双账号隔离**；项目代码层依赖 Runner 与 `data_layer` 的路径白名单 + symlink 校验、`tests/test_boundaries.py` 静态导入/边界测试、`tests/conftest.py` 禁碰真实目录护栏，以及受限子进程沙箱执行自定义 `compute(df)`。单 OS 账号且具备终端权限时，仓库静态扫描**无法技术阻止** AI 会话直接从命令行打开外部文件，因此“AI 会话禁读 `blind.duckdb` 数据行”须同时依赖 **AI 工具授权配置 + 人工纪律**（`run-train` 硬锁 `train.duckdb`；`run-blind` 为人工入口）。

3. **复用 OCI PAR URL 数据，代码零继承，原始 `mid_*` 直用**

   历史 `1m` 原始行情（含 `bid_*`、`ask_*`、`mid_*` 与 `volume`）直接复用 OCI PAR URL 中的既有数据，不重新向交易接口拉取历史；`5m` / `1h` 统一由 `1m` 直接聚合生成（**直接使用原始 `mid_*`，不以 `(bid+ask)/2` 重算**，避免增加复杂度并与原生 OANDA `mid` 保持一致）。代码仓库从零新建，不沿用旧代码与旧契约体系。v1 中 **`1m` 数据仅作为归档与重采样源**，不用于盘中撮合或 SL/TP 优先级判定。

4. **配置、凭据收口、时区锁定与日志脱敏**

   OCI PAR URL 及仓库外路径配置**一律从仓库外 `config.yml` 读取**（拒绝未知键，解析报错必须 `from None`），程序统一通过环境变量 **`QUANT_CONFIG`** 定位该文件绝对路径；**`config.yml` 不进入 Git**。仓库内 AI 工作区目录统一为基于 `__file__`/仓库根的固定相对路径（禁依赖 CWD，不放入 `config.yml`）。**全仓所有 DuckDB 连接强制 `SET TimeZone = 'UTC'`**。所有异常堆栈、日志与报告输出必须经纯函数 `redact()` 对 PAR URL 自动脱敏（统一替换为 `<REDACTED_PAR_URL>`，正则排除引号与括号避免损坏 JSON）。

5. **样本时间隔离（底层连续预热 + 4.5 年训练视图 + 终极盲测视图）**

   * **底层连续存储（`2020-01-01` 起）**：底层宽表 Parquet 从 `2020-01-01` 起连续计算落盘，其中 **2020 上半年（H1 2020）** 用于 `EMA_240`、`ADX_120` 等长窗口递归指标充分收敛预热，确保 2025 年初指标亦无缝衔接。

   * **训练/搜索集（`2020-07-01` 至 `2024-12-31`，4.5 年）**：由 `train.duckdb` 主视图硬编码 `WHERE ts >= '2020-07-01' AND ts < '2025-01-01'` 暴露（丢弃 2020 上半年，`by_year["2020"]` 仅含下半年）。

   * **终极盲测集（`2025-01-01` 起）**：由 `blind.duckdb` 主视图硬编码 `WHERE ts >= '2025-01-01'` 暴露；定位为「策略足够好之后、人工拿去 test account 部署前的最终检验」。**不设盲测次数硬上限 `K`，也不在 `config.yml` 中硬设 `blind_end`**——从 `2025-01-01` 起有多少完整数据就跑到最后一根完整 bar 尾盘强平（在 `report.yaml` 记录 `actual_start_ts` / `actual_end_ts`），由人工把控不反喂 AI 的纪律。**结果只给人看，只作二元判断（1. 真实有效 / 2. 过拟合）**。

6. **核心资产全量走 OCI，一切生成数据既不进 Git 也不进 OCI 备份**

   **全部核心逻辑/研究资产（`strategy_search/` 下的 `_drafts/`、`custom_features/`、`strategies/`、`reports/`、`trials.jsonl`、`notes.jsonl`、`catalog.yaml`，共 7 项）全部 `.gitignore` 严禁进 Git，全部走 `scripts/oci_backup.py` 备份至 OCI**（消费 `config.yml` 的 `oci.backup_prefix`，三层运行期代码不读该字段；细则见 `INTERFACES.md §七.4`）。**一切本地生成或转换的数据（`raw_parquet/`、`features_5m.parquet`、`features_1h.parquet`、`train.duckdb`、`blind.duckdb`）全部 `.gitignore` 永不入 Git，且严禁进入 `oci_backup.py` 备份范围。** `raw_parquet/` 由 OCI 既有原始 CSV 历史归档源独立重建（步骤记入 `README.md`，与 `oci_backup.py` 解耦）；`config.yml` 不入备份（新机手工引导）；宽表与 `.duckdb` 视图由已封板 `data_layer/` 代码 + 恢复的 `custom_features/` 确定性重算。灾备恢复验收依赖 Git 内 1 条 canary 策略参考结果（`1e-12` 相对容差），若因环境/重构引起 `BUILD_ID` 变更则历史 `trials.jsonl`/`reports/` 原样封存不归一，新搜索另开 `track_id`。Git 仓库仅存放代码、脚本、测试与双契约文档。

7. **无策略缓存原则与 21 品种逐标的处理**

   **一个 YAML = 一个策略，回测一次性执行，测过即结束**。系统目标覆盖 **21 个品种**（评估策略好坏的重要一环是多标的适用性），在 64GB RAM / 500GB 数据盘 / 128GB 系统盘主机上继续通过「`build` 逐标的流式写入 + 回测单连接逐标的查询释放」控制峰值内存，不设繁琐的人工磁盘容量估算门禁，不引入复杂分布式或分片框架。

## 二、第一层：基于 DuckDB 的数据基座（`data_layer/`）

**职责**：收口所有数值计算、时间对齐与隔离访问，对外通过公开 DuckDB SQL 视图与只读 `catalog.yaml` 提供干净、无未来函数的特征数据。

### 1. 原始数据校验、`1m` 聚合、成交量诊断与防未来对齐

* **入库强校验（Fail-Fast，逐文件全量检查）**：原始 `1m` 行情入库前必须**逐文件**校验 schema（严禁只嗅探首个文件）并全部通过——

  * **时间规范**：若为 `tz-aware UTC` 则剥离为 `tz-naive UTC datetime64[us]`；非 UTC 时区或非时间戳类型直接中断；

  * **每个 `symbol` 内 `ts` 严格递增**、**`(symbol, ts)` 全局唯一**、`symbol` 满足字符白名单 `re.fullmatch`；

  * **反写反质检 SQL 约定**：质检一律写为 `NOT (valid_expr)` 并显式写出 `IS NOT NULL AND isfinite(...)`；`bid_*`、`ask_*`、**`mid_*`** 全部正数且有限、仅校验开/收盘两对价差 `ask_open >= bid_open` 与 `ask_close >= bid_close`（不做 `bid_high`/`ask_low` 跨侧比较）、三侧各自满足同侧 OHLC `high >= max(open, close)` 且 `low <= min(open, close)`；

  * **`volume` 允许为 `NULL/NaN`，但所有非空值必须满足 `>= 0` 且有限（`float64`）**。

* **`volume` 异常诊断检查（非阻断，人工排查）**：`build` 期间统计各标的 `1m` 中 `volume IS NULL` 或 **`volume == 0` 且价格发生变动**的行数，若 `> 0` 则写入 `build` stdout JSON 的 `warnings` 字段（不含价格与时间戳，不阻断 `build`），由人工判断处置。

* **`1m` → `5m` / `1h` 聚合规范（逐标的执行，禁 `ARRAY_AGG`）**：

  * 按 UTC floor 分桶，`ts` 为桶起点（bar 开盘时间），`bar_close_time = ts + 周期`（仅用于 JOIN 表达式）。

  * 桶内有 $\ge 1$ 根 `1m` 即成 bar（允许周末/圣诞/节假日自然稀疏，**禁止**补齐空日历 bar，不设 `n_bars` 门禁）；`bid_*`、`ask_*`、**原始 `mid_*`** 全部直接用 **`FIRST`/`LAST`（或 `ARG_MIN`/`ARG_MAX`）/`MAX`/`MIN`** 聚合（**严禁 `ARRAY_AGG`**，严禁重算 `mid`）。

  * **末尾未满桶裁剪（按 `symbol` 独立计算）**：每个 `symbol` 各自保留 `ts + 周期 <= max_symbol(1m_ts) + 1min` 的 bar，确保每个标的最后一行均为完整 bar。

* **成交量（Tick Volume）口径**：成交量使用原始 tick volume 并映射为 `float64` 列 `volume`；聚合 SQL 强制 **`COALESCE(SUM(volume), 0.0)`**。

* **跨周期物化对齐（全程逐标的内存处理，不落盘 `wide_5m.parquet` / `wide_1h.parquet`，不设 staleness 上限）**：逐标的在内存中生成 `5m` 基础+特征帧与 `1h` 基础+特征帧（`1h` 帧直接流式写入 **`features_1h.parquet`**），再在内存中使用 DuckDB SQL 对该标的 `5m` 帧与 `1h` 特征列（**排除 `features_1h` 的 13 个基础列**，显式重命名加 `_1h` 后缀）执行 **`ASOF LEFT JOIN`**（同 `symbol` 下按 **`(m.ts + INTERVAL '5 minutes') >= (h.ts + INTERVAL '1 hour')`**，即 `1h` 指标在其收盘时刻可见：`00:50` 看 `23:00`、`00:55` 与 `01:00` 同看 `00:00`；未命中 `NULL` 等同 `NaN` 判 `False`；SQL 末尾强制 **`ORDER BY m.ts`**，防 DuckDB 2.0.1 打乱左表行序），直接流式写入 **`features_5m.parquet`**。**严禁读取尚未 `close` 的 `features_1h.parquet` 做 JOIN，不产生中间宽表文件。** 周末/圣诞长缺口导致陈旧 `1h` 延续属于已确认接受的物理现象，不做 staleness 截断。

### 2. 存储连续 + VIEW 隔离 + `open_duckdb` 约束

* **底层 Parquet 连续存储**：行情与特征 Parquet 保持 `2020-01-01`–最新完整数据连续一整份落盘（所有 `np.isnan` 落盘前**必须逐列 `pa.array(arr, type=pa.float64(), mask=np.isnan(arr))`** 掩码为 **SQL `NULL`**，禁把 `inf` 一并掩码，防 DuckDB `NaN IS NULL = FALSE` / `NaN > 70 = TRUE`；时间列统一 `TIMESTAMP[us]`，空表与非空表 schema 严格一致）。

* **双独立 DuckDB 入口文件（只存 VIEW，近零体积）**：各暴露 `features_5m`、`features_1h`、`build_meta`（动态读取 `BUILD_ID`：DuckDB 2.0.1 用 `AS t` + `glob()` + `AND trim(t.content) <> ''`，防 `trim()` 不剥控制字符与空文件返 `''`；详见 `INTERFACES.md §二.1`）：
  * **`train.duckdb`**：主视图硬编码 `WHERE ts >= '2020-07-01' AND ts < '2025-01-01'`。
  * **`blind.duckdb`**：主视图硬编码 `WHERE ts >= '2025-01-01'`（按 DuckDB 分支 A 设计：首次冷启动不存在时由 `build` 创建；常规 `build` **不删除且不写打开**已存在的 `blind.duckdb`；`SELECT * FROM read_parquet(...)` 重开即自动见新列，`read_text()` 惰性绑定。**唯一允许删除的逃生口**：DuckDB 跨主版本存储格式不兼容导致旧 `blind.duckdb` 无法打开时，由人工显式删除 `train.duckdb` + `blind.duckdb` 并重跑 `build` 冷启动重建）。
  * **并发互斥**：因 `build` 会原地覆盖 `features_5m.parquet` 并删除重建 `train.duckdb`，**`build` 严禁与 `run-train` 或 `run-blind` 并行**（防旧 inode 静默错配，与内存容量无关）。

* **DuckDB 连接纪律**：统一通过模块内极简 `open_duckdb()` helper（强制 `SET TimeZone = 'UTC'`、`memory_limit`、`threads`、`temp_directory`）配合 `with` 关闭连接；所有 SQL 标识与路径统一用 `_quote_ident` / `_quote_literal` 转义。

### 3. 全量 TA-Lib 特征计算与固定参数白名单

* **全量开放与维持原厂口径**：基于原始 `mid_*` 与 `volume` 计算 TA-Lib 指标（`1h` 镜像同集）。**显式排除名单以 `INTERFACES.md §二.3` 为唯一事实源**（已签字冻结 33 项：基线 5 项 + 探针追加 28 项，含 v2.5.3 新增 `COSH`/`EXP`/`SINH`；不做 `inf -> NaN` 静默掩码）。**不做 `STOCH` 平坦窗口源头掩码、不做 `MFI` 零量掩码**，保留原厂输出尺度与预热 `NaN`（已知特性写入 `catalog.yaml` 的纯信息性 `hint` 提示 AI，含 `SAREXT` 负号、`ACOS`/`ASIN` 定义域与 `FRACTAL` `[0.0, 100.0]` 值域提示）；全部数值列统一 **`float64`**（含 `CDL*`、`SUPERTREND` direction、`FRACTAL` 等全部非 `float64` 输出均强转；TA-Lib 输入须为连续 `np.float64`）。内置 `CDL*` 离散列 `{-100, 0, 100}` 不受自定义特征 `nunique > 8` 约束。

* **固定离散参数白名单**：周期统一严格锁定 **`[6, 12, 24, 48, 60, 120, 240]`**；非周期参数保持原厂默认并固定；多周期函数精选组合以 `data_layer/talib_registry.py`（模块级静态常量字典）为唯一机读来源（精选原则见 `INTERFACES.md §二.3`），多输出指标按精确输出名/索引分派（禁静默回退第 0 列）。

### 4. 自定义与临时特征接口（`md to py`，走 OCI）

* **草稿区防死锁流程与撤回逃生通道**：AI 只能写入 `strategy_search/_drafts/`；`check-feature` 校验通过全部 4 道门禁后自动移入不可变的 `strategy_search/custom_features/`（同名拒绝，symlink 拒绝）。**唯一撤回通道**：若某已入库特征在全量 `build` 时于未抽样标的上触发 `0 inf` 失败、运行时异常、或全量产物全 `NULL`/退化，须**人工显式签字**后删除该问题 `.md/.py`、重跑 `build` 更新 `catalog.yaml`，并记入 Git tag message。

* **`META` + 纯向量化单函数契约**：`.py` 只暴露 `META`（6 键：`name`/`timeframe`/`periods`/`depends_on`/`outputs`/`warmup_bars`）与纯函数 `compute(df)`；`.md` 头部 \`\`\`yaml 围栏块（6 键 + `degenerate_fill` 含非空 `note`）同名 6 键与 `META` 严格相等。

* **`compute(df)` 硬契约**：输入仅 `depends_on` 列（单标的 `ts` 升序 `float64`）；禁 `ffill`/`bfill`/负偏移/前视/外部状态/非确定性调用；数组初始化禁 `np.empty`；多输出衍生列必须以主线有限性协同掩码（防预热期假 `0`/`1`/`-1`）；输出索引对齐、全 `float64`、禁 `bool`；严禁套娃依赖自定义特征；跨周期对齐仅在 DuckDB 完成（`1h` 自定义特征在 `features_5m` 自动加 `_1h` 后缀）。

### 5. 全量构建、并发锁、`build_id` 与预合并校验

* **`build` 全程加内核级 `fcntl.flock` 非阻塞排他锁（`LOCK_EX | LOCK_NB`）**（禁 PID 文件锁；持锁期间禁 `fork`）。**重建完成并校验通过前不删除历史产物**：预检及构写 `.tmp` 阶段（lock/git/config/symlink/raw_validate/非空校验/Gate 1-2/写 `.tmp`/跨层标的一致性/计算 `build_id`）失败时，删除 `.tmp` 并保留原有一致的宽表、`train.duckdb`、`catalog.yaml` 与 `BUILD_ID`；校验通过进入提交阶段后，先删 `BUILD_ID`，再 `os.replace` 替换两个 Parquet、重建 `train.duckdb`、写 `catalog.yaml`，最后写新 `BUILD_ID`（此阶段失败确保 `BUILD_ID` 不存在）；`blind.duckdb` 仍遵循分支 A（仅首次不存在时创建，常规 `build` 不删除且不写打开）。报错直接中断，修好后重新全量运行。

* **`build_id` 自动哈希（5 要素）**：`SHA-256(raw 逻辑指纹[按 symbol 排序的 (symbol, rows, min_ts, max_ts)] ‖ git rev-parse HEAD:data_layer（显式 cwd=repo_root）‖ TA-Lib Python 与防御式 C 库版本 ‖ requirements.lock sha256 ‖ 自定义 .md/.py 文件流式哈希)` 取十六进制前 12 位。*(注：逻辑指纹与 Parquet 压缩/切分无关，代价值不检出“同行数同范围的价格微调”，依托不可变 raw 归档保障。)* 计算前执行 `git status --porcelain data_layer`（`cwd=repo_root`），有未提交改动或无提交立即报错（**免重审白名单只免审计、不免重建**：`data_layer/` 任何字节变动均会改变 `BUILD_ID`）。

* **全阶段强校验与零泄漏报错**：断言跨层标的集合完全一致（`symbols(raw_1m) == symbols(features_5m) == symbols(features_1h)`）、全数值列 **`0 inf`**（`float64`；对 `custom_features/` 新列额外定位报错 **`feature_name + symbol`**）、列名满足 `[a-z][a-z0-9_]{0,63}`（严禁含小数点 `.`，不含 PyYAML 保留词）、时间列 `datetime64[us]`。**所有阶段报错均严禁回显真实 2025+ 行情数值或时间戳**。

* **紧凑只读 `catalog.yaml`（列只增不改）**：列出 13 个数值基础列、TA-Lib 基名映射（含 `tf: "5m|1h"` 与纯信息性 `hint`，提示 `roc` `pct x100`、`willr` `[-100,0]`、`max`/`min` 含当前 bar、`mom`/`trange`/`atr` 原始价差、`mfi` 零量得 `0`、`stoch` 平坦窗原厂行为、`ema_240`/`adx_120` 预热等）及自定义列。

### 6. 入库前 4 道强制检查门禁

* **职责边界总则**：`warmup_bars` 后 `0 NaN` 仅在 `check-feature` 训练样本（Gate 3）中校验；`build` 对全时间段宽表仅断言 `0 inf`。`build` 对已不可变的 `custom_features/` 仅重跑 Gate 1/2。

  1. **静态 AST 安检（`≤ 120 行` 单一 `ast.NodeVisitor` + 并列 `≤ 10 行` 源码/注释文本预扫描，节点 ≤ 300）**：文本预扫描拦截源码及注释中 `blind` / `--dump-trades` 子串（同归 `failed_gate: "gate_1"`）。AST 仅允许导入 `numpy`、`pandas`、`talib`、`math`（无 `scipy.signal`，禁 `from ... import *`）；`visit_ImportFrom` 同步查符号名；封禁 `INTERFACES.md §二.3` 全部排除的 TA-Lib 函数、`getattr`/`setattr`/`delattr`/`eval`/`exec`/`compile`/`__import__`/`open`/`globals`/`locals`/`vars`/`dir`/`breakpoint`/`input`/`type`/`object`/`slice`、全部 `attr.startswith("_")`、`talib.abstract`/`talib.set_*`、`empty`/`empty_like`/`bfill`/`ffill`/`interpolate`/`roll`/`eval`/`query`/`rank`/`sort_index`/`sort_values`/`flip`/`flipud`/`gradient`/`convolve`/`cumsum`/`cumprod`/`cummax`/`cummin`/`expanding`/`resample`/`groupby`/`asfreq`/`aggregate`/`random`/`default_rng`/`RandomState`/`seed`/`time`/`now`/`today`/`uuid`/`fromfile`/`io`/`tofile`、`read_*`/`to_*`（豁免 `.to_numpy`/`.to_frame`/`.to_dict`/`.to_list`）、无前缀 NumPy I/O、`fillna(method=...)`、`rolling(center=True)`、`[::-1]`、负数或变量参数 `shift`/`diff`/`pct_change`（**须同时检查位置参数与关键字参数**）。

  2. **契约、依赖、命名与参数白名单检查**：`.md` 头部 YAML 同用拒重复键/alias/merge `SafeLoader`，与 `META` 6 键严格相等 + `degenerate_fill.note` 非空；`name`/`outputs` 满足 `[a-z][a-z0-9_]{0,63}` 且禁 PyYAML 保留词 `{on,off,yes,no,true,false,null}`；`depends_on` 禁套娃且禁含 `ts`；`outputs` 禁 `_1h` 结尾与撞名；仅已知周期参数位校验 `PERIODS` 整数字面量（`talib.*` 禁传入非周期 kwargs）；`ewm(...)` 仅允许 `span=<PERIODS整数字面量>` 且必传 `adjust=False`（禁 `alpha`/`com`/`halflife`，允 `min_periods`/`ignore_na`）；`shift(k)` 正整数且 `k <= warmup_bars <= 720`。

  3. **沙箱数值健壮性检查**：标准库 `subprocess.run(timeout=...)` + 单线程 BLAS 环境变量 + `MALLOC_ARENA_MAX=2` + 有效 `RLIMIT_AS = min(target, hard_limit)`（默认目标 `>= 1024MB`，不开 `-W error`），`numpy.load(..., allow_pickle=False)` 只读传数；**双标的采样**：在 `train` 视图（`>= '2020-07-01'` 且 `< '2025-01-01'`）内取「字母序首标的 + 有效 train bar 最多的标的」（去重；仅单标的夹具时退化为 1 个），自各自 `depends_on` **首次全部非 `NULL` 行**起取至多 `5000` 根有效 bar（不足取全部；若 **`int(n * 0.3) <= warmup_bars`** 则报 `failed_gate: "insufficient_sample"` 拒跑）；检索引对齐、全 `float64`（禁 `bool`）、`0 inf`、`warmup_bars` 后 `0 NaN`、每列 `nunique > 8`（同时验证预热期 `NaN` 满足 SQL `NULL` 掩码约定）。

  4. **确定性因果性自检**：同一受限子进程内固定切点 `[max(1, warmup_bars // 2), int(n*0.3), int(n*0.6), int(n*0.9)]` 去重，执行 `default_rng(20250101)` 小扰动、`× 10.0` 大扰动、`cut > warmup_bars` 截断对比；所有切点均须断言 `NaN` 掩码完全一致且重叠有限行 `max|Δ| == 0`，仅 **`cut > warmup_bars` 的切点（含截断测试）**强制断言有限重叠行数 `> 0`（严禁空集默认 `0` 误过）。

### 7. 特征库清理（v1 关闭）
* v1 整体关闭特征自动清理，保证历史策略 100% 可复现；未来若启用，仅从 VIEW 与宽表排除，`.py` 源文件永不删除。

## 三、第二层：基于 YAML 的回测引擎（`backtest_engine/`）

**职责**：每轮仅开 **1 次**只读 DuckDB 连接（强制 `SET TimeZone = 'UTC'`、`with` 关闭），按 `symbol` 逐个投影查询引用列（**禁 `SELECT *`**、`WHERE symbol = ? ORDER BY ts`），执行纯逻辑规则解析、零未来函数撮合与交易统计。

### 1. 完备且极简的紧凑 YAML 规则树
* 可选 `timeframe: "5m" | "1h"`（默认 `"5m"`），`long:` / `short:` 至少启用其一，启用方向 `entry` 与 `exit` 均必填；`symbols` 非空且元素唯一。
* 逻辑仅 `and`/`or`（至少 2 子节点，无 `not`）；比较仅 `equal`/`greater`/`greater_equal`/`less`/`less_equal`/`cross_above`/`cross_below`；第一操作数必为列，第二操作数可为列或 `int`/`float` 常量（转 `float64`，禁 `bool`/`str`/`None`/`NaN`/`inf`）。
* `cross_above(A, B)`：`A[t-1] <= B[t-1]` 且 `A[t] > B[t]`（`t=0` 或任一含 `NaN` 判 `False`）；`cross_below` 对称。
* 极简二值布尔语义（无 Kleene），任何比较遇 `NaN` 判 `False`；拒重复键、YAML 别名、未知字段、历史字段别名及未注册特征名（以视图实际列名为准，报错附 `did-you-mean` 相近 3 列）。
* 选填离散风控白名单：`stop_loss_pct ∈ [0.002, 0.005, 0.01, 0.015, 0.02]`（省略=`0.02` 记 `system_stop`）；`take_profit_pct ∈ [0.002, 0.005, 0.01, 0.015, 0.02, 0.03, 0.05]`；`max_hold_bars ∈ [6, 12, 24, 48, 60, 120, 240]`。
* 复杂度上限：单方向 `entry + exit` 节点 $\le 8$，嵌套深度 $\le 3$，单文件 $\le 16\text{KB}$。

### 2. 信号确认、确定性撮合公式与前置断言
* **向量化信号 + 单函数整数时钟游标**：主循环使用 `pd.DatetimeIndex(ts).as_unit("us").asi8`（或 tz-naive `ts.to_numpy(dtype="datetime64[us]").view("int64")`；禁止对 `pandas.Series` 直接调 `.as_unit`）`int64` 数组去装箱，仅平仓记账时重建时间戳（禁建 `Order`/`Position`/`Account` 类、禁 Numba/Cython）。
* **入口轻量断言**：单标的 `symbol` 非 `None`、`ts` 严格递增且唯一、8 个报价列正数有限且 `ask_open >= bid_open`、`ask_close >= bid_close` 及同侧 OHLC 合法、`entry_sig`/`exit_sig` 严格 `ndim == 1` 且 `dtype == bool`。
* **多标的 × 多空独立两态机**：无账户、无资金/仓位/杠杆/保证金约束，成本锁定 **`spread_only`**。
* **进场与报价**：当根 close 确认 `entry_sig` → 下一根开盘成交，`hold_bars = 1` 并立即参与 SL/TP 判定；多头 $P_{\text{entry}} = \text{ask\_open}$，空头 $P_{\text{entry}} = \text{bid\_open}$。
* **SL/TP 公式**（省略止损时 $L=0.02$ 记 `system_stop`，显式指定记 `stop_loss`）：
  * 多头：$P_{\text{sl}} = P_{\text{entry}}(1-L)$，`bid_low <= P_sl` 时成交价 `min(bid_open, P_sl)`；$P_{\text{tp}} = P_{\text{entry}}(1+G)$，`bid_high >= P_tp` 时成交价固定 $P_{\text{tp}}$。
  * 空头：$P_{\text{sl}} = P_{\text{entry}}(1+L)$，`ask_high >= P_sl` 时成交价 `max(ask_open, P_sl)`；$P_{\text{tp}} = P_{\text{entry}}(1-G)$，`ask_low <= P_tp` 时成交价固定 $P_{\text{tp}}$。
* **bar 游标顺序**：1. 执行挂起 `exit_sig` 开盘平仓（`assert not (exited and pending_entry)`）；2. 空仓挂起开仓（`hold_bars=1`）或持仓 `hold_bars+=1`；3. 查 SL（最坏优先）；4. 查 TP；5. 查 `max_hold_bars` 收盘平仓；6. 收盘评估（末根持仓 `eod_close` 且不计 `reentry_signal_count`；非末根刚平仓抑制 `entry_sig` 并计 `reentry_signal_count += 1`）。
* **`--dump-trades` 中 `exit_ts` 语义**：开盘平仓（`exit_sig`）与盘中触发（SL/TP）记触发 bar **开盘 `ts`**；收盘平仓（`max_hold_bars`/`eod_close`）记 **`ts + timeframe`**。

### 3. 纯净评估输出、精确公式与异常/退出码纪律
* 单笔收益率：多头 `(P_exit - P_entry) / P_entry`，空头 `(P_entry - P_exit) / P_entry`。统计入口强制 **`np.all(np.isfinite(r))`**，`-0.0` 归为 `0.0`，一切比较判定基于**未舍入 `float64`**。
* 公式：`total_return_sum = Σ r_i`；`total_return_compound = expm1(Σ log1p(r_i))`（任一 `1+r_i <= 0` 钳位 `-1.0`，`Σlog1p > 709` 记 `null`）；`geo_mean_return = expm1(mean(log1p(r_i)))`（任一 `1+r_i <= 0` 钳位 `-1.0`）；`win_rate = count(r_i > 0)/N`；`profit_factor`（0笔/全平盘→`null`，有盈无亏→`999.0`，无盈有亏→`0.0`）；`sharpe = mean(r)/std(r, ddof=1)`（逐笔不年化，`n<2` 或全等或 `std==0`→`null`）；`max_drawdown_ledger`（各 `(symbol, direction)` 独立账本累计和回撤最大值）；`max_drawdown_combined`（无资金权重合并参考值）。
* `overall` 与 `by_direction` 输出完整指标（含断言 `sum(exit_reasons) == trade_count`）；`by_year`（入场 bar UTC 年份重置 `C_0=0`，`"2020"` 仅下半年，省略 0 笔年份）输出 6 项核心字段；`by_symbol` 输出 6 项核心字段 + **`stop_hit_rate`**；根节点附纯事实非阻断 `signal_warnings: []`（提示全窗 `n_valid == 0`、`never_fired`、`always_true`）。
* Runner 防护：`track_id` 用 `re.fullmatch(r"[a-z][a-z0-9_]{0,63}", track_id)`，`iter` 为非负整数拒 `bool`，校验父目录及文件均非 symlink 且 `resolve().is_relative_to(...)`，`open(..., "x")` 原子写 `report.yaml` 后再用 `fcntl.flock` 追加 `trials.jsonl`（真实 UTC `ts`，`json.dumps(..., allow_nan=False)`）；`run-train` 仅输出 `<1KB` 紧凑 stdout JSON，硬拒 `--dump-trades`；`run-blind` 禁写 `trials.jsonl`。
* **不吞异常**：仅捕获预期业务/数据错误，禁宽泛 `except Exception` 伪装 `0` 交易；策略中任一 `symbol` 0 行或全标的失败必须返回非零退出码 `1`。

## 四、第三层：基于 AI 的迭代策略搜索引擎（`strategy_search/`）

**职责**：在防过拟合约束下完成「提出假设 → 补全特征（必要时写 `_drafts/` 走 `check-feature`）→ 生成 YAML 策略 → Runner `run-train` 回测 → 事后归因写 `notes.jsonl` → 迭代」的搜索闭环。

1. **三种极简接入方式（零抽象层、零适配器，平铺脚本）**：Web AI 打包/拆分脚本、CLI 工具（OpenCode / AGY / Codex CLI）、Gemini API 脚本。
2. **数据阅读与评估纪律**：必须直接读取结构化 `report.yaml` / `trials.jsonl` / `catalog.yaml`（禁止 AI 靠阅读自由文本总结猜数字）；多标的适用性以 `by_symbol` 覆盖率、`trade_count`、`stop_hit_rate` 综合研判，严禁只按单标的最大值或零交易补 0 等权平均挑选策略。
3. **追踪机制**：`directions` + `track_id` + `iter`；事前假设由 Runner 写入 `trials.jsonl`，事后正/负归因由 AI 写入 `notes.jsonl`。
4. **严格边界**：核心资产全部 `.gitignore` 走 OCI；严禁直连数据库、读取 `config.yml`/Parquet/逐笔明细；`.py` 源码及注释严禁包含 `blind` 或 `--dump-trades` 子串。

## 五、Negative List（明确禁止与否决事项清单，共 35 条）

> **铁律**：以下内容已在决策与三仓复盘中明确否决或禁止。**任何 AI 在编码、重构或迭代过程中，均严禁擅自恢复或触犯以下任何一项**；确需修订必须先人工修改本文件。

 1. **禁止跨层读取 Parquet**：回测层与搜索层代码内禁止出现读取 `.parquet` 的路径、目录扫描或调用 `pyarrow`/`read_parquet`（仅 `run-blind --dump-trades` 人工导出单次明细）。
 2. **禁止 AI 直连数据库、接触回测执行与盲测**：禁止 AI 直连 `train.duckdb`/`blind.duckdb`、禁止执行回测逻辑、禁止把盲测结果喂回 AI Prompt、禁止 AI 读 `config.yml` 或原始 Parquet 目录、禁止 `run-blind` 写 `trials.jsonl`、禁止启用 OS 双账号隔离。
 3. **禁止默认落盘与搜索层读取逐笔明细**：默认不生成 `trades.parquet`，`run-train` 严禁接受 `--dump-trades`，禁止 AI 读取任何逐笔明细。
 4. **禁止策略缓存**：禁止建立策略编译缓存、回测结果缓存、LRU 内存缓存或中间产物复用。
 5. **禁止原子目录替换与增量局部构建**：禁止 `build_<id>/` 双版本目录切换；禁止按指标局部增量覆盖调度；禁止多表动态 `LEFT JOIN` VIEW 自动扩列。仅允许 `features_5m.parquet` / `features_1h.parquet` 先写同目录 `.tmp` 文件，在全部校验通过后再通过 `os.replace` 覆盖目标文件（失败则删除 `.tmp`）。
 6. **禁止手写 `meta`、软删除与删 `.py`**：禁止手写特征 `meta` 文件驱动拼表；禁止 `META` 混入 `direction`；禁止清理特征时删除 `.py` 源文件或做软删除过渡期。
 7. **禁止独立密钥系统与代码硬编码密钥**：禁止 Vault/密钥轮换服务；禁止在代码、日志、异常或测试里硬编码或明文打印 OCI PAR URL（必须经 `redact()` 脱敏为 `<REDACTED_PAR_URL>`）。
 8. **禁止投机性抽象层**：搜索引擎禁止 `LLMProvider`/Agent Adapter 等多模型抽象层，三层内部禁止为了扩展性引入抽象基类/工厂接口。
 9. **禁止未来价格宽表**：禁止在特征宽表每行预存未来 N 根 bar 的价格变化 Array。
10. **禁止使用低精度 `float32`**：全库报价与特征列统一 **`float64`**。
11. **禁止参数微调与魔法周期**：常规 TA-Lib 与自定义特征周期参数锁死 `[6, 12, 24, 48, 60, 120, 240]`，搜索期禁微调。
12. **禁止魔改 TA-Lib 默认输出尺度**：禁止单位家族强隔离校验、禁止自动填魔法哨兵值（如 `0.5`）、禁止修改 TA-Lib 原厂输出（含不做 `STOCH`/`MFI` 源头掩码）；排除名单唯一见 `INTERFACES.md §二.3`（基线含 `MAXINDEX`/`MININDEX`/`MINMAXINDEX`/`MAVP`/`ZIGZAG`）。
13. **禁止自定义特征套娃**：禁止自定义特征 `.py` 依赖其他自定义特征列。
14. **禁止未经声明的 NaN 填充与不完整 bar 状态机**：禁止未在 `.md` 声明时私自填 `0`/`ffill`/`bfill`；禁止 `n_bars` 门禁或 ASOF staleness 上限；禁止用 `(bid+ask)/2` 重算替代原始 `mid_*`。
15. **禁止任何账户、资金与仓位模型**：禁止引入账户余额、本金、保证金、杠杆、仓位分配、资金加权组合回撤、绝对金额盈亏以及单仓互斥开关。
16. **禁止 `not`、Kleene 与通道专用配置**：YAML 禁 `not` 原语、禁 Kleene 三值逻辑、禁通道指标专用配置块。
17. **禁止隐式额外止损与引擎内置裁决**：禁止注入除系统级 `2%` 强平外的任何隐式止损；禁止引擎内置业务晋级阈值或门禁裁决。
18. **禁止额外交易成本与 `1m` 盘中撮合**：锁定 `spread_only`，禁注入佣金/过夜利息/滑点，禁用 `1m` 判定盘中 SL/TP 顺序。
19. **禁止自然日历补齐、非 `shift` 未来函数、起点依赖累加与 `scipy.signal`**：禁 `reindex`/前向填充造休市空 bar；禁 `scipy.signal`、`rolling(center=True)`、`interpolate`、`[::-1]`、`np.roll`、`cumsum`/`cumprod`/`cummax`/`cummin`/`expanding`、`resample`/`groupby`/`asfreq`/`aggregate`、`random`/`default_rng`/`time`/`uuid`、`talib.set_*`、`talib.<EXCLUDED>`、`eval`/`exec`/`getattr`/`__import__`、`open`、I/O 调用（豁免 `.to_numpy`/`.to_frame`/`.to_dict`/`.to_list`）；禁 pandas 3.x CoW 链式赋值。
20. **禁止自定义特征输出布尔/低基数信号与原地修改已入库 `.py`**：禁输出 `bool` 或 `nunique <= 8` 信号；已移入 `custom_features/` 的 `.py` 不可变（唯一例外：全量 `build` 触发 `0 inf` 失败、运行时异常、或全量产物全 `NULL`/退化时经人工显式签字撤回并记入 tag message）。
21. **禁止省略 `exit`、空逻辑列表、重复 `symbols` 与未授权风控标量**：启用方向必填 `exit`；`and`/`or` $\ge 2$ 子节点；`symbols` 唯一；风控标量禁超离散白名单。
22. **禁止原地修改已入库特征列口径**：`catalog.yaml` 与宽表列名只增不改。
23. **禁止回测引擎 `SELECT *` 与 `run-train` 接受 `--out-report`/`--attribution`**：引擎按引用列投影查询；事后归因一律写入 `notes.jsonl`。
24. **禁止 PID 文件锁或 `O_CREAT|O_EXCL` `.reserved` 残留锁文件**：并发互斥（`build` 与 `trials.jsonl`）只允许内核级 `fcntl.flock`。
25. **禁止运行期 `inspect.getsource` 拼签名，禁止全局可变回调注入（如 `set_*_provider`）**：指纹只用静态 Git hash + 文件字节流式哈希 + 版本号，参数一律显式传入。
26. **禁止一次性代码生成器家族（`_gen_batch*.py` 等）与「一策略一 `.py` 包装脚本」**：策略只允许是声明式 YAML 文件。
27. **禁止用 Markdown 充当数据库、脚本按列号正则改写 Markdown 表格、或手搓 `_mini_yaml` 解析器**：台账只写 JSONL/YAML，解析只用 PyYAML 严格构造器。
28. **禁止设计 OOS 令牌 / void 状态机 / 多级审批流水线（如 `oos_token`、`L0/L1/L2`、`apply-batch` 复杂路由）**：靠 VIEW 隔离 + 仓库外目录 + 人工纪律替代复杂状态机。
29. **禁止热路径反复开关 DuckDB 连接、禁止聚合 SQL 使用 `ARRAY_AGG`、禁止一次将 21 品种×全列宽表全加载进内存**。
30. **禁止用 `np.empty` 初始化任何时序/标志数组，禁止对过零指标用相对误差做断言，禁止先 `round()` 再比较大小或判正负**。
31. **禁止策略 YAML 保留历史别名（一概念一键名）、禁止另起第二套盈亏/统计口径、禁止堆积多份重叠 review/plan 散文或双语镜像文档**。
32. **禁止凭文件字节 `size` 跳过远端 OCI 同步校验、禁止解压前删旧目录（必须先 `testzip()`）、禁止多套不兼容的 OCI run 目录布局或一堆同步子命令**。
33. **禁止将可选对照库（`tulipy`、`pandas-ta-classic`、`truststore` 等）混入主运行时依赖锁文件，禁止预埋未实现功能的占位参数/半成品脚手架（如 CLI `--par-url`/`--token`）**。
34. **禁止写针对永不失败空表的扫描器、禁止宽泛 `except Exception`/`except SystemExit` 吞错、禁止未脱敏异常堆栈透传（须 `from None` 或 `redact()`）或输出非法 JSON `NaN`/`Infinity`**。
35. **禁止将核心资产（`strategies/`、`custom_features/` 等）提交进 Git 或使用 `!strategies/**` 反包含规则；禁止搜索侧只按「单标的最大值」或「零交易补 0 等权平均」筛选策略，禁止 AI 靠阅读自由文本猜绩效数字**。

## 六、Coding AI 反过度工程硬约束（开工铁律）

1. **沙箱**：仅使用 Python 标准库 `subprocess.run(timeout=...)` 配合 `OPENBLAS_NUM_THREADS=1`/`OMP_NUM_THREADS=1`/`MKL_NUM_THREADS=1` 与 POSIX `resource.setrlimit(RLIMIT_AS)`（默认 `>= 1024MB`）启动一次性独立脚本，禁止 Docker、`RestrictedPython`、`seccomp` 或常驻进程池。
2. **TA-Lib 注册表**：`talib_registry.py` 只允许是一个模块级静态常量字典（函数名 → 固定参数元组列表与精确输出名），禁止元类、装饰器注册器或外部配置文件。
3. **Gate 1**：仅允许一个 `≤ 120 行` 的单一 `ast.NodeVisitor` 黑白名单函数 + 一个并列 `≤ 10 行` 的源码/注释文本预扫描函数（拦截 `blind`/`--dump-trades`），合计预算 `≤ 130 行`，禁止数据流/污点分析、符号执行或第三方 Linter 依赖。
4. **静态边界测试**：仅写在单个 `tests/test_boundaries.py` 中，直接用 `ast`/`re` 扫描各目录 `.py` 文件并 `assert`（含日期字面量 `'2020-07-01'`/`'2025-01-01'` 集中约束与禁用报告字段检查），禁止搭建通用规则引擎。
5. **PAR URL 脱敏与文件哈希**：仅通过纯函数 `redact(text: str, par_url: str) -> str` 在 CLI 与报告落盘出口显式调用（禁改写全局 `logging` 或 `sys.excepthook`）；文件哈希直接用标准库流式 `hashlib.file_digest()`。
6. **git tree hash**：仅通过单行 `subprocess.check_output(["git", "rev-parse", "HEAD:data_layer"], cwd=repo_root)` 获取，禁止引入 `gitpython`。
7. **并发文件锁与 DuckDB helper**：`trials.jsonl` 与 `build` 互斥仅使用标准库 `fcntl.flock`（POSIX）；`data_layer/` 与 `backtest_engine/` 各自内建一个 ~10 行 `open_duckdb()`（设 `SET TimeZone='UTC'` 与资源上限），允许少量重复，禁抽公共包或第三方锁库。
8. **AI 脚本与撮合游标**：三种 AI 接入方式各自独立平铺脚本（允许少量重复，禁抽基类或模板引擎）；撮合游标直接用单个函数遍历 `pd.DatetimeIndex(ts).as_unit("us").asi8` 与报价 NumPy 数组并返回 `dict` 列表，禁止建 `Order`/`Position`/`Account` 类或引入 Numba/Cython。
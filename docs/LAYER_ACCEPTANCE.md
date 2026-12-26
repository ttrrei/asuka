# 三层独立黑盒验收与封板卡（`LAYER_ACCEPTANCE.md`）

> **版本**：v2.5.5（2026-12-23，对齐契约 v2.5.5 与 Stage -1 全量实测收口）
>
> **基准规范**：`docs/DECISIONS.md` (v2.5.5)、`docs/INTERFACES.md` (v2.5.5)（**冻结唯一规范，本卡不改动它们**）。本文档属一次性验收清单，全部封板（`layer3-v1.0`）后归档。
>
> **红线**：不建多仓库、不拆 PyPI 包、不加抽象接口/插件框架、不写治理脚本或状态台账全家桶。冻结证据仅靠 **Git Tag + 现有 `pytest` + 3 行 `git diff`**。

---

## 一、封板模型与防无限修复铁律

### 1. 代码封板 ≠ 数据世代
- **代码封板（`git tag`）**：锁住该层源码、CLI 行为与契约语义；后续层开发默认只读不改。
- **数据世代（外部产物）**：`BUILD_ID`、`features_*.parquet`、`catalog.yaml` 属外部产物。L3 正常新增特征后调用已封板 L1 CLI 生成新 `BUILD_ID` 是**正常使用**，不是破坏 L1。
- **历史产物纪律**：已落盘的 `report.yaml` / `trials.jsonl` 不可变、不重算、不跨 `build_id` 归一化；要横比请开新 `track_id`/`iter`。

### 2. 三条分钟级不变量（合入现有 `pytest`，零新设施）
- **`INV-L1`**（在 `test_data_layer.py`）：新增 1 个 `5m` + 1 个 `1h` 自定义特征重建后，**全部旧列逐列 bit-equal** 且 `BUILD_ID` 必变。
- **`INV-L2`**（在 `test_backtest_engine.py`）：黄金策略 YAML + 固定夹具重复运行，`report.yaml` 除时间戳字段外**逐字段 bit 一致**。
- **`INV-L3`**（在 `test_strategy_search.py`）：`unpack_web.py` 非法输入全拒，合法输入写入幂等且不执行 `.py`。

### 3. 缺陷四级分级与「判据来源」
只有违反 `INTERFACES.md`（`[I]`）或 `DECISIONS.md`（`[D]`）**明写条款**、且附**夹具级最小复现（命令 + 输入 + 期望 vs 实际）+ 条款编号**的问题才能判 `BLOCK`；其余一律不阻塞打 tag：

| 级别 | 定义 | 处置 |
| :--- | :--- | :--- |
| **`BLOCK`** | 错算/未来函数、盲测泄漏、吞错、破坏数据或不可变资产、明确违反 `[I]`/`[D]` | 必须修完复核，不得打 tag |
| **`SPEC-GAP`** | 契约未覆盖/歧义（或仅属 `[P]`/`[A]` 额外检查失败） | **审计员不得改代码**；人工裁决一次（回写契约或记 known-issue），已裁决项不得再提 `BLOCK` |
| **`DATA`** | 数据事实（晚上市、全 NULL 列、`volume==0` 占比高、自然休市缺口） | 记录即可，禁改代码 |
| **`NOTE`** | 命名/风格/可读性/未来性能优化/推测性担忧 | 记 backlog，**永不阻塞封板、永不重开已封层** |

### 4. 审计纪律与熔断器
1. **干净会话 + 只读**：每层开放式审计**只做 1 次**，仅喂该层相关 `INTERFACES`/`DECISIONS`（含 Negative List）+ 本卡对应节 + 源码与测试；**禁喂开发聊天记录或实现 AI 自述**；审计会话**只读不改文件**。
2. **禁碰盲测数据行**：审计 AI **严禁连接 `blind.duckdb` 取数据行/min/max/count**（属 AI 工具授权 + 人工纪律边界，静态扫描无法阻止终端直开外部文件）；涉及盲测视图的判据由人工执行并仅粘贴元数据（视图名、列名、`DESCRIBE` 类型、`build_meta` 单行）。
3. **最多 2 轮 + 最小复现归属**：每轮最多报 10 条；第 2 轮**只核对原 `BLOCK` 与改动回归测试**，禁止全仓重猎。归属按最小复现输入决定：只需 1m+`custom_features/` → L1；只需 `train` 视图 → L2；只需 AI 脚本/YAML → L3；不可分 → `SPEC-GAP` 交人工。
4. **两条硬熔断**：① 同一根因被打回 **≥2 次** → 停手转人工裁决；② **回溯上层累计 ≥2 次** → 停手转人工裁决，禁止 AI 继续自动修复。
5. **重验定义与机械冻结检查**：封板后「重验」= 跑固化测试命令（不开新一轮开放式审计）。后续层每次 commit 前执行：
   ```bash
   git diff --name-only layer1-v1.0..HEAD -- data_layer/ tests/test_data_layer.py
   git diff --name-only layer2-v1.0..HEAD -- backtest_engine/ tests/test_backtest_engine.py
   ```
   正常应为空。改动共享文件（`tests/test_boundaries.py`、`tests/conftest.py`、`pyproject.toml`、`requirements.lock`、`docs/INTERFACES.md`）须单独 commit 并重跑受影响层测试。
6. **Tag 规则**：永不删/改/移旧 tag（只增 `v1.1`、`v1.2`），tag message 写清：契约版本（v2.5.5）、环境版本指纹（Python/DuckDB/TA-Lib/`requirements.lock` sha256）、`build_id`（L1）及 NOTE backlog。免重审白名单（改动只需跑 3 条 `INV`）：`hint` 文本、注释/docstring、日志文案、`README`（**免重审只免审计、不免重建**：任何 `data_layer/` 改动含注释均会改变 `BUILD_ID`）。
7. **L1 回溯级联计价**：L1 改代码默认只允许「不改变列集/数值口径」的 bug 修复；一旦改变 `build_id` 计算口径，必须**人工显式批准**并承认级联（重新评估/重建正式数据并重跑 L2/L3 受影响验收）。

---

## 二、`§L1`：`data_layer/` 验收卡（→ `layer1-v1.0`）

> **喂料**：`INTERFACES.md §一–§四、§六`、`DECISIONS.md §二、§五、§六`、本卡 `§一/§二`、`data_layer/`、`tests/test_data_layer.py`、`tests/test_boundaries.py`。
> **拆分原则**：**L1-a（夹具 + 2 品种 scratch）全过即打 `layer1-v1.0`**；随后在该 tag 上跑 **L1-b（21 品种正式 `build` 基线 `G0`）**，避免数小时重建卡住封板。

### L1-a 封板判据（顺序：只读快检 → 需重建/需视图项）

| # | 来源 | 验收项 | 合格标准 |
| :-: | :--- | :--- | :--- |
| L1-1 | `[I-§一.1]` | 边界合规 | `env -u QUANT_CONFIG pytest tests/test_boundaries.py` 全绿；`tmp_path` 自检能变红 |
| L1-2 | `[I-§二.1]` | 视图与 UTC 隔离 | `TZ=Australia/Sydney` 只读查 `train`（`blind` 由人工提供元数据）：三视图齐；`features_5m` 无 1h 基础列、含 `_1h`；`features_1h` 裸名；`train` 严格 `>=TRAIN_START` 且 `<BLIND_START`；`TIMESTAMP[us]` 无时区；读 `2020-06-30T23:55Z` 不漂移 |
| L1-3 | `[I-§二.2]` | `float64` 与 SQL `NULL` | 数值列全 `DOUBLE`（含 `CDL*`）；全表 `0 inf`；夹具预热行 `IS NULL = TRUE` 且 `>0` 不误命中；`features_5m` 含预热行且 raw 覆盖足的标的 `train` 首根 `ema_240`/`adx_120_1h` 非 NULL |
| L1-4 | `[I-§二.2]` | `ASOF` 无未来函数 | epoch 探针 vs 独立暴力 oracle 100% 满足 `h.ts+1h <= m.ts+5m`（`00:50` 看 `23:00` 或 `NULL`；`00:55`/`01:00`/`01:05` 同看 `00:00`）；首个 1h 收盘前为 `NULL` |
| L1-5 | `[I-§二.2]` | `volume` `NaN` 与原始 `mid_*` | 乱序 1m + `threads>1` 与 oracle bit-equal；`mid_*` 直聚原始列；裁剪末尾未满桶；`volume` `NaN`→`NULL` 且桶得 `0.0` 下游有限，`-1`/`inf` Fail-Fast 且不回显值 |
| L1-6 | `[I-§二.2]` | 物理顺序与禁 `union_by_name` | 第二文件缺列必 fail（不静默补 `NULL`）；文件内倒序与重复 `(symbol, ts)` 必 fail；非零填充文件名按 `min_ts` 排定不误报 |
| L1-7 | `[I-§二.1/§四.3]` | 失败态与 `BUILD_ID` 安全 | **重建完成并校验通过前不删除历史产物**：预检及构写 `.tmp` 阶段（lock/git/config/symlink/raw_validate/非空校验/Gate 1-2/写 `.tmp`/跨层标的一致性/计算 `build_id`）注入失败后删除 `.tmp` 并保留原有一致的宽表、`train.duckdb`、`catalog.yaml` 与 `BUILD_ID`；校验通过进入提交阶段后（先删 `BUILD_ID` → `os.replace` → 重建 `train.duckdb` → 写 `catalog.yaml` → 写新 `BUILD_ID`）注入失败时确保 **`BUILD_ID` 不存在**；`blind.duckdb` 遵循分支 A；2025+ 报错不回显真实行情值/ts；修改指纹 5 要素之一（含 `requirements.lock` sha256）则 `build_id` 必变、未变则幂等；脏/无提交 git 必拦（含非仓库 `cwd` 调用）；`flock(LOCK_EX\|LOCK_NB)` 并发快退；`BUILD_ID` 无尾换行 |
| L1-8 | `[I-§二.1]` | `blind.duckdb` 保留与动态性（分支 A） | Scratch 四目录新增 1 `5m` + 1 `1h` 自定义特征重建：`blind.duckdb` **未被删除且未写打开（`inode` 与 `mtime` 均不变）**；两库元数据列名集合一致；改 `BUILD_ID` 后**不重建视图**即由 `build_meta` 返新值（且 `BUILD_ID` 为 0 字节空文件或带尾 `\n`/`\t`/`\r` 时校验必报 `dataset_unavailable`） |
| L1-9 | `[I-§四]` | `check-feature` 四门禁 | **8 个固定多样正例**全 PASS（含 `zscore_close_24`、`ewm(span=24, adjust=False)`、`talib.RSI(12).shift(1)`、多输出协同掩码、`1h`、`np.full+.to_numpy().copy()`、局部辅助变量、keyword `talib.MACD(12,24,12)`）；前视 z-score / `warmup=720,n=740`（`insufficient_sample`）/ 常数列 / bool / warmup 后 NaN / `np.empty` / `np.memmap` / `talib.MAXINDEX` / `cumsum` / `resample('1h').last()` / `shift(periods=-1)` / `ewm(adjust=True)` / symlink / 坏名（`0x1f`/`on`）/ **源码或注释含 `blind`/`--dump-trades`** 全拒且不移入；双标的采样；PASS 自动移入且同名再跑必拒；stdout 严格 4 键 JSON `allow_nan=False` |
| L1-10 | `[I-§三]` | **`catalog.yaml` schema（I-2）** | `base_columns` 恰 13 列；含 `git_tree`/`talib_version`/`raw_fingerprint_sha256`/`requirements_lock_sha256`；`talib` 键集 == registry 展开名（含 `tf`/`warmup_bars`/必要 `hint`，不含 `INTERFACES §二.3` 排除项且 `warmup_bars >= lookback`、全列名满足 `[a-z][a-z0-9_]{0,63}` 且无小数点 `.`）；`custom` 键集 == `custom_features/`（1h 带 `_1h`）；`build_id` 与文件一致；无资金字段 |
| **L1-11** | `[I-§三]` | **`INV-L1`（只增不改）** | 新增自定义特征重建后，**全部旧列逐列 bit-equal（打印实际对比列数与行数，>0）** 且 `BUILD_ID` 必变 |
| L1-12 | `[I-§四.3]` | `build` 仅重跑 Gate 1/2 | `custom_features/` 放入 Gate 1 违规文件 → `build` 必败；放入仅 Gate 3 违规（常数列）文件 → `build` **不因它失败** |

### L1-b 生产基线运行（打 tag 后执行，非代码封板前置）
- 在 `layer1-v1.0` 上跑 21 品种 `build`：`exit 0`、6 键 JSON、`symbols` 齐 21、无 `wide_5m.parquet`/`wide_1h.parquet` 残留、stderr 仅 symbol/计数、**`warnings` 已人工检查并记录结论（非空本身不阻塞）**；登记本世代 `BUILD_ID` 与耗时/磁盘基线 `G0`。

### 给独立审计 AI 的启动提示词（L1）
```text
你是独立黑盒审计员（未参与编码，只读不改任何文件）。
仅对照 docs/INTERFACES.md (§一–§四、§六)、docs/DECISIONS.md (§二、§五、§六) 与 docs/LAYER_ACCEPTANCE.md (§一、§二)，
审查 data_layer/ 与 tests/test_data_layer.py 并运行 pytest（严禁连接 blind.duckdb 取数据行，仅核对人工提供的元数据）。
硬规则：只有违反 [I]/[D] 明写条款且附条款号 + 最小复现才判 BLOCK；契约未覆盖判 SPEC-GAP，数据事实判 DATA，其余判 NOTE；每轮最多 10 条。
重点核查：未来函数/错算、NaN/inf/UTC/顺序边界、失败态残留旧 BUILD_ID 或泄露 2025+、INV-L1。无 BLOCK 输出 "L1-a PASS"。
```

---

## 三、`§L2`：`backtest_engine/` 验收卡（→ `layer2-v1.0`）

> **喂料**：`INTERFACES.md §一、§二.1、§五、§六`、`DECISIONS.md §三、§五、§六`、本卡 `§一/§三`、`backtest_engine/`、`tests/test_backtest_engine.py`、`tests/test_boundaries.py`。
> **测试解耦**：L2 夹具禁止 `import data_layer`（仅允许 `PERIODS × max_hold_bars` 与双端 `config/redact` 对拍两项跨层契约测试在 `tests/` 内引入）。

| # | 来源 | 验收项 | 合格标准 |
| :-: | :--- | :--- | :--- |
| L2-1 | `[I-§一.1]` | 边界与只读单连接 | `test_boundaries.py` 全绿；仅 `duckdb_util.py` 调 `duckdb.connect` 且字面量 `read_only=True`；单轮仅 1 次连接 |
| L2-2 | `[I-§六]` | 配置与脱敏对拍 | 与 L1 `config.py`/`redact()` 对真机结构 `config.yml` 与坏 YAML 输出一致；缺 `wide_parquet_dir` 必报错；无明文 URL |
| L2-3 | `[I-§五.1]` | YAML 规则树严校 | 重复键（顶层/嵌套/数组）/anchor/alias/merge `<<`/未知键/历史别名/键与值未加引号 `on`/`off`/`yes`/`no`/`true`/`false`/`null`/`>16KB`/`>8` 节点/`>3` 层/重复 symbol/`bool`/NaN/Inf/未注册特征全拒（附 `did-you-mean` ≤3）；`PERIODS` 与 `max_hold_bars` 一致；`strategy_id`/`track_id` 符合 `[a-z][a-z0-9_]{0,63}` |
| L2-4 | `[I-§五.3]` | 撮合与统计数学 | Golden slice + 价格镜像对称 + 合成 `r` 数组极端值全绿（含 `system_stop` vs `stop_loss`、`hold_bars==1`、退出当 bar 抑制重入、每标的末根 `eod_close` 不计 reentry、4 种 `exit_ts`、`-0.0`/`-1.0`/`>709`/PF/Sharpe/`by_year` 重置 `C_0=0`） |
| L2-5 | `[I-§二.1]` | `BUILD_ID` 严格校验与错误分类 | 缺失/空/13 位/大写/带 `\n`/`\t`/`\r`/多行（Python 不 `.strip()`，`BUILD_ID` 写入端须为 12 位小写 hex 且无尾随空白）及 **`build_meta` 无条件双路不一致/0 行**全报 `dataset_unavailable`；区分库文件不存在与空库；四类 `error_kind` 正确；任意 symbol `0` 行必 `exit 1` |
| L2-6 | `[I-§五.2]` | Runner 安全与 train/blind 分离 | **`run-train`**：拒 `--out-report`/`--attribution`/`--dump-trades`/`--par-url`/`--token`、同 `track_id`+`iter` 拒覆、`report` 失败不追加 `trials`、双进程 `flock`。<br>**`run-blind`**：支持 `--out-report` 与可选 `--dump-trades`（stdlib `csv`），均锁死 `blind_reports_dir` + symlink 校验，**永不写 `trials.jsonl`**。stderr 无 `objectstorage` |
| L2-7 | `[I-§五.4/§五.5]` | 瘦身输出与禁字段 | `report.yaml`/`trials.jsonl` 全键集正确、递归无资金禁用字段、YAML 文本无 `.nan`/`.inf`/`!!python/`（含全 0 笔）、`sum(exit_reasons)==trade_count`、`by_symbol` 含 `stop_hit_rate`、`signal_warnings` 非阻断；超长报错 stdout `<1KB` 且 `allow_nan=False` |
| **L2-8** | `[I-§五.4]` | **`INV-L2`（确定性）** | 黄金策略 + 固定夹具重复跑，`report.yaml` 逐字段 bit 一致（时间戳除外） |
| **L2-9** | `[I-§二.2]` | **投影列集合精确性（I-1）** | 实际 SQL 投影列 == `{ts, symbol, 8 quotes} ∪ {引用列}`，去重无多余，绝无 `SELECT *` |
| L2-10 | `[P]` | 真机三策略冒烟（scratch clone） | `G0` 就绪后跑 `5m`、`1h`、引 `*_1h` 的 `5m`（全 `exit 0`）及 `5m` 引裸 `1h` 列（`feature_not_registered`），不污染真实 `trials.jsonl` |

### 给独立审计 AI 的启动提示词（L2）
```text
你是独立黑盒审计员（未参与编码，只读不改任何文件）。
仅对照 docs/INTERFACES.md (§一、§二.1、§五、§六)、docs/DECISIONS.md (§三、§五、§六) 与 docs/LAYER_ACCEPTANCE.md (§一、§三)，
审查 backtest_engine/ 与 tests/test_backtest_engine.py 并运行 pytest（严禁连接 blind.duckdb 取数据行）。
硬规则：只有违反 [I]/[D] 明写条款且附条款号 + 最小复现才判 BLOCK；推测性意见判 NOTE；每轮最多 10 条。
重点核查：撮合/退出/重入/多空盈亏数学、越界/symlink/trials 误写、吞异常/非法 JSON、投影无 SELECT *、INV-L2。无 BLOCK 输出 "L2 PASS"。
```

---

## 四、`§L3`：`strategy_search/` + 备份 + CI 验收卡（→ `layer3-v1.0`，置于 **Stage 5 CI 全绿后**）

> **喂料**：`INTERFACES.md §一、§四、§五、§七`、`DECISIONS.md §四–§六`、本卡 `§一/§四`、`strategy_search/`（含 `prompt.md`）+ `scripts/oci_backup.py`、`tests/test_strategy_search.py`、`tests/test_boundaries.py`。

| # | 来源 | 验收项 | 合格标准 |
| :-: | :--- | :--- | :--- |
| L3-1 | `[I-§一.1]` | 边界与凭据隔离 | `test_boundaries.py` 全绿；固定脚本零 `QUANT_CONFIG`/`config.yml`；`run_gemini.py` 仅从 env 读 key；核心资产与 `.env` 被 `.gitignore` 忽略且未入 Git 历史 |
| **L3-2** | `[I-§四]` | **`INV-L3` 与 `unpack_web.py` 安全** | 含 `/`/`\`/`..`/绝对路径/symlink/超长名/非法特征全拒、绝不执行返回 `.py`、合法输入幂等（**`unpack_web.py` 自身禁含 `blind`/`--dump-trades` 字串**，由 Gate 1 与规则 4 纵深兜底） |
| L3-3 | `[D-§四.1]` | `pack_web.py` 与 `run_gemini.py` | 缺 `catalog.yaml`/`report.yaml`、mock API 错误/超时均显式报错不静默；零抽象层/基类/适配器 |
| L3-4 | `[D-§四]` | 端到端闭环（**合成夹具** + scratch clone） | 秒级合成数据 + 临时 4 目录跑通 `_drafts/` → `check-feature` → `build` → `strategies/` → `run-train` → `notes.jsonl`，不触碰真实 `/data/` 与真实资产 |
| L3-5 | `[D-§一.6]`+`[I-§七.4]` | OCI 备份恢复与责任明晰 | **`scripts/oci_backup.py` 仅备份/恢复 `strategy_search/` 7 项核心资产**（精确白名单、不跟 symlink、含哨兵 `.parquet`/`.duckdb`/symlink 负向排除验证）；`trials.jsonl` 持 `LOCK_SH`；归档含 `manifest.sha256`；恢复强制 `--to <dir>`（非空拒覆、live 7 项 sha256 演练前后不变）；独立临时目录 SHA-256 100% 匹配 + Git canary 策略 `1e-12` 容差验活；`README.md` 写明 `raw_parquet/` 由 OCI 原始 CSV 归档独立重建及 `config.yml` 手工引导；`scripts/` 仅含约定脚本；`401/403` 快退、`testzip()` 先验后落盘、禁凭 `size` 跳过、全输出 `grep -c objectstorage == 0` |
| L3-6 | `[I-§七.3]` | CI 全绿 | 干净 venv 按 `requirements.lock` 装运行时（同源 TA-Lib wheel）→ dev 依赖 → `pip check` + `ruff` + `mypy` + `env -u QUANT_CONFIG pytest -v -rsxX --junitxml=/tmp/pytest.xml`（`skipped=0`，用例数不降）全绿（`if: always()`）；附 `sha256sum requirements.lock` |

### 给独立审计 AI 的启动提示词（L3）
```text
你是独立黑盒审计员（未参与编码，只读不改任何文件）。
仅对照 docs/DECISIONS.md (§四–§六)、docs/INTERFACES.md (§一、§四、§五、§七) 与 docs/LAYER_ACCEPTANCE.md (§一、§四)，
审查 strategy_search/（含 prompt.md）、scripts/oci_backup.py 与对应测试。
硬规则：只有违反 [I]/[D] 明写条款且附条款号 + 最小复现才判 BLOCK；每轮最多 10 条。
重点核查：unpack 穿越或执行返回代码、偷读 config/Parquet/DB、删前是否先 testzip()、是否引入多余抽象层、INV-L3。无 BLOCK 输出 "L3 PASS"。
```
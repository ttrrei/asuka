# 开工步骤与项目骨架（`BUILD_PLAN.md`）

> **版本**：v2.5.5（2026-12-23，合入实测库行为备忘、TA-Lib 0.8.4 33 项排除签字与 A2b 冻结规则、DuckDB 2.0.1 `build_meta` 修正、`ASOF ORDER BY m.ts`、`memory_limit='24GB'`/`snappy`/禁小数点列名、`AUDIT_REPLY_03/04/05` 全 21 品种压测闭环与 Stage 2a 因果/0 inf 硬测）
>
> **基准规范**：`docs/DECISIONS.md` (v2.5.5)、`docs/INTERFACES.md` (v2.5.5)（**冻结唯一规范，本文件不改动它们**；若有冲突以两份契约为准）。`docs/BUILD_PLAN.md`、`docs/LAYER_ACCEPTANCE.md`、`docs/CHANGELOG_*`（可选）属施工/验收/升级文档，三层封板（`layer3-v1.0`）后归档。
>
> **每层独立封板**：每层收尾按 `docs/LAYER_ACCEPTANCE.md` 做一次干净会话黑盒验收并打 tag（`layer1-v1.0` / `layer2-v1.0` / `layer3-v1.0`）；后续重构下一层时，上一层保持只读复用。

---

## 一、完整目录骨架

### 1. Git 仓库内部（Monorepo，禁 `pip install -e .`，统一 `cd <repo> && python -m ...`）

```text
quant_platform/
├── .gitignore                         # 顶格、无 *.lock、含 .env；核心资产全走 OCI
├── pyproject.toml                     # Python >=3.12,<3.13 + dev 依赖 + ruff/mypy（三层 override 并列 ignore_missing_imports 与 import-untyped）
├── requirements.lock                  # Stage -1 产出（仅运行时精确锁，禁 tulipy/pandas-ta-classic/truststore/dev/file:///-e）
├── README.md                          # 极简启动与常用命令速查（单语言）
├── docs/
│   ├── DECISIONS.md                   # v2.5.5 永久规范
│   ├── INTERFACES.md                  # v2.5.5 永久契约
│   ├── CHANGELOG_*.md                 # 可选升级归档（无则略）
│   ├── BUILD_PLAN.md                  # 本文档（完工归档）
│   └── LAYER_ACCEPTANCE.md            # 三层独立封板验收卡（完工归档）
│
├── data_layer/                        # 【Layer 1：唯一读写 Parquet、建 VIEW 与算指标】
│   ├── __init__.py
│   ├── constants.py                   # 唯一常量模块：DATA_START / TRAIN_START / BLIND_START / PERIODS
│   ├── config.py                      # 完整 schema + 拒重复键 SafeLoader + from None + redact() + file_digest + symlink 校验
│   ├── duckdb_util.py                 # ~10 行 open_duckdb()（SET TimeZone='UTC'、资源上限、绝对 temp_directory）+ _quote_*
│   ├── talib_registry.py              # 静态常量字典：(func, params, inputs, outputs, warmup_bars, hint)
│   ├── validate_raw.py                # 逐文件 schema（禁 union_by_name）、file_row_number/min_ts 递增、NOT(valid_expr)、vol NaN->NULL
│   ├── aggregate.py                   # raw 全量（DATA_START 起）逐标的 arg_min/arg_max 聚合、直聚原始 mid_*、裁末尾未满桶
│   ├── features.py                    # 逐标的 5m/1h 计算（CDL*->float64）、pa.array(..., mask=np.isnan) 转 SQL NULL、显式 col_1h 逐标的 ASOF
│   ├── gates.py                       # Gate 1（<=120 行 AST + <=10 行文本预扫描）/ Gate 2 / Gate 3（双标的 .npy/.npz）/ Gate 4
│   ├── build.py                       # 显式参数编排（git_hash/目录/workspace_root 可注入）：flock、全量 raw_validate、删三件、BUILD_ID
│   └── cli.py                         # 薄壳 argparse（覆写 error()/exit() 脱敏 stderr）：build（6 键 JSON）/ check-feature（4 键 JSON）
│
├── backtest_engine/                   # 【Layer 2：只读 DuckDB VIEW；禁 import data_layer；禁读 Parquet】
│   ├── __init__.py
│   ├── config.py                      # 独立完整 schema（必含 wide_parquet_dir）+ 拒重复键 SafeLoader + redact()
│   ├── duckdb_util.py                 # 独立 ~10 行 open_duckdb()（仅此文件调 duckdb.connect 且字面量 read_only=True）+ UTC
│   ├── yaml_rules.py                  # 注入 valid_columns、拒重复键 SafeLoader（→ INTERFACES §五.1）+ 投影列构造 + did-you-mean
│   ├── signals.py                     # 向量化二值求值（t=0 防绕回）+ 纯事实 signal_warnings
│   ├── matcher.py                     # 前置报价/单调/bool/ndim==1 断言 + 单函数 DatetimeIndex.as_unit("us").asi8 游标
│   ├── metrics.py                     # 有限性断言、-0.0 归零、未舍入比较、overall/by_direction/by_year/by_symbol(+stop_hit_rate)
│   └── runner.py                      # CLI：run-train / run-blind（单连接逐标的、open('x')、flock trials、stdlib csv dump、<1KB stdout）
│
├── strategy_search/                   # 【Layer 3：AI 工作区；所有 *.py 源码与注释全扫规则 4】
│   ├── README.md
│   ├── prompt.md                      # 先定死 Web AI 返回格式 + catalog hint + 结构化读报告 + by_symbol 研判 + 禁词提醒
│   ├── pack_web.py
│   ├── unpack_web.py                  # 仅 basename [a-z][a-z0-9_]{0,63}、拒穿越/symlink、mkdir(exist_ok=True)、绝不执行返回 .py（不含被禁词检测，交 Gate 1 与规则 4）
│   ├── run_gemini.py                  # 独立极简脚本（只做请求/解析/报错/env 取 API Key；禁基类/适配器/Provider，单测 mock）
│   ├── _drafts/.gitkeep               # [.gitignore + OCI]
│   ├── custom_features/.gitkeep       # [.gitignore + OCI]
│   ├── strategies/.gitkeep            # [.gitignore + OCI]
│   ├── reports/.gitkeep               # [.gitignore + OCI]
│   ├── trials.jsonl                   # [.gitignore + OCI]
│   ├── notes.jsonl                    # [.gitignore + OCI]
│   └── catalog.yaml                   # [.gitignore + OCI]
│
├── scripts/                           # 【独立于三层之外的人工运维脚本；不进 test_boundaries 扫描】
│   ├── oci_backup.py                  # 【Stage 4.5 必做】仅 strategy_search/ 7 项核心资产 OCI 备份恢复（禁含任何 parquet/duckdb）
│   └── profile_check.py               # 【可选】薄封装 data_layer 只读校验函数（n_bars 仅供观察，禁作门禁）
│
└── tests/
    ├── conftest.py                    # RealHomeInTests 护栏 + 会话末只读元数据核对真实资产未变 + make_raw_1m() 工厂
    ├── test_boundaries.py             # 6+1 条静态边界断言（含 oci_backup 红线）（严格按 Stage 0 矩阵 + stage 下界 + tmp_path 自检变红）
    ├── test_data_layer.py             # Layer 1 契约与单测（含 INV-L1）
    ├── test_backtest_engine.py        # Layer 2 契约与单测（含 INV-L2 与 PERIODS × max_hold_bars 跨层断言）
    └── test_strategy_search.py        # Layer 3 契约与单测（含 INV-L3）
```

### 2. 仓库外部隔离目录（单 OS 账号，由 `QUANT_CONFIG` 指向）

```text
/data/
├── config.yml                         # oci + paths（全 6 键）
├── raw_parquet/                       # 历史 1m Parquet
├── wide_parquet/                      # features_5m.parquet、features_1h.parquet、BUILD_ID、build.lock、duckdb_tmp/
├── duckdb/                            # train.duckdb、blind.duckdb（只存 VIEW）
├── blind_reports/                     # 人工盲测报告与 --dump-trades csv 导出
└── _probes/                           # Stage -1 一次性探针脚本与实测记录（不入库）
```

### 3. `.gitignore` 定稿模板（顶格、无 `*.lock`、含 `.env`）

```gitignore
# Python / tooling
__pycache__/
*.py[cod]
.venv/
.pytest_cache/
.ruff_cache/
.mypy_cache/

# Local secrets & data (never in repo anyway)
.env
config.yml
*.parquet
*.duckdb
*.duckdb.wal

# strategy_search core assets (ALL backed up to OCI, never committed to Git)
strategy_search/_drafts/*
!strategy_search/_drafts/.gitkeep
strategy_search/custom_features/*
!strategy_search/custom_features/.gitkeep
strategy_search/strategies/*
!strategy_search/strategies/.gitkeep
strategy_search/reports/*
!strategy_search/reports/.gitkeep
strategy_search/trials.jsonl
strategy_search/notes.jsonl
strategy_search/catalog.yaml
```

> `build.lock` 在仓库外 `wide_parquet_dir`，无需 `*.lock`；`requirements.lock` 必须入 Git。

---

## 二、全局施工与隔离纪律

1. **红→绿→边界→提交**：每 Stage 新增关键测试先确认变红（`pytest.raises(..., match=...)` 必填）→ 最小实现至绿 → `env -u QUANT_CONFIG pytest` + `tests/test_boundaries.py` → 必要手工冒烟（涉及 CLI `build` 须先在 scratch clone/工作分支本地 WIP commit）→ `git status/diff` → **单层 `git commit`**（不混改两层）。
2. **`QUANT_CONFIG` 与 `pytest` 解耦**：不要全局 `export QUANT_CONFIG`；跑测试一律 `env -u QUANT_CONFIG pytest`，跑 CLI 时再临时传 `QUANT_CONFIG=/data/config.yml`。
3. **冒烟隔离（防毁真实 `/data/` 与不可变 `custom_features/`）**：任何会触发 `build` 或 `check-feature(PASS)` 的手工冒烟，必须同时使用 **scratch clone（或临时 `workspace_root`，仅 Python 函数参数，严禁暴露给 CLI）+ 临时 `QUANT_CONFIG` 四目录 + 2 品种子集**。严禁在 `config.yml` 加 `symbols` 键或加 CLI 裁剪参数。
4. **并发、dirty-tree 与输出纪律**：
   - **`build` 严禁与 `run-train` 或 `run-blind` 并行**（原因不是内存不足，而是 `build` 会原地覆盖 `features_5m.parquet` 并删除重建 `train.duckdb`，与运行中回测持有的旧 inode 静默错配）；
   - **dirty-tree 防护**：`build.py` 发现 `data_layer/` 有未提交改动直接拒跑是预期保护，严禁删改或绕过；调试期 CLI `build` 冒烟允许在 scratch clone 或工作分支先做本地 WIP commit 再运行（纯单测可继续注入 `git_hash`）；
   - **防假全绿交付三件套**：每 Stage 完结交付须附 ① `env -u QUANT_CONFIG pytest -v -rsxX --junitxml=/tmp/pytest.xml`（XML 校验 `skipped=0`）+ `pytest --collect-only -q | tail -1`（用例数不降）+ `grep -rnE "skip|xfail|importorskip|addopts|deselect" tests/ pyproject.toml`（为空）；② `git diff --name-status <上一Stage收口commit>..HEAD -- tests/ docs/ pyproject.toml requirements.lock`（确认未篡改前阶段测试与契约）+ `git status --porcelain` 干净（封板后另附 tag 路径限定 diff 为空）；③ 该 Stage 对应的实物打印输出（至少 pytest 与 git diff 由人工本机复跑）；
   - **脱敏与盲测红线**：所有打印严禁连接 `blind.duckdb` 取行、严禁打印真实 `>= 2025-01-01` 行情时间戳或数值（豁免墙钟 `trials.ts`、文件 `mtime` 与夹具字面量）、严禁打印明文 `par_url`；`build` 进度/耗时/行数/RSS 一律走 **`stderr`**（仅 symbol 名与计数）。
5. **包内导入**：统一完整绝对路径（如 `from data_layer.constants import TRAIN_START, BLIND_START`）。

---

## 三、分阶段施工顺序与验收判据

### Stage -1：VM 环境、依赖锁定与真机行为探针（输出落 `/data/_probes/`，**严禁打开 `/data/duckdb/` 下任何文件**）

1. **纯净运行时锁**：新建 venv → 只装运行时依赖（`duckdb`、`pyarrow`、`numpy`、`pandas`、`pyyaml`、`TA-Lib`）→ `pip freeze > requirements.lock`（精确 pin 版本；注意 DuckDB 2.0 存储格式与 1.x 不兼容、pandas 3.0 已移 `fillna(method=...)`；锁内禁含 `@ file://`、`-e`、`tulipy`、`pandas-ta-classic`、`truststore`、dev 工具）→ **之后**再装 dev 工具（`pytest`、`ruff`、`mypy`）。
2. **Raw 逐文件只读体检矩阵**：`pq.read_schema` 对全部文件签名去重；记录文件布局（**按 symbol 分文件 vs 多 symbol 月度分片**）；汇总 `symbol × 月` 完整性（缺月/休市仅诊断，禁转 `n_bars` 门禁）、每文件 footer 行数与每品种逻辑指纹 `(symbol, rows, min_ts, max_ts)`（全局 `max_ts` 仅落 `_probes/` 本地日志，公开贴文只贴计数）、各 symbol 最早可用日期及 H1 2020 是否足够预热（不强求 2020-01-01 当日必有 bar）、`ts` tz/精度、`symbol` 正则、各违规计数（2025+ **仅输出计数**）；**额外必查两项物理顺序指标**：
   - `每文件内按 symbol 的物理行序 ts 是否严格递增`（违规文件数 + 首违规行号，不回显 ts）；
   - `文件名序与各文件 min_ts 序是否一致`（不一致文件对数）。
   *(任一项非 0，开工 Stage 1 前先人工裁决修数据还是调整顺序口径。)*
3. **TA-Lib 版本、wheel 来源与行为探针清单**：记录实际安装包名（`TA-Lib` vs `ta-lib`）、wheel 文件名、`talib.__version__`、`__ta_version__`（防御式读取并只取首个空格前版本号）、`len(get_functions())`、各函数真实 `output_names`、`lookback`（核对后续 `registry.warmup_bars >= lookback`）、`CDL*` 实际 `dtype`（预期 `int32`）。使用 **真实 train 片段（过滤 `< '2025-01-01'`）+ 合成 100 根平盘段 + 合成 110 根零量段** 跑全部候选函数行为探针（① 截断不变性测前视；② 起点位移不变性测绝对索引与起点累加，如 `ZIGZAG`/`CUMSUM`/`AD`/`OBV`/`VWAP` 等；③ 对抗段 `±inf` 检测，如 `SORTINO`/`RVOL`；④ 全 `NaN` 检测，如 `ACOS`/`ASIN`），输出**三级清单（Stage -1 人工签字为唯一排除表修订点，不得由 AI 擅自扩大）**：
   - **A 级（`±inf`，且核实 `inputs` 未造虚假零除数后仍存在）**：暂停 Stage 2a，提交人工签字并同步更新两份契约；
   - **B 级（全 `NaN` / 定义域无效）**：**保留、不排除**，显式 `float64` schema 存 NULL + 写 `catalog.yaml` `hint`；
   - **C 级（正常）**：纳入。
4. **DuckDB 实机探针（全部在 `/data/_probes/` 独立临时库内执行，严禁打开 `/data/duckdb/` 下任何文件）**：
   - ① 验证 **分支 A** 成立：`SELECT * FROM read_parquet(...)` 增列后只读重开自动可见，且 `read_text()` 在 `BUILD_ID` 缺失时允许 `CREATE VIEW`（返回 0 行）并测带 `\n` / 空 / 13 位 / 大写 hex（若意外不满足分支 A 则停手转 v2.5.5 或交人工升版，不预先维护双分支）；
   - ② 实测 `COALESCE(SUM(NaN), 0.0)`、`to_arrow_table().to_pandas()` 与 `.df()` 两条路径返回的真实 `dtypes`（`symbol`/`ts`/`bid_open`/`volume`）及 Parquet footer ts 统计量可用性；
   - ③ 只读打印现有 `blind.duckdb` 的 `stat`（size/mtime/inode）及若已存在时**仅验只读打开是否兼容当前 DuckDB 主版本（不查任何行）**。
5. **Gate 3 沙箱 `RLIMIT_AS` 实测与采样标的观察（已移除磁盘峰值估算门禁）**：`OPENBLAS_NUM_THREADS=1`/`OMP_NUM_THREADS=1`/`MKL_NUM_THREADS=1`/`MALLOC_ARENA_MAX=2` + `RLIMIT_AS=1024MB` 子进程实测 `import numpy, pandas, talib` + 5,000 行 RSI，同时打印 **`VmPeak`/soft & hard `RLIMIT_AS`/exit code/RSS**（不够则调大并写死 `gates.py`）；从过滤 `< '2025-01-01'` 的 raw 1m 打印 `min(symbol)` 与行数最多标的的训练期覆盖和 `volume==0/NULL` 占比；信息性打印 `wide_parquet_dir` 与 `temp_directory` 是否在同一数据盘（无门禁）。
- **Stage -1 实物核验**：贴出上述全部探针汇总（不贴含月份的 raw 文件名与全局 `max_ts`，全局 `max_ts` 仅留 `_probes/` 本地日志）；人工一次性拍板 5 件事：① 排除表追加项（含 `ZIGZAG` 与行为探针命中项）写入 `INTERFACES.md §二.3`；② 确认分支 A 成立；③ `RLIMIT_AS` 定值；④ 真实 raw 物理顺序；⑤ 若 `min(symbol)` volume 退化则定选标的口径。

- **已实测库行为备忘与预检结论（2026-12-22～23，Windows 探针机实测并已正式收口；取代单独 `probe.md`，目标机仅支持 POSIX/Linux、不做 Windows 适配层）**：
  - **TA-Lib 0.8.4**：无 `talib.abstract` 模块、`get_unstable_period()` 非 lookback（一律以干净序列实测前导 `NaN` 计数为准，如 `SMA(12)=11`）；`__ta_version__` 实测为 `bytes`（须先 `decode`）；`CDL*`（61 个）、`SUPERTREND` direction、`FRACTAL` 等返回 `int32`；`SAREXT` 负值编码空头 SAR 位置；250 函数全检 `ERR=0`；`AD` 实锤为 `cumsum(MFM×V)`、`SORTINO`/`RVOL` 触发 `±inf`、`SHARPE` 几何上涨产出 `~2.15e14` 巨值；排除表 **33 项**已签字冻入 `INTERFACES.md §二.3`（v2.5.3 新增 `COSH`/`EXP`/`SINH`；保留 **217** 函数、**827** 组合、`N_5m = N_1h = 1,027`，最终宽表 `features_5m = 2,069` 列、`features_1h = 1,042` 列）；`FRACTAL` 值域为 `[0.0, 100.0]`（非 `±1`），32 个多输出函数已核对；243 函数全输出列右端前视因果双检（截断 + 未来 `×10.0`）**0 真前视**（仅已排除项 `SORTINO` 系 `inf - inf` 伪报，214 有限重叠行 `max|Δ|=0.0`）。
  - **DuckDB 2.0.1**：`read_text()` 为表函数（仅允许 `AS t`，禁 `AS t(content)` 防 `BinderException`）；无 `file_exists`/`list_files`（用 `glob()`）；`trim()` 不剥 `\n`/`\t`/`\r`/`\r\n`，0 字节空文件返 1 行 `''`（`build_meta` 须加 `AND trim(t.content) <> ''`）；DDL 不接 prepared 参数；`execute(sql, [p])` 必传 list；`con.sql()`（`Relation`）有 `.arrow()`（返 `RecordBatchReader`）无 `.fetchone()`，`con.execute()`（`Connection`）有 `.to_arrow_table()`/`.df()`/`.fetchone()` 无 `.arrow()`；`duckdb_settings()` 列为 `name/typed_value/input_type/scope`；`to_timestamp(floor(...))` 返 `TIMESTAMPTZ`（转 naive 须 `SET TimeZone='UTC'` 后 `::TIMESTAMP`）；`SUM(double)` 小数输入物理顺序敏感（rel≈`1.68e-14`）；宿主默认时区可能非 UTC（探针机实测 `Australia/Sydney`）。
  - **pandas 3.1.2**：无 `pd.to_datetime(..., dtype=...)`；`Series.as_unit("us")` 抛 `AttributeError`（仅 `DatetimeIndex` 支持）；访问 `pd.options.mode.copy_on_write` 发 `Pandas4Warning`（CoW 恒开勿再引用）；链式赋值仅发 `ChainedAssignmentError` Warning 静默不写回；`Series.to_numpy()` 不收 `zero_copy_only`；`DatetimeIndex.to_series()` 索引即时间戳本身（直接赋值易对齐成全 `NaT`）；`str` 列转 Arrow 默认成 `large_string`。
  - **pyarrow 27.0.0**：无 `Table.write_file`（用 `pq.write_table`）；过滤谓词 `timestamp < string` 无 kernel（传 `datetime` 对象）；`timestamp[ns]` cast 到 `us` 会静默截断亚微秒余数（须先检 `% 1000`）；旧 Parquet pandas 元数据会在 `to_pandas()` 时挂回 tz/ns（须清 schema metadata 或重建干净 schema）。
  - **PyYAML 6.0.5**：`<<` merge 键走 `tag:yaml.org,2002:merge` 且 SafeLoader 无 constructor，须在 `construct_mapping` 入口按原始 tag 拦截（Stage 2b Gate 2 与 Stage 3a `yaml_rules.py` 复用）；**`1e-5`/`1e5`（无小数点科学计数）静默解析为 `str`**（须写 `1.0e-5`/`1.0e+5`）；**`12:30` 解析为 `int 750`**；`on`/`off`/`yes`/`no`/`true`/`false`/`null`/`~`/`.nan`/`.inf`/`-.inf` 在键与值两侧全触发隐式转换；列表内重复键 `[{a: 1, a: 2}]` 默认静默覆盖不报错。
  - **mypy 2.5.0**：`ignore_missing_imports` 不压制 `import-untyped`，须在同一三层 `[[tool.mypy.overrides]]` 内并列 `disable_error_code = ["import-untyped"]`（禁全局关闭）。
  - **moneta 上游 CSV 实测（`<2025` 全 21 品种，35,455,624 行）**：0 结构/单调/重复/报价/OHLC/`vol_null`/`vol_neg_or_inf` 违规，21/21 符合契约正则 `[A-Za-z0-9_.-]{1,64}`；文件名序 ≠ `min_ts` 序；`AUD_USD`（`min(symbol)`）与 `USD_JPY`（最多行）均 0% 零/空量；重建 `raw_parquet/` 需 `time -> ts`（UTC naive `us`）并丢弃 `is_complete`（全量恒 `'True'`）。
  - **21/21 全品种压测、规模性能与分支 A 复核（`AUDIT_REPLY_03/04/05`，Windows 探针正式收口）**：
    - 4 条件 `vol_0`：`21/21 = 0`（pre-2025 共 `35,455,624` 行中 `volume == 0` 总数为 `0`；`HK33_HKD` `>= 2020-07-01` 首根 bar 为 `2020-07-02T01:15` 自然休市）。
    - 21 品种 × 217 保留函数（827 组合，`features_5m = 2,069` 列、`features_1h = 1,042` 列）× 双周期 5 年压测：**`ERR = 0`、`±inf = 0`、`> 1e12` 有限巨值 = `0`、非预期全 `NaN = 0`**（已知全 `NaN` 均系 `ACOS`/`ASIN` 越界域）；`2020-07-01` 首根 bar 非预期 `NaN = 0`；`h1_2020` 最短 `HK33_HKD`（`2,041` 根，其次 `UK100_GBP` `2,494`）；`lookback > 720` 仅 `t3_240`（`1,434`），次长 `adxr_240`/`trix_240`（`718`）、`tema_240`（`717`）；`ASOF` 最大陈旧滞后 **`72.917 h – 108.917 h`**（纯 `DATA` 事实，`DE30_EUR` `100.917 h`、`UK100_GBP` `108.917 h`）。
    - 千列宽表与压缩实测：3 品种（`1,111,761 × 2,069`）**`snappy`**（`9,361.3 MB`、写 `93.91 s`、窄读 `213.1–232.4 ms`、宽读 `470.6–530.9 ms`）优于 `zstd`（`8,570.0 MB`、−`8.5%` [勘误 `AUDIT_REPLY_05` 原文 `-9.1%`]、写 `105.42 s`、窄读 `236.5–268.6 ms`、宽读 `542.5–624.0 ms`）；按 `snappy` 均值 `3,120.4 MB`/品种外推，21 品种 5 年 `features_5m ≈ ~64 GiB`（7 年 `≈ ~90 GiB`，叠加 `features_1h` `< 100 GiB`）。串行 `ParquetWriter` 每品种 `del + gc.collect()` 后工作集回落至 **`0.31–0.81 GB`**（无阶梯泄漏），峰值工作集 **`18.85–18.88 GB`**。单品种 5 年分段耗时：特征计算 `3.3–4.1 s`、`ASOF+ORDER BY` `16.9–17.9 s`、写盘 `30.2–32.3 s`。
    - DuckDB `4GB` spill 实测：`memory_limit='4GB'` 下默认并发/`threads=4`/`threads=2` 全在 `pin block` 阶段 OOM，仅 `threads=1 + preserve_insertion_order=false` 压线通过（`89.95 s` 未真正落盘 spill），故 `data_layer` 调至 `memory_limit='24GB'`；千列分支 A 复核 `st_ino`/`st_mtime_ns`/`st_size` 三者全不变，`DESCRIBE` 立即可见。
    - `BUILD_ID` 7 情形双路校验确认：仅合法 12 位小写 hex 通过，缺失/0 字节/`+\n`/13 位/大写 12 位/多行全报 `dataset_unavailable`。
  - **Linux 目标机开工必补 4 项**：① 在 Linux 严格锁定 **Python 3.12（`>=3.12,<3.13`）**重新生成 `requirements.lock`（不沿用 Windows 锁，亦忽略 `AUDIT_REPLY_04/05` 报告头部 `python 3.13.x` 笔误）并记 `sha256sum`；② 在 Linux 实测 Gate 3 `RLIMIT_AS`（从 `1024MB` 起步，严禁套用 DuckDB `memory_limit='24GB'`）；③ 对重建后的正式 `raw_parquet/` 跑全量 `pq.read_schema` + `validate_raw`（含完整 4 条件 `vol_0` 诊断）；④ 若 `blind.duckdb` 已存在则人工验只读兼容打开。无需再增加 Windows 探针轮次。

---

### Stage 0：骨架 + 边界允许矩阵 + 护栏 + 完整 Config Schema

- **新建**：`.gitignore`、`pyproject.toml`、`README.md`、`data_layer/__init__.py`、`data_layer/constants.py`（`DATA_START="2020-01-01"`、`TRAIN_START="2020-07-01"`、`BLIND_START="2025-01-01"`、`PERIODS`）、`data_layer/config.py`（完整 6 键 schema + **拒重复键自定义 `SafeLoader`**）、`backtest_engine/__init__.py`、`strategy_search/{_drafts,custom_features,strategies,reports}/.gitkeep`、`tests/conftest.py`、`tests/test_boundaries.py`（`requirements.lock` 已在 Stage -1 生成，此处只验证不重建）。
- **边界允许矩阵（`tests/test_boundaries.py`）**：可注入 `repo_root`（默认 `__file__` 推导出仓库根），**仅扫 `.py`**，**排除 `tests/`、`scripts/`、`docs/` 及扫描器自身**；按 Stage 检查目标目录非空（不设死永久全仓文件数，防空转）；`tmp_path` 造最小违规仓库自检全部 6 条变红。

| 规则 | 精确检测口径 | `data_layer/` | `backtest_engine/` | `strategy_search/` |
| :--- | :--- | :---: | :---: | :---: |
| 1 Parquet 读取 | AST import/调用 `read_parquet`/`pyarrow`/`pq` **+ `ast.Constant` 字符串含 `read_parquet`**（不扫 `.parquet` 子串） | 允许 | 禁 | 禁 |
| 2 DuckDB 隔离 | `backtest_engine` 禁 `import data_layer` 且**仅 `duckdb_util.py`** 可调 `duckdb.connect` 并显式传字面量 `read_only=True` | 允许 R/W & 建 VIEW | 仅只读 | 禁 `duckdb` |
| 3 跨层导入 | 仅 AST import（不扫字符串） | — | 禁 `data_layer` | 禁 `backtest_engine`/`data_layer`/`duckdb`/`pyarrow` |
| 4 被禁子串 | 代码 + 注释子串 `blind`、`--dump-trades`（**配 Gate 1 前置拦截，防不可变死锁**）；另断言三固定脚本不含 `QUANT_CONFIG`/`config.yml` | 允许 | 允许 | **全目录 `*.py` 禁** |
| 5 日期字面量 | `ast.Constant` 字符串**正则 `r"(2020-07-01\|2025-01-01)"`**（抓 SQL 串，不误杀 `20250101`） | 仅 `constants.py` | 禁 | 禁 |
| 6 禁用报告字段 | 仅 `metrics.py`/`runner.py` 中 `ast.Constant` **全等**（不扫注释/标识符）+ `report.yaml` 输出递归键集合断言 | — | 禁 | — |

*(另在 `test_boundaries.py` 附 6 行红线断言：`scripts/oci_backup.py` 源码不含 `wide_parquet_dir`/`raw_parquet_dir`/`duckdb_dir`/`blind_reports_dir`/`.parquet`/`.duckdb`。)*

- **验收判据**：`git check-ignore -v requirements.lock` 无输出（**`exit 1` = 未忽略 = 正常**）；`requirements.lock` 无禁用包及 `file://`/`-e`；`conftest.py` 护栏自测（假外部路径必 raise）+ 会话末只读元数据核对 `strategy_search` 未变；`data_layer/config.py` 测未知键、**重复键（顶层/嵌套/数组）**、anchor/alias/merge `<<`、未加引号 `on`/`off`/`yes`/`no` 键与值、YAML 语法错 `from None` 无明文 URL、`json.loads(redact(json.dumps({"e": fake_url}), fake_url))` 成功（含新式 `<ns>.objectstorage.<region>.oci.customer-oci.com` 形态）；`env -u QUANT_CONFIG pytest tests/test_boundaries.py -v -rsxX` 全绿；`pyproject.toml` 中 `disable_error_code = ["import-untyped"]` 仅允许位于三层 `[[tool.mypy.overrides]]` 内（禁全局关闭）。
- **Stage 0 实物核验**：贴出 `git check-ignore -v requirements.lock`、lock 禁包 grep、`redact()` 对假 URL 的 JSON 往返结果与 `pytest` 汇总。

---

### Stage 1：`data_layer/` 基础管道 + `make_raw_1m()` 合成夹具

- **新建**：`data_layer/duckdb_util.py`（`SET TimeZone='UTC'`、初值 `memory_limit='24GB'`/`threads=4`（64 GB RAM 严格单标的串行下防 7 年期 `ASOF+ORDER BY` 贴线 OOM）、`temp_directory=<wide_parquet_dir>/duckdb_tmp`、`with` 关闭 + `_quote_ident`/`_quote_literal`）、`data_layer/validate_raw.py`、`data_layer/aggregate.py`；`tests/conftest.py` 增 `make_raw_1m()`（忠实对齐 Stage -1 真实 schema，支持任意日期注入 bar 及 `TRAIN_START` 前充足预热数据：≥240 根 5m / ≥120 根 1h；`aggregate(raw_files, ...)` 须由 `build.py` 按**单标的**传文件，若 raw 为多品种月分片则须下推 `symbol` 过滤，严禁合并 21 品种全表 `sort_by`；L1 单测统一放 `tests/test_data_layer.py` 对齐 `LAYER_ACCEPTANCE.md`）。→ `INTERFACES §二.1/§二.2`
- **实现红线**：
  - 聚合与特征一律从 raw 全量（`DATA_START` 起）计算，`TRAIN_START` 仅用于建 VIEW 与 Gate 3；
  - 逐文件独立校验 schema，**严禁 `read_parquet(..., union_by_name=true)`**；
  - 文件内按物理 `file_row_number` 按 symbol 查 `ts` 严格递增；**跨文件先按各文件 symbol `min_ts` 排定确定性顺序**再查相邻边界 + 全局 `(symbol, ts)` 唯一（不要求文件名序等于时间序）；
  - 校验/聚合前将 **`volume=NaN` 规范化为 SQL `NULL`**（自然并入既有 `volume_null_or_zero_with_move` 告警 code，不新增 code）；
  - 聚合强制 **`arg_min(col, ts)` / `arg_max(col, ts)`**（禁裸 `FIRST`/`LAST` 与 `ARRAY_AGG`），直聚原始 `mid_*`。
- **验收判据**：`volume` 判定矩阵（`NaN`→`NULL`+桶得 `0.0`+下游递归有限 / `NULL` 允许 / `-1` 与 `inf` 阻断且不回显值）；**直接喂乱序 1m 给 `aggregate`** + `threads=4` 断言 bit-equal（注：DuckDB `SUM(double)` 顺序敏感，按 `(symbol, ts)` 升序规范化后再 SUM 可保确定性；测试 `volume` 可同时覆盖整数与小数）；第二文件缺列必 fail（不补 `NULL`）；重复 `(symbol, ts)`；文件内倒序；非零填充文件名（`2020_1` vs `2020_10`）跨文件顺序正确；非法 `symbol`；非 UTC tz；UTC tz-aware 转 naive `us`；`ns` 含亚微秒余数/非时间类型必拒；`mid_*` 违规；真平盘；`bid_high < ask_low` 允许 vs `ask_open < bid_open` 拦；末尾未满桶裁剪；空表 schema；`TZ=Australia/Sydney` 读 `2020-06-30T23:55Z` 仍得 `2020-06-30 23:55`；`_quote_literal` 按 DuckDB 反斜杠不转义语义做往返查询；2 品种真实数据（**SQL/pyarrow 读取端下推 `ts < '2025-01-01'`**）`python -c` 冒烟计数。
- **Stage 1 实物核验**：用 `make_raw_1m()`（故意让 `mid` 偏离 `(bid+ask)/2`）+ 严格 `< '2025-01-01'` 的 2 品种片段打印：① 行数与 `< '2025-01-01'` `min_ts`/`max_ts`；② 任一整点前后连续 3 根 `5m` + 2 根 `1h` 聚合行对照原始 `1m` `mid_*` 与 `volume`；③ 末尾最后 1 根 `1m` 与聚合末根 `5m`/`1h` 的 `ts` 差值（证明未满桶已裁掉）。

---

### Stage 2a：`data_layer/talib_registry.py`

- **新建**：`data_layer/talib_registry.py`（依据 Stage -1 探针冻结 `(func, params, inputs, outputs, warmup_bars, hint)`；排除表唯一引用 `INTERFACES.md §二.3` [33 项已签字冻结]；**严禁将小数默认参数拼入列名** [规范命名 `alma_6`/`t3_240`/`percentile_120`，禁 `.`]；断言每项 `warmup_bars >= 实测 lookback` [含 `t3_240` `warmup_bars=1434`]；Tier B 全 `NaN` 保留并写 `hint`）。→ `INTERFACES §二.3`
- **Stage 2a 实物核验**：打印 `features_5m`（`15 + N_5m + N_1h`）与 `features_1h`（`15 + N_1h`）列数；双向断言 **`registry 展开名 ∩ EXCLUDED == ∅` 且 `EXCLUDED ⊇ {MAXINDEX, MININDEX, MINMAXINDEX, MAVP, ZIGZAG} ∪ Stage -1 追加项`（共 33 项）** 并打印 `sorted(EXCLUDED)` 与命中计数 `0`；抽打 5 条注册条目（`rsi_12`、**`macd_12_24_12`/`macd_signal_12_24_12`**、`stoch_*`、`cdl*`、`mfi_*` 的 `hint`）。
- **验收判据**：**MACD 12 组、STOCH 12 组、ULTOSC 2 组**及其它冻结多周期组合与 `INTERFACES.md §二.3` 一致；5m/1h 同集；多输出精确名/索引映射；全部非 `float64` 输出（含 `CDL*`、`SUPERTREND` direction、`FRACTAL` 等）均转 `float64`；`lookback` 以实测前导 `NaN` 数验证 `warmup_bars >= lookback`；**全注册条目右端截断因果测试**（`func(full)[:cut]` vs `func(full[:cut])` 及未来 `×10` 扰动，**遍历全部输出列**，尤其 `FRACTAL`/`ALLIGATOR`/`GATOR`/`ICHIMOKU`/`DPO`/`SUPERTREND`/`SWAK_*`，断言 `NaN` 掩码一致且有限重叠行 `max|Δ| == 0`）；**全注册条目 6 组对抗场景 `0 inf` 测试**（`walk600`/`mono600`/`flat200`/`zernz200`/`zerov200`/`geo_up100`）；全部展开列名断言满足 `re.fullmatch(r"[a-z][a-z0-9_]{0,63}", col)` 且不在 PyYAML 保留词集合 `{on,off,yes,no,true,false,null}` 内（严禁含 `.`）；`hint` 含 `SAREXT` 负号、`ACOS`/`ASIN` 定义域与 `FRACTAL`（`0.0 = none, 100.0 = fractal detected (not +-1)`）说明（并确认 `FRACTAL` 在测试夹具中触发非零值，非全 `0` 平凡通过）。

---

### Stage 2b：静态 Gate 1/2 + `features.py` + `build.py` + `cli.py`（0 自定义特征主干）

- **新建**：`data_layer/gates.py`（先实现 Gate 1/2）、`data_layer/features.py`、`data_layer/build.py`（显式 `git_hash`/目录/`workspace_root`）、`data_layer/cli.py`（`build` 入口）。→ `INTERFACES §二.1/§二.2/§三/§四.3`
- **要点**：
  - **Gate 1**：`≤120 行` 单一 `ast.NodeVisitor` + 并列 `≤10 行` 源码/注释文本预扫描（合计 `≤130 行`，拦 `blind`/`--dump-trades`）；节点 `≤300`；黑名单同步封禁 `INTERFACES.md §二.3` 排除的 TA-Lib 函数、`cumsum`/`cumprod`/`cummax`/`cummin`/`expanding`/`resample`/`groupby`/`asfreq`/`aggregate`/`random`/`default_rng`/`RandomState`/`seed`/`time`/`now`/`today`/`uuid` 及 `memmap`/`DataSource`/`npyio`（不误禁 `frombuffer`）；`shift`/`diff`/`pct_change`/`rolling` 同时检查位置参数与关键字参数。**Gate 2**：`ewm` 必传 `span=<PERIODS>` 且 `adjust=False`；`name`/`outputs` 满足 `[a-z][a-z0-9_]{0,63}` 且禁 PyYAML 保留词；`depends_on` 禁含 `ts`。
  - **`features.py` 逐 symbol 内存循环（不产生 `wide_5m.parquet` / `wide_1h.parquet`）**：① 算该 symbol `5m` 基础+特征帧（TA-Lib 输入强转连续 `np.float64`）；② 算该 symbol `1h` 基础+特征帧并**直接写入 `features_1h.parquet` 的 `ParquetWriter`**；③ Python 在内存中取 `1h` 特征列拼显式 **`col AS col_1h`**（禁 `COLUMNS(c -> ...)`、**严禁读尚未 `close` 的 `features_1h.parquet`**）；④ 逐标的内存 `ASOF LEFT JOIN`（**SQL 末尾强制 `ORDER BY m.ts`**，防 DuckDB 2.0.1 打乱左表行序），**必须逐列 `pa.array(arr, type=pa.float64(), mask=np.isnan(arr))`**（严禁掩码 `inf`！禁只用 `from_pandas=True`；pandas 3 `str` 列对齐 Arrow schema）按 **`snappy`（默认）**、`row_group_size` 32k–64k 写入 `features_5m.parquet`；⑤ 显式 `del` + `gc.collect()` 释放该 symbol 内存。
  - **`build.py` 固定执行序（重建完成并校验通过前不删除历史产物）**：
    1. **预检阶段**：获取 `fcntl.flock(LOCK_EX | LOCK_NB)`（`wide_parquet_dir/build.lock`，持锁禁 `fork`）；校验 `config`/symlink；
    2. `git status --porcelain data_layer` 干净 + `git rev-parse HEAD:data_layer`（**均显式 `cwd=repo_root`**；单测注入 `git_hash`）；
    3. **廉价 `raw_validate` 全品种前置 + 非空校验**（**空 `raw_parquet_dir`，即 0 文件或 0 品种，必须报错拒跑**；快速失败，汇总 `volume` `warnings` 与每品种逻辑指纹 `(symbol, rows, min_ts, max_ts)`）；对 `custom_features/` 重跑 Gate 1/2；
    4. **构写 `.tmp` 阶段**：逐标的 `aggregate` + `features` + 内存 `ASOF`，先写同目录 `features_5m.parquet.tmp` / `features_1h.parquet.tmp`（进度/耗时/行数/RSS 走 `stderr`）；断言 `symbols(raw_1m) == symbols(features_5m) == symbols(features_1h)` 与全表 `0 inf`（`custom_features/` 新列失败时精确报 **`feature_name + symbol`**，禁回显真实 2025+ 值/ts）；
    5. 计算 `build_id`（5 要素：raw 逻辑指纹 ‖ git tree hash ‖ talib Python+防御式 C 版本 ‖ `requirements.lock` sha256 ‖ custom `.md/.py` 流式哈希）；*（第 1–5 步任一失败时，删除 `.tmp` 并保留原有一致的宽表、`train.duckdb`、`catalog.yaml` 与 `BUILD_ID`。）*
    6. **提交阶段**：校验通过后，先删 `BUILD_ID`；
    7. 通过 `os.replace` 分别替换 `features_5m.parquet`、`features_1h.parquet`；
    8. **重建 `train.duckdb`**；**仅在 `blind.duckdb` 不存在时创建其视图**（分支 A，常规 `build` 不删除且不写打开）；两库视图均 `SELECT * FROM read_parquet(...) WHERE ...` 与 `build_meta`（按 `INTERFACES.md §二.1` DuckDB 2.0.1 写法：`AS t` + `glob()` + `AND trim(t.content) <> ''`）；
    9. 写 `catalog.yaml`（含 `git_tree`/`talib_version`/`raw_fingerprint_sha256`/`requirements_lock_sha256` + 13 基础列 + `talib` 键集 + `custom` 键集 + `hint`）；
    10. **最后一步写入新 `BUILD_ID`**（12 位小写 hex，**无尾部 `\n`**；进入提交阶段后任何失败均确保 `BUILD_ID` 不存在）。
  - **`cli.py`**：薄壳 argparse（**自定义 `error()`/`exit()` 脱敏 stderr**，不改写全局 `sys.stderr`），stdout 严格 **6 键 JSON**（`status`/`build_id`/`catalog_path`/`stage`/`warnings`/`reason`；catalog/BUILD_ID 失败取 `stage: "view"` 或 `null`），`allow_nan=False`。
- **验收判据（纯夹具段，全绿后 `git commit`）**：Gate 1 ~20 条红例（含 `blind` 注释、`from numpy import empty as e`、`memmap`、`talib.MAXINDEX`、`cumsum`、`resample('1h').last()`、`shift(periods=-1)`、`ewm(span=24, adjust=True)`、`0x1f`/`on`）与 Gate 2 全红例；`ASOF` epoch 探针 vs 暴力 oracle 对拍（未闭合不可见、精确边界、`features_5m` 无 1h 基础列、`features_1h` 无后缀）；`tmp_path` 验 `NaN`→SQL `NULL`（`pyarrow null_count > 0`、`WHERE rsi_12 IS NULL` 返 `TRUE`、`>0` 不误命中、`inf` 仍阻断）；**git 非仓库 cwd 下指纹测试**；`features_5m` 含 `ts < TRAIN_START` 且 `train` 首根 `ema_240`/`adx_120_1h` 非 NULL；**早/晚失败态测试**（预检及构写 `.tmp` 阶段失败删 `.tmp` 且保留原有一致三件套；提交阶段失败 **`BUILD_ID` 不存在**，已替换/保留完整宽表不截断）；`build_id` 连续两次相同 / 修改指纹 5 要素之一（含 `requirements.lock` sha256）必变 / 脏或无提交 git 必拦；双 `build` `flock`；跨层丢标的；2025+ 不回显值；`--par-url`/`--token` exit 2 且 stderr 不含 `objectstorage`。
- **Stage 2b 实物核验（scratch clone 先做本地 WIP commit + 临时四目录，2 品种合成夹具）**：打印 ① `cli.py build` 原始 6 键 JSON 与 `repr(Path('.../BUILD_ID').read_text())`（无尾 `\n`）；② `pyarrow` schema（`double` + `timestamp[us]`）与 `null_count > 0`；③ `train.duckdb` 预热期 `IS NULL = TRUE` 计数及 **`00:50 / 00:55 / 01:00` 跨整点 ASOF 3 行样例**（核对：**`00:50` 看 `23:00` 或 `NULL`；`00:55`、`01:00` 同看 `00:00`**）。

---

### Stage 2c：Gate 3/4 + `check-feature` + `L1-a` 封板 → `L1-b`（21 品种 `G0`）

- **补充**：`data_layer/gates.py`（Gate 3/4）、`data_layer/cli.py`（`check-feature` 4 键 JSON `allow_nan=False`）。→ `INTERFACES §四`
- **Gate 3 固定契约**：**双标的采样**（`min(symbol)` + 有效 train bar 最多的标的，去重），自各自 `depends_on` 首次全非 `NULL` 行起按 `ts` 升序取至多 `5000` 行（不足取全部；`int(n * 0.3) <= warmup_bars` 报 `failed_gate: "insufficient_sample"`）；按 `META["timeframe"]` 选 `features_5m` 或 `features_1h`；**父进程写临时 `.npy`/`.npz`，子进程 `numpy.load(..., allow_pickle=False)` 只读**（禁共享内存/`multiprocessing`/stdin）；`MALLOC_ARENA_MAX=2` + 有效 `RLIMIT_AS = min(target, hard_limit)`（不开 `-W error`），禁 `duckdb`/`pyarrow`。Gate 4 断言有限重叠行 `> 0`。
- **验收判据**：
  - **8 个固定合法正例**全过完整 `check-feature`：`zscore_close_24`、`ewm(span=24, adjust=False)`、`talib.RSI(12).shift(1)`（`warmup>=13`）、多输出协同掩码、`timeframe: "1h"`、`np.full(..., np.nan)+.to_numpy().copy()`、局部辅助变量+`rolling(min_periods=...)`、keyword 风格 `talib.MACD(fastperiod=12, slowperiod=24, signalperiod=12)`；
  - **关键负例**：常数列 `nunique<=8`、bool 输出、warmup 后 `NaN`、1h 特征选 `features_1h`、Gate 4 前视 z-score、`warmup=720, n=740`（`insufficient_sample`）、`blind` 注释（`gate_1`）、`resample('1h').last()`（`gate_1`）、CoW 链式赋值陷阱夹具、同名拒绝、坏名（`0x1f`/`on`）/symlink `exit 2`；
  - **`INV-L1` 与 `blind.duckdb` 动态性**（scratch clone + 临时 `QUANT_CONFIG` 四目录，2 品种子集，读取端下推 `ts < '2025-01-01'` 统计或仅打印聚合元数据）：新增 1 `5m` + 1 `1h` 自定义特征重建，断言 `catalog.yaml` 精确 schema、旧列逐列 bit-equal（**打印对比列数与行数**）、`BUILD_ID` 必变、**`blind.duckdb` `inode` 与 `mtime` 均不变（分支 A）**、两库元数据列集一致、改 `BUILD_ID` 后 `build_meta` 返新值；
  - **`build` 仅重跑 Gate 1/2 + 新列 `0 inf` 定位**：放入 Gate 1 违规文件必败；放入仅 Gate 3 违规（常数列）文件不因它失败；未抽样标的 `0 inf` 失败时精确报 `feature_name + symbol`；
  - 观测性记录 2 品种 wall time 与 `VmPeak`/RSS（不设磁盘估算门禁）。
- **Stage 2c 实物核验**：贴出 8 正例 + 2 负例（前视 z-score、`blind` 注释）`check-feature` 4 键 JSON、采样 `min_ts`/`max_ts`/行数、`catalog.yaml` 头部与 `custom:` 节、`INV-L1` 对比列/行数、`blind.duckdb` 重建前后 `stat`（inode+mtime）与 `PRAGMA table_info`/`DESCRIBE` 列名对比（严禁查 `blind.duckdb` 数据行）。
- **→ 执行 `L1-a` 独立黑盒验收（`docs/LAYER_ACCEPTANCE.md §二`），通过即打 `git tag layer1-v1.0`。**
- **→ 在 `layer1-v1.0` 上启动 `L1-b`（21 品种全量正式 `build`，`tmux`/`nohup`，日志放仓库外；可同时并行编写 Stage 3a/3b 纯函数）**：人工检查 `warnings`（`volume_null_or_zero_with_move`）并记录结论（非空本身不阻塞），登记生产数据基线 **`G0`**。

---

### Stage 3a：回测纯解析与信号（`yaml_rules.py` + `signals.py`）

- **新建**：`backtest_engine/yaml_rules.py`（**接收注入的 `valid_columns: set[str]`**，使用拒重复键自定义 `SafeLoader`，含投影列构造器与 `did-you-mean`）、`backtest_engine/signals.py`。→ `INTERFACES §五.1`
- **验收判据**：重复键（顶层/嵌套/数组）、YAML anchor/alias/merge `<<`、未知字段、历史别名、键与值位置未加引号 `on`/`off`/`yes`/`no`/`true`/`false`/`null`、`>16KB`、节点 `>8`、深度 `>3`、重复 `symbols`、`bool` 伪装数值、`NaN`/`Inf` 常量、`feature_not_registered` + `did-you-mean`；投影列集合精确去重断言（防 `SELECT *`）；**`PERIODS × max_hold_bars` 跨层一致性断言放 `tests/test_backtest_engine.py`**（直接引 `data_layer.constants.PERIODS`，引擎内禁跨层 import）；`len=0/1/2`、`t=0` 无绕回、`NaN→False`、`n_valid==0` → `signal_warnings` 非空且仍 `status: ok`；示例策略真值表方向。
- **Stage 3a 实物核验**：贴出 1 份含 `5m` + `*_1h` 策略 YAML 的解析结构、精确 SQL 投影列清单（无 `SELECT *`）及错写列名 `feature_not_registered` + `did-you-mean` 输出。

---

### Stage 3b：回测撮合与统计（`matcher.py` + `metrics.py`）

- **新建**：`backtest_engine/matcher.py`、`backtest_engine/metrics.py`。→ `INTERFACES §五.3/§五.4`
- **验收判据**：3～5 根真实 `bid`/`ask` 切片 golden test（`next_open`、非零点差空头、跳空 SL 滑点、固定 `P_tp`、同 bar SL 优先、退出当 bar 抑制重入、**每标的自身末根** `eod_close` 不计 reentry、**省略止损→`system_stop` vs 显式 `0.02`→`stop_loss`、入场当根 `hold_bars==1` 判 SL/TP**）；价格镜像对称；`len=0/1/2`；非 bool/`ndim!=1`/乱序/重复 `ts`/倒挂报价必拒；4 种 `exit_ts` 语义；合成 `r` 数组测 `metrics`（`-0.0` 归零、`1+r<=0→-1.0`、`Σlog1p>709→null`、PF `999/0/null`、Sharpe `n<2`/全等 `→null`、`sum(exit_reasons)==trade_count`、`by_direction` 启用 0 笔/未启用、`by_year` 跨年重置 `C_0=0`/省略 0 笔年/`"2020"` 仅 H2、`cost_model=="spread_only"`、`avg_hold_bars`、`stop_hit_rate`、顶层键全等、`actual_start_ts`/`actual_end_ts` = 跨标的 min/max 开盘 `ts`、产出 YAML 不含 `.nan`/`.inf`/`!!python/` 及全 0 笔 `report.yaml` 可落盘）。
- **Stage 3b 实物核验**：贴出 1 笔多头 + 1 笔空头 golden slice 完整交易明细字典与 `metrics` 输出（`overall`/`by_direction`/`by_year`/`by_symbol`），供人工计算器 10 秒核对。

---

### Stage 3c：Runner、独立配置与真机（`config.py` + `duckdb_util.py` + `runner.py`）

- **新建**：`backtest_engine/config.py`（完整 6 键 schema **必含 `wide_parquet_dir`** + 拒重复键 `SafeLoader`）、`backtest_engine/duckdb_util.py`（`read_only=True` + UTC）、`backtest_engine/runner.py`（`--dump-trades` 钉死 stdlib `csv`，固定列 `symbol,direction,entry_ts,exit_ts,entry_price,exit_price,hold_bars,return,exit_reason`；父目录 `mkdir(exist_ok=True)`）。→ `INTERFACES §五.2/§五.5/§六`
- **验收判据**：
  - 双端 `config.py`/`redact()` 参数化对拍（仅在 `tests/` 内对拍）；`backtest_engine/duckdb_util.py` 独立验 `read_only=True`、`TimeZone=='UTC'`、`TZ=Australia/Sydney` 不漂移、`memory_limit`/`threads`/`temp_directory` 生效、`with` 关闭；
  - **`BUILD_ID` 严格无条件双路校验**：Python 侧 **`read_text(encoding="utf-8")` 不做 `.strip()`**，直接 `re.fullmatch(r"[0-9a-f]{12}", raw)`，且**无条件校验 `build_meta.build_id == raw`**（缺失/空/13 位/大写/**带 `\n`/`\t`/`\r`/多行**/`build_meta` 返回 0 行全报 `dataset_unavailable`）；打开库前先断言 `Path.exists()` 区分库缺失与空库；**以及两端 `dataset_unavailable` 联调**；
  - 单连接计数与投影列集合精确断言（`L2-9`）；查询形态钉死为 **`con.execute(sql, [sym]).to_arrow_table()`** `?` 参数绑定（实测 `con.sql(sql, [params])` 抛 `TypeError`，严禁为省拷贝退回字符串拼值）；`open('x')` 同 `track_id`/`iter` 拒覆；`report` 失败时不追加 `trials.jsonl`；双进程 `flock`（含双进程只读并发打开 `train.duckdb` 跑 `run-train` 验证无锁冲突与 `trials.jsonl` 不丢行/不粘行）；`trials.jsonl` 全键断言（`ts` 以 `Z` 结尾、仓库相对 `report_path`、`hypothesis` 原样、YAML 失败行全 `null`/`directions: []`、`strategy_sha256` 随字节变）；**`INV-L2` 黄金策略重复运行 `report.yaml` 逐字段 bit 一致**；
  - **参数拒绝区分**：`run-train` 拒 `--out-report`/`--attribution`/`--dump-trades`/`--par-url`/`--token`（stderr 不含 `objectstorage`）；`run-blind` **支持** `--out-report` 和可选 `--dump-trades`（均验 `blind_reports_dir` + symlink），绝不写 `trials.jsonl`；CSV 落盘测试；
  - 超长 `error_message` 下 stdout `<1KB`；任一请求 `symbol` 0 行 `exit 1`；四个边界时间戳（由 `TRAIN_START`/`BLIND_START` 派生）；`report.yaml` 递归无禁用资金字段；
  - **真机冒烟**（前置：**`L1-b` 21 品种正式 `build` 基线 `G0` 完成**；在 **scratch clone** 用一次性 `track_id` `smoke_01` 只读真实 `train.duckdb`）：各跑 1 条 `5m`、1 条 `1h`、1 条引用 `*_1h` 的 `5m` 策略，及 1 条 `5m` 引用裸 `1h` 列报 `feature_not_registered`。
- **Stage 3c 实物核验**：打印 `run-train` 原始 `<1KB` JSON、`smoke_01_0.yaml` 完整原文、`trials.jsonl` 末行原文、`5m` 裸引 `1h` 列报错、`run-train --dump-trades` 被拒 stderr（无 `objectstorage`），**以及 `os.path.realpath(report_path)` / `trials.jsonl` 确认落在 scratch clone 内且真实 `trials.jsonl` sha256 不变**。
- **→ 执行 `§L2` 独立黑盒验收（`docs/LAYER_ACCEPTANCE.md §三`），通过后打 `git tag layer2-v1.0`。**

---

### Stage 4：`strategy_search/` 极简脚本与闭环

- **新建**：先在 `prompt.md` 定死 Web AI 返回格式（附禁词提醒、**pandas 3.0 CoW 禁链式赋值**、**PyYAML 科学计数法须写 `1.0e-5` 或小数**、**`12:30` 等时间串须加引号**，以及**多线并行约定**：`strategies/{track_id}_{iter}_*.yaml`、`notes.jsonl` 仅单行追加禁整文件读改写、`build` 由人工统一触发）→ `pack_web.py`（支持按 `track_id` 选取对应报告，防多线并行串读） / `unpack_web.py` / 独立极简 `run_gemini.py`（API key 只读 env，单测 mock）/ `README.md`。写函数支持 `workspace_root` 默认参数，**CLI 严禁暴露**。→ `DECISIONS §四`
- **验收判据**：
  - `unpack_web.py` 强制 basename `[a-z][a-z0-9_]{0,63}`、拒 `/`/`\`/`..`/绝对路径/symlink、`mkdir(exist_ok=True)`、绝不执行返回 `.py`、合法输入幂等（`INV-L3`；**`unpack_web.py` 自身禁含 `blind`/`--dump-trades` 字串**，由 `Gate 1` 与规则 4 纵深拦截）；
  - `pack_web.py` 缺 `catalog.yaml`/`report.yaml` 显式报错；三固定脚本零 `QUANT_CONFIG`/`config.yml`；
  - 在 **scratch clone + 临时 `QUANT_CONFIG` 四目录（小型合成夹具 / 2 品种子集）**跑通 1 轮闭环（`_drafts/` → `check-feature` 自动移入 `custom_features/` → `build` → `strategies/` → `run-train` → `notes.jsonl`）。
- **Stage 4 实物核验**：贴出 `unpack_web.py` 拒 `../evil` 报错、`pack_web.py` 摘要、1 行 `notes.jsonl` 原文、写入文件 `realpath` 均在 scratch clone 内、`test_boundaries.py` 全绿。

---

### Stage 4.5（必做 · 正式搜索启动前置）：`scripts/oci_backup.py`（**严禁触碰任何生成数据/Parquet/DuckDB**）

1. **精确 7 项白名单**：仅备份/恢复 `strategy_search/` 下 `_drafts/`、`custom_features/`、`strategies/`、`reports/`、`trials.jsonl`、`notes.jsonl`、`catalog.yaml`（`os.walk` 不跟 symlink，拒白名单外路径）；归档 `trials.jsonl` 前持 `fcntl.flock(LOCK_SH)`；
2. 严禁仅凭字节 `size` 判同跳过；暂存先写 `.partial`；归档内必含 **`manifest.sha256`**；
3. **恢复强制 `--to <dir>`**（无参数报错、非空拒覆除非 `--force`），严格按 **`.partial` → `testzip()` → 验 `manifest.sha256` → 仅落盘白名单且默认不覆盖已存在文件** 顺序执行；
4. OCI 返回 `401/403` 立即失败，禁无限重试；全部日志/清单/异常经 `redact()` 脱敏；
5. **`README.md` 写明上游重建与引导**：`raw_parquet/` 来自 OCI 既有原始 CSV 归档（固定 pyarrow 参数手工重建，独立于 `oci_backup.py`；若写拉取脚本再放 PAR `md5` 32hex→24base64 逻辑）、`config.yml` 新机手工引导、宽表/视图由封板 `data_layer/` + 恢复 `custom_features/` 确定性重算；
6. **canary 恢复验收**：Git 内留 1 条平凡 canary 策略 `overall` 参考 JSON（`1e-12` 相对容差验活）；若重算 `BUILD_ID` 变更则封存旧 `trials.jsonl`/`reports/`，新搜索另开 `track_id`。
- **Stage 4.5 实物核验（用临时 `QUANT_CONFIG` 假 PAR + 测试 prefix）**：① 埋哨兵文件（`_drafts/x.parquet`、`reports/y.duckdb`、symlink 到含 parquet 目录）断言**全部被排除**并打印完整上传相对路径清单；② 恢复至 `--to /tmp/oci_restore_test/` 验 `manifest.sha256` + 逐文件 SHA-256 100% 匹配 + live 7 项资产演练前后 sha256 不变；③ 坏包 `testzip()` 与 `401/403` 演练日志 `grep -c objectstorage == 0`；④ canary 策略对比通过。

---

### Stage 5：必做 CI 与可选体检脚本 → `layer3-v1.0`

- **CI（必做，`INTERFACES §七.3`）**：干净 venv 按 `requirements.lock` 装运行时（含静态链入 C 库的 TA-Lib wheel）→ 装 dev 工具 → `ruff` + `mypy`（`ignore_missing_imports` 与 `disable_error_code = ["import-untyped"]` 均限定三层）+ `env -u QUANT_CONFIG pytest`（`if: always()` 不静默跳过）。
- **`scripts/profile_check.py`（可选）**：薄封装 `data_layer` 只读校验函数，输出缺口/点差/`n_bars` 分布（仅供人工观察，严禁作门禁）。
- **→ CI 全绿后执行 `§L3` 独立黑盒验收（`docs/LAYER_ACCEPTANCE.md §四`），通过后打 `git tag layer3-v1.0`。**

---

## 四、正式搜索启动前 4 条硬卡点

1. `INTERFACES.md §二.3` 排除表 **33 项**已完成人工签字冻结（v2.5.3 新增 `COSH`/`EXP`/`SINH`），分支 A 千列复核验证成立；Linux 目标机已补完 `requirements.lock` 重建、`RLIMIT_AS` 实测、正式 `raw_parquet/` 体检及 Stage 2a 全注册表右端因果/`0 inf` 单测；
2. 21 品种 `build`（`L1-b` 基线 `G0`）跑通且 `warnings`（`volume_null_or_zero_with_move`）已人工检查并记录结论；
3. `layer1-v1.0`、`layer2-v1.0`、`layer3-v1.0`（含 OCI 恢复验证）全部封板；
4. CI（或等同干净 venv，按 `requirements.lock` 装同源 TA-Lib wheel）全绿通过 `pip check` + `ruff` + `mypy` + `env -u QUANT_CONFIG pytest -v -rsxX --junitxml=/tmp/pytest.xml`（`skipped=0`），并附 `sha256sum requirements.lock` 与 L1/L2 封板 tag 路径限定 diff 为空。
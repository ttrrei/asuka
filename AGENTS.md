# AGENTS.md — 编码执行守则（仅约束 Coding Agent，不用于策略搜索）

> **版本**：v1.5（对齐契约 v2.5.5，2026-12-23）｜**适用对象**：按 `docs/BUILD_PLAN.md` 施工的 Coding Agent  
> 本文档不重写规范，也不约束 `strategy_search/` 侧策略搜索 AI。遇到任何细节，一律回查唯一事实源；严禁凭记忆猜测。

## 1. 唯一规范、优先级与章节路由

1. **`docs/DECISIONS.md` (v2.5.5) 与 `docs/INTERFACES.md` (v2.5.5)** — **冻结契约，jointly 最高效力，Coding Agent 严禁自行修改**（仅经人工签字后修订，如 Stage -1 后向 `INTERFACES §二.3` 追加排除项）。两者彼此冲突即 `SPEC-GAP`，停手报人工，不自行判定谁压谁。
2. **`docs/BUILD_PLAN.md` (v2.5.5)** — Stage 施工顺序、验收判据与实物核验。
3. **`docs/LAYER_ACCEPTANCE.md` (v2.5.5)** — 封板判据、缺陷分级与审计纪律。
4. **本文档 `AGENTS.md` (v1.5)** — 执行纪律与升级协议。

- **收紧不算冲突**：`BUILD_PLAN` / `LAYER_ACCEPTANCE` 在不违反契约前提下的收紧与细化必须执行（例：`INTERFACES §二.2` 允许 `FIRST`/`LAST` 或 `ARG_MIN`/`ARG_MAX`，`BUILD_PLAN` Stage 1 强制 `arg_min`/`arg_max` 且禁 `union_by_name`，按后者执行）。
- **版本核对**：开工前确认四份基准文档头部均为 `v2.5.5`（若再升版如 `v2.5.6`，先停手报人工）；发现真冲突或 `SPEC-GAP` 立即停手，严禁自行脑补。
- **条款引用格式**：`INTERFACES` 用 `§章.节`（如 `§二.3`）；`DECISIONS` 用 `§章.节`（Negative List 为 `§五.1–35` 独立编号）；`LAYER_ACCEPTANCE` 用 `§章` + 判据编号（如 `L2-9`）。

| Stage | 必读章节 | 关键产出 / 硬前置 |
| :--- | :--- | :--- |
| Stage -1 | 无契约改动（探针结论供人工拍板） | `requirements.lock` + 脱敏探针汇总 + 5 项拍板 |
| Stage 0 | `I §一.1/§六`、`D §一.4/§五.35/§六.4` | 骨架、`.gitignore`、`pyproject.toml`、`conftest.py`、`test_boundaries.py` |
| Stage 1 | `I §二.1/§二.2`、`D §二.1` | `duckdb_util` / `validate_raw` / `aggregate` + `make_raw_1m()` |
| Stage 2a | `I §二.3` | `talib_registry.py`（前置：`INTERFACES §二.3` 排除表人工签字；v2.5.5 已签字冻结 33 项） |
| Stage 2b | `I §二.1/§二.2/§三/§四.3`、`D §二.2/§二.5/§二.6` | Gate 1/2 + `features` / `build` / `cli` |
| Stage 2c | `I §四/§四.3`、`D §二.6` | Gate 3/4 + `check-feature` → **L1-a → 人工打 `layer1-v1.0` → 人工跑 L1-b（`G0`）** |
| Stage 3a | `I §五.1`、`D §三.1` | `yaml_rules` / `signals`（L1-b 期间可并行写 Stage 3a/3b 纯函数，commit 仍分层） |
| Stage 3b | `I §五.3/§五.4`、`D §三.2/§三.3` | `matcher` / `metrics` |
| Stage 3c | `I §二.1/§二.2/§五.2/§五.5/§六`、`D §三.3` | `config` / `duckdb_util` / `runner`（真机 `smoke_01` 前置：`G0`；缺 `G0` 只做夹具段并注明）→ **L2 → 人工打 `layer2-v1.0`** |
| Stage 4 | `I §四`、`D §四` | `prompt.md` / `pack_web` / `unpack_web` / `run_gemini` / `README`（前置：`layer1`/`layer2` tag） |
| Stage 4.5 | `I §七.4`、`D §一.6/§五.32` | `scripts/oci_backup.py` |
| Stage 5 | `I §七.3`、`D §六` | CI（路径由人工指定，如 `.github/workflows/ci.yml`）+ 可选体检脚本 → **L3 → 人工打 `layer3-v1.0`** |

## 2. 绝对红线（违反任一条即停）

- **盲测与真实凭据隔离（区分「真实」与「夹具」）**：
  - 严禁查询真实 `blind.duckdb` 的任何数据行（含 `min`/`max`/`count`）；严禁读写或查看真实 `blind_reports_dir`；严禁读取/打开真实 `/data/config.yml` 或接触真实明文 PAR URL；严禁全局 `export QUANT_CONFIG`（仅单命令内联传参）。
  - 真实环境的 `run-blind`（含 `--dump-trades`）为人工专属入口，Coding Agent 永不执行；真实 `blind.duckdb` 的元数据与只读打开兼容性验证由人工执行并粘贴结果。
  - **允许且必做的夹具豁免**：`tmp_path` / scratch 临时四目录内由合成夹具生成的 `config.yml`、`blind_reports/`、`blind.duckdb`（用于单测 `config.py`、`redact()`、`run-blind` CSV 导出、假 PAR `oci_backup.py`），以及实现 `config.py` / `oci_backup.py` 读取路径，均不受上述禁令限制。对含真实行情子集的 scratch 库，手工核验仅允许元数据（`stat`、`DESCRIBE`、`PRAGMA table_info`、`build_meta` 单行）。
- **真实 `/data/` 与 `strategy_search/` 资产权限**：
  - 默认严禁触碰真实 `/data/` 与真实 `strategy_search/` 的 **7 项核心资产**（`_drafts/`、`custom_features/`、`strategies/`、`reports/`、`trials.jsonl`、`notes.jsonl`、`catalog.yaml`）；`strategy_search/` 下的代码/模板（`.py`/`.md`）正常可写。
  - **以下 3 类真机操作由人工执行，Coding Agent 不直碰**：① **Stage -1** 真实 `raw_parquet/` 体检、`blind.duckdb` 只读打开兼容性验证（`BUILD_PLAN` 标题禁开 `/data/duckdb/` 与第 4 条③的张力按此消解：Agent 只写探针脚本、分析人工贴出的脱敏结果；若获人工要求最多仅做 `stat`）；② **Stage 1** 从真实 raw 抽取 2 品种 `< '2025-01-01'` 片段拷入临时目录供冒烟；③ **`L1-b`** 21 品种正式 `build` 基线 `G0`。
  - **唯一授权真机步骤（Stage 3c `smoke_01`）**：`G0` 就绪且人工回复 `go` 后，仅允许在 **scratch clone 仓库 + 指向真实只读 `train.duckdb` 的临时 config + 一次性 `track_id smoke_01`** 下跑 `run-train`，报告与 `trials.jsonl` 全落 scratch，核验真实 `trials.jsonl` sha256 前后不变。
- **单向测试与冒烟隔离**：跑测试一律 `env -u QUANT_CONFIG pytest`。触发 `build` 或 `check-feature(PASS)` 的手工冒烟，必须使用隔离工作区 + 临时 `QUANT_CONFIG` 四目录 + 合成数据或人工拷出的 2 品种 `< '2025-01-01'` 子集：**CLI `build` / `check-feature`** 必须用 **scratch clone**（CLI `build` 须先在 scratch 工作分支做本地 WIP commit）；仅直接调用 Python 函数时允许用临时 `workspace_root` 参数（严禁暴露给 CLI）。严禁在 `config.yml` 加 `symbols` 键或加 CLI 裁剪参数。
- **运行入口、并发、规则 4 与高频底线**：
  - 严禁 `pip install -e .`，统一 `cd <repo> && python -m ...`；脚本内部路径与 `git` 子命令显式基于仓库根 / `cwd=repo_root`；包内导入用完整绝对路径。
  - **`build` 严禁与 `run-train` / `run-blind` 并行**（防原地覆盖 Parquet / 重建 `train.duckdb` 导致旧 inode 静默错配）。
  - **`strategy_search/` 全目录 `.py` 源码及注释严禁出现 `blind` 或 `--dump-trades` 子串**（含 `unpack_web.py`，勿写 `blind_spot` 等）。
  - 两层各自维护 `open_duckdb()` / `config.py` / `redact()`（允许重复，禁抽公共包）；禁 `np.empty` 初始化时序/标志数组、禁 `float32`、禁 `ARRAY_AGG`、回测禁 `SELECT *`、禁宽泛 `except Exception`、JSON 一律 `allow_nan=False`；`tests/` 内仅允许两项跨层契约测试（`PERIODS × max_hold_bars` 与双端 `config`/`redact` 对拍）。
- **护栏、Negative List、依赖与仓库形态**：
  - 不得放松 AST/边界检查、绕过 dirty-tree/`flock` 锁、改弱/删/skip 已写红灯测试；不得用无正当理由的 `# type: ignore`、`# noqa`、`pytest.mark.skip`/`xfail` 或放宽 `ruff`/`mypy` 配置过关（正常 `pytest.mark.parametrize` 允许）。
  - 不得引入抽象基类/工厂/缓存/多模型适配器/额外依赖（`tulipy`、`pandas-ta-classic`、`truststore` 等）。`requirements.lock` 必须入 Git（`git check-ignore -v requirements.lock` exit 1），仅含运行时精确 pin（禁 dev 工具、`file://`、`-e`）。
  - `.gitignore` 严禁目录级反包含（如 `!strategy_search/strategies/**`），仅允许模板中逐条 `.gitkeep` 的反包含规则。
  - **TA-Lib 排除表（`INTERFACES §二.3`）只读**：Agent 不得自行增删；Stage -1 发现的 A 级（`±inf`）未由人工签字回写前不得开工 Stage 2a（v2.5.5 已签字冻结 33 项）。
- **跨层、封板、`BUILD_ID` 与 tag 权属**：
  - 每次只做当前 Stage；单次 commit 不混改两层。
  - **`data_layer/` 任何字节变动（含注释/docstring）都会改变 `BUILD_ID` 并使 `G0` 作废**；`layer1-v*` 封板后默认一字不动。新增自定义特征并调用封板 L1 CLI 生成新 `BUILD_ID`/特征产物属正常数据世代更新，不算重开 L1。免重审白名单（`hint`/注释/docstring/日志文案/`README`）只免审计、**不免重建**。
  - 封板后每次 commit 前必跑且结果应为空（有更高版本 tag 取最新）：
    ```bash
    git diff --name-only layer1-v1.0..HEAD -- data_layer/ tests/test_data_layer.py
    git diff --name-only layer2-v1.0..HEAD -- backtest_engine/ tests/test_backtest_engine.py
    ```
    （`layer3-v1.0` 打完后，`strategy_search/`、`tests/test_strategy_search.py`、`scripts/oci_backup.py` 同样只读。）
  - **打/改/删 tag 一律由人工执行**，Coding Agent 永不操作 tag；旧 tag 只增不改（只增 `v1.1`、`v1.2`），tag message 含契约版本、环境指纹（Python/DuckDB/TA-Lib/`requirements.lock` sha256）、L1 `build_id` 及 NOTE backlog。
- **输出脱敏**：一切 stdout/stderr/日志/报告/决策包不得出现真实 `>= 2025-01-01` 行情数值或时间戳、真实 `objectstorage` 明文 URL、全局 `max_ts` 或含月份 raw 文件名。豁免：墙钟 `trials.ts`、文件 `mtime`、测试夹具字面量（含 `redact()` 测试假 URL）。`build` 进度/耗时/行数/RSS 走 `stderr`（仅 symbol 名与计数）。

## 3. 每 Stage 标准作业流

1. **一 Stage 一新会话**：默认以 `git log` 和代码本身交接；若已跨多个 Stage 或反复试错导致上下文变脏，主动提醒人工新开会话。
2. **开工前 6 行计划（等人工回复 `go` 再改文件）**：① 本次只建/改的文件白名单；② 要先变红的测试；③ 对应 `[I]/[D]` 条款号与可能触碰的 Negative List（`§五.1–35`）/`§六` 条款；④ 本次明确**不做**什么；⑤ 疑点/`SPEC-GAP`；⑥ 确认本轮主线收口 commit 由谁执行（人工或 Agent）。`go` 门禁仅约束每个 Stage **首轮开工**；开工后的迭代期局部修复属 Level 0。
3. **库行为先探针**：涉及当前 `requirements.lock`（参考 `DECISIONS` 头部：Python 3.12 / TA-Lib 0.8.4 / DuckDB 2.0.1 / pandas 3.1.2 / pyarrow 27 / PyYAML 6.0.5；已实测踩坑备忘见 `docs/BUILD_PLAN.md` Stage -1 末尾，避免重复踩坑）任何不确定的 API、dtype 或 SQL 行为，先跑 5 行 `python -c` 实测，禁凭训练记忆盲改。
4. **红 → 绿 → 边界 → 核验 → 单层提交**：
   - 新增测试先确认按 `pytest.raises(..., match=...)` 变红；红灯确认后**禁改断言迎合代码**（若怀疑测试本身写错契约，**立即停手按 Level 2 出决策包，无需先失败 2 次**）。
   - 核心数学/边界模块（Stage 1 聚合、Stage 2b `ASOF`、Stage 2c Gate 4、Stage 3a 信号 `t=0`/`NaN`、Stage 3b 撮合与统计），优先依据契约固化对抗/手算 golden tests（可由独立只读会话/另一 AI 提供），再做最小实现。
   - 迭代期只跑窄测试：`env -u QUANT_CONFIG pytest tests/test_xxx.py -k <name> -x --tb=short`。
   - **Stage 0 注意**：`scripts/oci_backup.py` 在 Stage 4.5 才创建，规则 7 在 Stage 0 用 `tmp_path` 自检变红；「stage 下界」用 Stage 矩阵常量或 `if p.exists():` 实现，**禁用 `pytest.skip` / `skipif`**（防破坏 `skipped=0` 与收口 grep）。
   - **收口 grep 口径**：命中实际 pytest 语义（`skip`/`xfail`/`importorskip`/`addopts`/`deselect` 用法）一律不合格；纯非语义文本命中（如注释/变量名）**必须逐行说明，默认视为未收口，仅经人工逐行豁免才放行**，严禁靠改名/改注释掩盖语义。
5. **不在脏工作树上叠补丁与 commit 权属**：改动明显超范围或连续失败时，先展示 `git diff --stat` 并建议 `stash`/回退到上一干净 commit；**未经人工明确同意，严禁执行 `git reset --hard`、`git checkout -- .` 或 `git clean -fd`**。WIP commit 仅限 scratch/工作分支（过 `data_layer/` dirty-tree 检查，不进主线），可由 Agent 执行；主线单层收口 commit 按开工 `go` 中人工指定权属执行。
6. **封板层回溯处理**：发现疑似前序封板层问题时，先按最小复现输入定归属（`1m`+`custom_features/`→L1；`train` 视图→L2；AI 脚本/YAML→L3；不可分→`SPEC-GAP`），优先排查当前层调用；确需修改上游代码/测试/契约则停手报 Level 2 决策包（附违反条款、最小复现、当前层无法规避原因与影响范围），未经人工批准不得回改上游。获批后作为独立变更处理并按 `LAYER_ACCEPTANCE §一.4` 级联计价，由人工另打 `v1.1`+ tag。

## 4. 防循环升级协议（2-Strike Rule）与审计整改

- **计次口径**：1 次「修复尝试」= 针对同一根因完成 **1 次有实际代码改动的修复并重跑相关失败测试**。读源码、查 diff、缩小复现、跑只读探针/取证**不计次**；不得仅靠更换方案名称重置计数。
- **Level 0（自主修，同一根因最多 2 次）**：当前 Stage 未提交代码内的语法、ruff、mypy、局部红转绿 bug。不得改前序已绿断言或冻结契约；共享文件（`tests/conftest.py`、`tests/test_boundaries.py`、`pyproject.toml`、`requirements.lock`）按 `LAYER_ACCEPTANCE §一.5` 允许改动（计划内新建/追加除外），但**须单独 commit 并重跑受影响层测试**。
- **Level 1（停止重复改代码，输出阻塞工单）**：**同一根因经 2 次代码修复仍未通过** → 禁第 3 次盲改（允许只读取证），输出以下工单交人工（或切干净只读会话诊断）：
  - `Stage / 涉及条款` / `最小复现命令 + 输入` / `真实报错原文（已脱敏，≤20行）` / `已尝试 2 种方案及失败原因` / `需裁决的 1 个具体问题（方案 A / B）`。
- **Level 2（产出脱敏决策包 → 停手 → 人工转发多 Web AI 会审）**：触及以下任一情形立即停手：
  1. 契约冲突、`SPEC-GAP`、怀疑测试写错契约，或真机/探针实测推翻契约假设；
  2. 需要**改动/删除**前序 Stage 已绿测试既有用例/断言、已封板层代码，或 `docs/DECISIONS.md` / `docs/INTERFACES.md` 契约条款本身（当前 Stage 在 `BUILD_PLAN` 明列的新建与追加不算修改前序）；
  3. 在因果性/未来函数、`NaN`/`NULL`/`inf`、UTC、盲测隔离、脱敏、`BUILD_ID` 原子性、OCI 覆盖/删除逻辑上出现**契约冲突、实测与契约不符、未定义边界，或疑似真实泄露/不可逆资产破坏风险**（正常按契约实现和测试不触发；发现泄露或破坏风险立即停手，勿为补复现继续触碰受保护资产）；
  4. Level 1 仍未定位、同一根因被打回 ≥2 次，或**回溯上层累计 ≥2 次**；
  5. 任何绕过护栏或偏离 Negative List 的想法。
  - **决策包格式**（发往外部前必先脱敏）：`[契约原文片段]` + `[最小复现]` + `[候选方案 A / B 及取舍]` + `[固定指令：只选 A 或 B，说明是否违反 Negative List，禁扩范围、禁顺手提优化/新抽象]`。
  - **主语与分歧裁决**：Agent 只产出决策包并停手，Web AI 会审由**人工**转发。多方有分歧不再追问第 4 个 AI；库行为/数值问题写 10 行 `python -c` 探针实测裁决，设计取舍由人工一次性拍板。
- **审计整改模式（独立审计报 `BLOCK` 后）**：只修附 `[I]/[D]` 条款号 + 最小复现的 `BLOCK`（先补会变红的回归测试，再做最小修复，不顺手改风格/注释）；`SPEC-GAP` 交人工裁决（已裁决项不得再提 `BLOCK`）；`DATA` / `NOTE` 一律不改代码、不阻塞封板。最多 2 轮，第 2 轮只回归原 `BLOCK` 与新增回归测试；触发两条硬熔断（同根因 ≥2 次 / 回溯上层 ≥2 次）立即停手转人工。

## 5. Stage 收口交付包（缺一项不算完成）

> **`Stage -1` 例外**（探针由人工运行，Agent 分析脱敏结果）：产出 ① `requirements.lock`（精确 pin、禁包/`file://`/`-e` grep、`git check-ignore -v requirements.lock` exit 1 + `sha256sum`）；② 脱敏探针汇总（无全局 `max_ts`、无含月份 raw 文件名）；③ 待人工拍板的 5 项清单（排除表追加项 / 分支 A / `RLIMIT_AS` 定值 / raw 物理顺序 / `volume` 退化选标的口径）。

**Stage 0 ～ Stage 5 交付清单**（终端输出须**原样粘贴**，`pytest` 与 `git diff` 由人工本机复跑）：
1. `env -u QUANT_CONFIG pytest -v -rsxX --junitxml=/tmp/pytest.xml`（贴末尾汇总、XML `skipped=0` 核验及 `conftest.py` 会话末只读元数据核对未异常）
2. `env -u QUANT_CONFIG pytest --collect-only -q | tail -1`（用例数相对上一 Stage 不降）
3. `grep -rnE "skip|xfail|importorskip|addopts|deselect" tests/ pyproject.toml`（默认须为空；若有非语义文本命中须按 §3.4 逐行贴出等待人工豁免，pytest 语义命中直接不合格）
4. `ruff` 与 `mypy` 结果（`ignore_missing_imports` 与 `disable_error_code = ["import-untyped"]` 均仅限定三层 `[[tool.mypy.overrides]]`，禁全局忽略）
5. `git diff --name-status <上一Stage收口commit>..HEAD -- tests/ docs/ pyproject.toml requirements.lock` + `git status --porcelain`（`docs/`、`pyproject.toml`、`requirements.lock` 除 Stage 0 新建、人工签字更新、单独 commit 的共享文件外应为空）；附 `git diff --numstat <上一Stage收口commit>..HEAD -- tests/ | awk '$2 != 0'`（若有输出须逐行解释未削弱前序断言）；封板后另附 §2 三层 tag 路径限定 diff 为空
6. 当前 Stage 在 `BUILD_PLAN.md` 要求的**实物打印输出**（严禁只口头汇报“已通过”）：
   - **`Stage 4.5` 额外必交**：实际上传相对路径清单及哨兵 `.parquet`/`.duckdb`/symlink 全排除、`manifest.sha256` 临时目录逐文件 sha256 100% 匹配、演练前后 live 7 项核心资产 sha256 不变、坏包 `testzip()` + `401/403` 日志 `grep -c objectstorage == 0`、canary `1e-12` 相对容差对比。
   - **`Stage 5` 额外必交**：干净 venv 按 `requirements.lock` 安装后的 `pip check` + `sha256sum requirements.lock`。
7. **封板点专属（仅 Stage 2c → `L1-a`、Stage 3c → `L2`、Stage 5 CI 全绿后 → `L3`）**：须由人工用 `LAYER_ACCEPTANCE.md` 对应节的**「给独立审计 AI 的启动提示词」**开**全新只读会话**做独立黑盒验收（**禁喂开发聊天记录与本 §5 自述**）；无 `BLOCK` 后由**人工**打 `layer{N}-v1.0`。

> **普通 Stage 自审提醒**：不要由刚写完本 Stage 的同一会话宣布“无问题”；建议切新只读会话只审 `git diff <prev>..HEAD` 与本 Stage 判据（同会话自审 ≠ 独立黑盒验收）。  
> **收口尾注（据实二选一）**：  
> - 常规 Stage：「本轮未修改 `docs/DECISIONS.md` / `docs/INTERFACES.md`，未触碰真实 `/data/` 与真实 `strategy_search/` 资产，未读取 `blind.duckdb` 数据行。」  
> - 授权真机步骤（如 Stage 3c `smoke_01`）：「本轮未修改两份契约；实际触碰真实资产范围：<路径类别、只读/写入、对应 `BUILD_PLAN` 条款>；未查询 `blind.duckdb` 数据行，未写真实 `trials.jsonl`。」
# Quant Platform — 操作手册与命令行闭环速查

> **对齐规范**：`docs/DECISIONS.md` (`v2.5.5`) / `docs/INTERFACES.md` (`v2.5.5`) / `docs/BUILD_PLAN.md` (`v2.5.5`) / `docs/LAYER_ACCEPTANCE.md` (`v2.5.5`) / `AGENTS.md` (`v1.5`)
>
> **运行原则**：仅支持 POSIX/Linux、Python `>=3.12,<3.13`；严禁 `pip install -e .`，统一 `cd <repo> && python -m ...`；严禁全局 `export QUANT_CONFIG`（CLI 一律单命令内联传参，测试一律 `env -u QUANT_CONFIG pytest`）。

> **说明**：`data_layer.cli` 与 `backtest_engine.runner` 的 4 条核心命令已在 `INTERFACES.md` 冻结；`strategy_search` 三脚本与 `scripts/oci_backup.py` 的具体参数为 Stage 4 / 4.5 的建议定稿 CLI（无额外抽象层），开工时直接按本表实现即可闭环；图中的 `collect_ideas.py` 为**可选扩展**（`layer3-v1.0` 封板后按需添加，施工期勿创建）。

---

## 一、全局 5 环操作流总览

```mermaid
flowchart TB
    %% ========== 环 1：冷启动与数据底座 ==========
    subgraph L1["环 1：冷启动与数据底座（人工 · 低频）"]
        INIT["/data/config.yml + Linux Py3.12 venv"]
        CSV["OCI 原始 CSV 归档"]
        RAW["/data/raw_parquet/<br/>（UTC 月分片或按 symbol 分文件、原始 mid_*）"]
        BUILD["data_layer.cli build<br/>（flock 排他；217 函数；ASOF ORDER BY m.ts）"]
        WIDE["features_5m / features_1h.parquet<br/>+ BUILD_ID（12位小写hex）"]
        TRAIN_DB[("train.duckdb<br/>（2020-07-01～2024-12-31）")]
        BLIND_DB[("blind.duckdb<br/>（2025-01-01 起）")]
        CAT["strategy_search/catalog.yaml"]

        CSV -->|"人工：独立拉取/转换脚本（丢弃 is_complete，PAR md5）"| RAW
        INIT -->|"人工：内联 QUANT_CONFIG=/data/config.yml"| BUILD
        RAW -->|"build：逐文件校验/聚合/特征/snappy"| BUILD
        BUILD -->|"先写宽表；建视图与 catalog 后最后一步写 BUILD_ID（失败则保留部分产物且无 BUILD_ID）"| WIDE
        WIDE -->|"build：删除重建视图"| TRAIN_DB
        WIDE -->|"build：仅首次冷启动创建 VIEW"| BLIND_DB
        BUILD -->|"build：自动生成/覆写"| CAT
    end

    %% ========== 环 2：快循环日常策略搜索 ==========
    subgraph L2["环 2：快循环 · 日常策略搜索（高频 · 不卡顿）"]
        SEED["本轮种子<br/>（catalog + report + trials + notes）"]
        PROMPT["prompt.md"]
        AI_S["AI（CLI / Web / Gemini API 三选一）"]
        YAML["strategies/*.yaml"]
        RUN_TRAIN["backtest_engine.runner run-train"]
        REPORT["reports/{track_id}_{iter}.yaml<br/>+ trials.jsonl"]
        NOTES["notes.jsonl<br/>（归因 + 可选 feature_ideas）"]

        PROMPT -->|"并入上下文"| AI_S
        SEED -->|"CLI直读 / pack_web打包 / run_gemini调用"| AI_S
        AI_S -->|"CLI直写 / unpack_web --input 落盘"| YAML
        AI_S -.->|"顺手单行追加 1 句特征建议（不阻断）"| NOTES
        YAML -->|"内联 QUANT_CONFIG 传 --strategy/--track-id/--iter/--hypothesis"| RUN_TRAIN
        RUN_TRAIN -->|"open('x') 原子写报告 + flock 追加台账"| REPORT
        REPORT -->|"AI/人工：读结构化 YAML 单行追加归因 JSON"| NOTES
        NOTES -->|"作为下一轮上下文"| SEED
    end

    %% ========== 环 3：慢循环异步攒批造特征 ==========
    subgraph L3["环 3：慢循环 · 异步攒批造特征（定期 / 按需）"]
        COLLECT["collect_ideas.py（封板后可选扩展）<br/>（扫描去重 -> 纯文本清单）"]
        AI_F["AI 生成特征代码"]
        DRAFTS["_drafts/&lt;name&gt;.{md,py}"]
        GATE["data_layer.cli check-feature &lt;name&gt;<br/>（Gate 1 AST / Gate 2 契约 / Gate 3 沙箱 / Gate 4 因果）"]
        CUSTOM["custom_features/<br/>（不可变）"]
        FAIL_F["记录原因 / 丢弃或回炉"]
        WITHDRAW["异常撤回<br/>（未抽样标的 inf 失败）"]

        COLLECT -->|"人工：喂给 AI"| AI_F
        AI_F -->|"CLI直写 / unpack_web --input（不执行 .py）"| DRAFTS
        DRAFTS -->|"内联 QUANT_CONFIG 逐个跑 check-feature"| GATE
        GATE -->|"PASS：自动 mv 入库"| CUSTOM
        GATE -->|"FAIL：返回 4 键 JSON"| FAIL_F
        FAIL_F -.->|"修正后重新落稿"| DRAFTS
        WITHDRAW -.->|"人工显式签字删除问题 .md/.py"| CUSTOM
    end

    %% ========== 环 4：人工终极盲测 ==========
    subgraph L4["环 4：终极盲测验收（仅人工 · 单向隔离）"]
        RUN_BLIND["backtest_engine.runner run-blind"]
        BLIND_OUT["/data/blind_reports/<br/>（YAML + 可选 CSV）"]
        DECIDE{"人工二元判断<br/>（严禁反喂 AI）"}
        DEPLOY["进入 test account 部署"]
        KILL["淘汰策略"]

        RUN_BLIND -->|"--out-report [--dump-trades]（不写 trials.jsonl）"| BLIND_OUT
        BLIND_OUT -->|"人工审阅"| DECIDE
        DECIDE -->|"真实有效"| DEPLOY
        DECIDE -->|"过拟合"| KILL
    end

    %% ========== 环 5：OCI 备份与灾备恢复 ==========
    subgraph L5["环 5：核心资产 OCI 备份与灾备恢复（人工 / 定时）"]
        CORE7["7 项核心资产（.gitignore，不入 Git）：<br/>_drafts / custom_features / strategies / reports<br/>trials.jsonl / notes.jsonl / catalog.yaml"]
        BACKUP["scripts/oci_backup.py backup"]
        OCI[("OCI 对象存储<br/>（redact() 脱敏）")]
        RESTORE["scripts/oci_backup.py restore --to &lt;dir&gt;"]
        CANARY["新机验活<br/>（Git canary 策略）"]

        CORE7 -->|"trials 持 LOCK_SH + manifest.sha256"| BACKUP
        BACKUP -->|"内联 QUANT_CONFIG 上传（禁碰 parquet/duckdb）"| OCI
        OCI -->|"下载 .partial -> testzip() -> 验 manifest.sha256 -> 仅落盘 7 项白名单"| RESTORE
        RESTORE -->|"补齐 config.yml + raw_parquet + build"| CANARY
    end

    %% ========== 跨环操作流 ==========
    CAT -->|"提供合法列名 / hint / build_id"| SEED
    TRAIN_DB -.->|"run-train：只读单连接 con.execute(sql, [sym])"| RUN_TRAIN
    NOTES -->|"人工定期查看或运行可选 collect_ideas"| COLLECT
    CUSTOM -->|"攒齐一批且无回测并行 -> 人工统一跑 1 次 build"| BUILD
    BUILD -.->|"inf 报错定位 feature_name + symbol"| WITHDRAW
    YAML -->|"人工挑选候选 + 确认无 build 并行"| RUN_BLIND
    BLIND_DB -.->|"run-blind：仅人工只读视图"| RUN_BLIND
    CANARY -.->|"run-train 按 1e-12 相对容差比对"| RUN_TRAIN
```

---

## 二、全部 CLI 入口一览

| 模块 | 命令（在仓库根目录执行） | 作用 | 调用方 | 关键硬约束 |
| :--- | :--- | :--- | :--- | :--- |
| 数据底座 | `QUANT_CONFIG=/data/config.yml python -m data_layer.cli check-feature <feature_name>` | 对 `strategy_search/_drafts/<name>.{md,py}` 跑 4 道门禁，PASS 自动移入 `custom_features/` | AI / 人工 | 4 键 JSON；同名拒绝；`train` 视图采样 |
| 数据底座 | `QUANT_CONFIG=/data/config.yml python -m data_layer.cli build` | 全量校验/聚合/算特征/`ASOF ORDER BY m.ts` 写宽表、重建 `train.duckdb` 与 `catalog.yaml`、最后写 `BUILD_ID` | **人工** | `flock` 排他；**严禁与 `run-train`/`run-blind` 并行**；搜索 AI 严禁自行触发 `build` |
| 回测引擎 | `QUANT_CONFIG=/data/config.yml python -m backtest_engine.runner run-train --strategy <file.yaml> --track-id <id> --iter <n> --hypothesis "<text>"` | 在 `train.duckdb` 上回测，原子写 `reports/{track_id}_{iter}.yaml` 并追加 `trials.jsonl` | AI / 人工 | 仅接收策略文件名（禁路径）；拒 `--dump-trades` |
| 回测引擎 | `QUANT_CONFIG=/data/config.yml python -m backtest_engine.runner run-blind --strategy <file.yaml> --out-report <path> [--dump-trades <path>]` | 在 `blind.duckdb` 上做终极盲测，可选导出逐笔 CSV | **仅人工** | 报告/CSV 锁死 `blind_reports_dir`；**永不写 `trials.jsonl`，禁反喂 AI** |
| 搜索辅助 | `python -m strategy_search.pack_web [--track-id <id>] [--last <n>] [--out <file>]` | 打包 `prompt.md` + `catalog.yaml` + 指定 track 的 `trials.jsonl`/最新 `report.yaml` 供 Web AI 阅读 | 人工 | 零 `QUANT_CONFIG`/`config.yml`；缺 `catalog.yaml` 报错；支持按 `track_id` 选报告防串读 |
| 搜索辅助 | `python -m strategy_search.unpack_web --input <file>` | 解析 Web AI 返回内容，按类型写入 `_drafts/` 或 `strategies/`（支持 `--input -` 读 stdin） | 人工 | 仅合法 basename；拒穿越/symlink；**绝不执行返回 `.py`** |
| 搜索辅助 | `GEMINI_API_KEY=<key> python -m strategy_search.run_gemini --track-id <id> --iter <n> [--model <name>]` | 单次调 Gemini API 生成下一轮假设与 YAML/特征草稿并落盘到对应目录 | 人工 | 仅从环境变量读 API Key；禁基类/适配器 |
| 搜索辅助（封板后可选） | `python -m strategy_search.collect_ideas` | 扫描 `notes.jsonl` 中散落的 `feature_ideas` 去重汇总为纯文本清单 | 人工 | **`layer3-v1.0` 封板后按需添加，施工期勿创建**；纯只读；零数据库 |
| 运维备份 | `QUANT_CONFIG=/data/config.yml python scripts/oci_backup.py backup` | 打包上传 `strategy_search/` **7 项核心资产** + `manifest.sha256` 到 OCI | 人工 / 定时 | `trials.jsonl` 持 `LOCK_SH`；禁碰任何 `.parquet`/`.duckdb` |
| 运维备份 | `QUANT_CONFIG=/data/config.yml python scripts/oci_backup.py list` | 列出远端 OCI 备份归档清单（名称、时间、校验信息） | 人工 | 日志经 `redact()` 脱敏（零 `objectstorage`） |
| 运维备份 | `QUANT_CONFIG=/data/config.yml python scripts/oci_backup.py restore --to <dir> [--archive <name>] [--force]` | 从 OCI 下载至 `.partial` → `testzip()` → 验 `manifest.sha256` → 仅落盘白名单 7 项 | 人工 | **必须显式传 `--to <dir>`**；默认不覆盖已存在文件 |

> **凭据边界**：`strategy_search/` 三个固定脚本内零 `QUANT_CONFIG`/`config.yml`；上述命令中的 `QUANT_CONFIG=...` 由人工或受控执行器侧传入，AI 严禁读取 `/data/config.yml` 内容。

---

## 三、闭环 1：新机冷启动与数据底座构建（人工执行）

### 1. 环境初始化（Linux，Python 3.12）
```bash
cd <repo_root>
python3.12 -m venv .venv
source .venv/bin/activate

# requirements.lock 须在干净 Linux venv 中由 pip freeze 产出（含全部传递依赖）并配同源 TA-Lib wheel
pip install --no-deps -r requirements.lock
pip check
pip install pytest ruff mypy

# 记录锁文件指纹
sha256sum requirements.lock
```

### 2. 手工引导仓库外目录与 `/data/config.yml`
`config.yml` 不入 Git、不入 OCI 备份，新机按如下结构手工创建（全部 6 个键必填，未知键直接报错）：
```bash
mkdir -p /data/{raw_parquet,wide_parquet,duckdb,blind_reports}
```
```yaml
# /data/config.yml
oci:
  par_url: "https://objectstorage.<region>.oraclecloud.com/p/<REDACTED>/..."
  backup_prefix: "quant_v2_backup/"

paths:
  raw_parquet_dir: "/data/raw_parquet"
  wide_parquet_dir: "/data/wide_parquet"
  duckdb_dir: "/data/duckdb"
  blind_reports_dir: "/data/blind_reports"
```

### 3. 上游 `raw_parquet/` 独立重建（与 `oci_backup.py` 解耦）
`raw_parquet/` 由 OCI 既有原始 CSV 历史归档源独立转换生成（不入 Git、不入备份），转换时须满足：
- 按 UTC 月分片（或按 `symbol` 分文件；若写拉取脚本：加 `.empty` 空月标记、翻页重叠 1 根去重、`.partial` 原子替换、`PAR md5` 先判 32 位 hex 再解 24 位 base64）；
- 列名 `time` → `ts`（tz-naive UTC `TIMESTAMP[us]`），保留原始 `mid_*` 与 `volume`（`float64`），丢弃恒为 `'True'` 的 `is_complete`；
- 每个文件内按 `symbol` 物理行序 `ts` 严格递增，`(symbol, ts)` 全局唯一。

### 4. 首次全量 `build`（生成宽表、`train.duckdb`、`blind.duckdb`、`catalog.yaml`、`BUILD_ID`）
```bash
cd <repo_root>
# 正式 21 品种耗时预计约 20–35 分钟，建议放入 tmux / nohup 后台运行
QUANT_CONFIG=/data/config.yml python -m data_layer.cli build 2> /data/build_$(date -u +%Y%m%dT%H%M%SZ).log
```
- **验收要点**：`exit 0`、stdout 输出 6 键 JSON（`"status": "ok"`、含 `build_id` 与 `warnings`）、`/data/wide_parquet/BUILD_ID` 为 12 位小写 hex 且**无尾随 `\n`**、人工检查 `warnings` 并记录结论。

---

## 四、闭环 2：快循环 · 日常策略搜索（高频、不卡顿）

日常搜索默认只跑 **3 步快循环**，绝不因为造特征反复卡在 `build` 上：

```text
1. 喂给 AI：种子（catalog.yaml + 最新 report.yaml + trials/notes） + prompt.md
2. 落盘策略：得到策略 YAML 放进 strategy_search/strategies/（顺手单行追加 feature_ideas 到 notes.jsonl，不阻断）
3. 回测出新种子：run-train -> 自动生成 reports/{track_id}_{iter}.yaml 与 trials.jsonl
```

### 1. 提交训练回测（`run-train`）
将策略写入 `strategy_search/strategies/<strategy_file>.yaml`（单文件 `<= 16KB`；**多线并行推荐按 `{track_id}_{iter}_<简名>.yaml` 命名防覆盖**；科学计数法须写 `1.0e-5` 形式，保留词键/值与 `12:30` 等时间串须加引号）后执行：
```bash
cd <repo_root>
QUANT_CONFIG=/data/config.yml python -m backtest_engine.runner run-train \
  --strategy trk_01_1_eurusd_rsi.yaml \
  --track-id trk_01 \
  --iter 1 \
  --hypothesis "EURUSD 5m RSI(12) 上穿 30 且顺 1h EMA(24) 做多"
```
- **产物**：
  - 完整报告：`strategy_search/reports/trk_01_1.yaml`（`open('x')` 防覆写，同 `track_id` + `iter` 不可重复提交）
  - 追踪台账：`strategy_search/trials.jsonl`（Runner 独占追加，`<1KB` 摘要打印到 stdout）

### 2. 读结构化报告并写归因（可选顺手记特征建议）
直接读取 `strategy_search/reports/trk_01_1.yaml`（重点看 `overall`、`by_year`、`by_symbol` 的 `trade_count` 与 `stop_hit_rate`、`signal_warnings`），向 `strategy_search/notes.jsonl` **单行追加**一行 JSON（严禁整文件读改写；`feature_ideas` 为可选自定义扩展字段，核心 3 键见 `INTERFACES.md §五.5`）：
```bash
cat << 'EOF' >> strategy_search/notes.jsonl
{"track_id": "trk_01", "iter": 1, "attribution": "negative: 2022 震荡市止损过密，下一步增加 1h ADX 过滤", "feature_ideas": ["atr 归一化收盘偏离度 zscore"]}
EOF
```
回到步骤 1，把 `--iter` 递增为 `2` 继续循环。

### 3. 另外两种 AI 接入方式（三选一，无需都用）

**Web AI（无 API 直连）**：
```bash
cd <repo_root>
python -m strategy_search.pack_web --track-id trk_01 --last 5 --out /tmp/web_prompt.txt
# 粘贴喂给 Web AI 后保存回复为 /tmp/web_reply.txt
python -m strategy_search.unpack_web --input /tmp/web_reply.txt
```

**Gemini API 单次调用**：
```bash
cd <repo_root>
GEMINI_API_KEY="<your_key>" python -m strategy_search.run_gemini --track-id trk_01 --iter 2
```

---

## 五、闭环 3：慢循环 · 异步攒批造特征（定期 / 按需）

当 `notes.jsonl` 中攒了一批值得做的 `feature_ideas`（或确有必要新增指标）时，统一走慢循环、由人工只跑 **1 次** `build`：

```bash
cd <repo_root>
# 1) 人工直接查看 notes.jsonl 汇总候选想法
#    （layer3-v1.0 封板后可按需新增并运行: python -m strategy_search.collect_ideas）

# 2) 喂给 AI 生成成对草稿：<name>.md + <name>.py 落到 strategy_search/_drafts/

# 3) 逐个过 4 道强制门禁（PASS 自动移入 strategy_search/custom_features/，不可再原地修改）
QUANT_CONFIG=/data/config.yml python -m data_layer.cli check-feature <feature_name>

# 4) 所有待入库特征全部 PASS 后，确认没有任何回测在运行，由人工合并跑 1 次 build 刷新 catalog.yaml 与 BUILD_ID
QUANT_CONFIG=/data/config.yml python -m data_layer.cli build
```

*(异常逃生口：若全量 `build` 在未抽样标的上触发 `inf`，按规范经人工显式签字后删除问题 `.md`/`.py` 并重跑 `build`。)*

---

## 六、闭环 4：终极盲测验收（仅人工，绝不反喂 AI）

确认**没有 `build` 正在运行**后执行：
```bash
cd <repo_root>
QUANT_CONFIG=/data/config.yml python -m backtest_engine.runner run-blind \
  --strategy trk_01_1_eurusd_rsi.yaml \
  --out-report /data/blind_reports/trk_01_1_blind.yaml \
  --dump-trades /data/blind_reports/trk_01_1_trades.csv
```
- `--dump-trades` 为可选项（默认不导出逐笔 CSV）；
- 报告与 CSV 均锁死在 `blind_reports_dir` 内；
- **严禁**将盲测结果、时间戳或逐笔明细贴给 AI，**严禁**让 AI 读取 `blind.duckdb` 数据行；仅作二元人工判断（真实有效 / 过拟合）。

---

## 七、闭环 5：核心资产 OCI 备份与灾备恢复

> `scripts/oci_backup.py` **仅**备份/恢复 `strategy_search/` 的 7 项核心资产：`_drafts/`、`custom_features/`、`strategies/`、`reports/`、`trials.jsonl`、`notes.jsonl`、`catalog.yaml`。一切生成数据（`raw_parquet/`、`features_*.parquet`、`*.duckdb`）严禁入备份。

```bash
cd <repo_root>

# 1) 备份到 OCI
QUANT_CONFIG=/data/config.yml python scripts/oci_backup.py backup

# 2) 查看远端归档
QUANT_CONFIG=/data/config.yml python scripts/oci_backup.py list

# 3) 恢复演练（先落独立空目录，绝不直接覆写 live 资产）
#    restore 内部自动按 .partial -> testzip() -> 验归档内 manifest.sha256 -> 仅落盘 7 项白名单执行；
#    manifest.sha256 不在白名单内，不会写入目标目录，如需人工复核请从下载归档中单独查验
mkdir -p /tmp/oci_restore_test
QUANT_CONFIG=/data/config.yml python scripts/oci_backup.py restore --to /tmp/oci_restore_test
```

新机完整灾备流程：恢复 7 项核心资产 → 手工重建 `/data/config.yml` 与 `/data/raw_parquet/` → 跑 `build` 确定性重算宽表与视图 → 用 Git 内 canary 策略跑 `run-train` 按 `1e-12` 相对容差验活。

---

## 八、开发与封板自检命令（速查）

```bash
cd <repo_root>

# 全量测试（必须卸载 QUANT_CONFIG，禁止出现 skipped）
env -u QUANT_CONFIG pytest -v -rsxX --junitxml=/tmp/pytest.xml
env -u QUANT_CONFIG pytest --collect-only -q | tail -1
grep -rnE "skip|xfail|importorskip|addopts|deselect" tests/ pyproject.toml

# 静态检查
ruff check .
mypy data_layer backtest_engine strategy_search   # Stage 4 前 strategy_search/ 尚无 .py，只跑前两层

# 封板后防越界修改检查（应输出为空）
git diff --name-only layer1-v1.0..HEAD -- data_layer/ tests/test_data_layer.py
git diff --name-only layer2-v1.0..HEAD -- backtest_engine/ tests/test_backtest_engine.py
```

---

## 九、高频避坑提醒

- **禁止并发**：`build` 由人工统一触发，期间严禁跑 `run-train` 或 `run-blind`（原地覆盖 Parquet / 重建 `train.duckdb` 会导致旧 inode 静默错配）。
- **多线并行**：同一工作目录靠不同 `track_id` 并行跑 `run-train`（勿误用 `git worktree` 拆散 `.gitignore` 内的核心资产）；策略文件按 `{track_id}_{iter}_<简名>.yaml` 命名防覆盖；`notes.jsonl` 仅允许单行追加、严禁整文件读改写。
- **禁止全局 `QUANT_CONFIG`**：否则 `pytest` 会直接被 `tests/conftest.py` 的真实目录护栏拦截。
- **YAML 写法**：科学计数法必须带小数点（写 `1.0e-5`，勿写 `1e-5`）；`12:30` 等时间串必须加引号（否则被 PyYAML 6.0.5 解析为 `int 750`）；键或值含 `on`/`off`/`yes`/`no`/`true`/`false`/`null` 必须加引号；`strategy_id`、`track_id` 与**策略文件名主干（不含 `.yaml`）**统一满足 `[a-z][a-z0-9_]{0,63}` 且禁 PyYAML 保留词。
- **禁词扫描**：`strategy_search/` 下所有 `.py` 源码及注释严禁出现 `blind` 或 `--dump-trades` 子串。
- **脱敏**：所有日志与报告若含 OCI 地址，须经 `redact()` 脱敏为 `<REDACTED_PAR_URL>`（`grep -c objectstorage` 应为 `0`）。
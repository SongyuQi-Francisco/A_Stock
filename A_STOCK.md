# A股投资辅助系统 v0.1

这个仓库维护一套本地优先的 A 股投资辅助系统。系统由 Codex
harness 驱动，用于每日实盘复盘、长线票做 T 策略、短线热点套利机会
复盘、A 股横向市场对比、美股隔夜映射观察，以及明日操作计划生成。

系统目标是用客观、可追溯的信息分析主导交易，而不是让盘中情绪主导
操作。它是决策辅助系统，不是自动交易系统。

## 当前定位

- 主 harness 文件：`AGENTS.md`
- 输入方式：手动把同花顺截图放入每日目录，必要时补充一份文字记录。
- 数据落盘：SQLite 本地数据库 `data/a_stock.db`。
- 可视化：本地只读 Web 看板读取 SQLite。
- 交互方式：所有写入、复盘、建议生成、落库动作都通过 Codex 对话触发。

## v0.1 范围

第一版只打通每日闭环：

1. 新建当天实盘目录。
2. 手动放入同花顺截图。
3. Codex 识别截图并生成截图识别台账。
4. Codex 先把 X、雪球、蚂蚁财富、Go 调研、公告检索、盘中异动等内容
   记入信息线索收件箱。
5. Codex 把未验证线索和证据缺口转成主动研究任务。
6. Codex 把官方刷新后的查证结果写入证据核验记录。
7. Codex 生成操作复盘、做 T 策略、短线机会、建仓卡、明日计划和漏洞审计。
8. Codex 生成 `60_市场横向对比.md`，把 A 股内部强弱和美股夜盘映射分开记录。
9. 手动买入前运行 `pre-trade-check`，只确认静态计划是否齐备；该检查不授予交易许可。
10. 将结构化结果写入 SQLite。
11. 用只读 Web 看板查看总览和历史数据。

## 不做范围

- 不接同花顺或券商登录。
- 不自动下单。
- 不做 iPhone 实时镜像或 QuickTime 读屏。
- 不做全市场实时行情引擎。
- 不把任何结论包装成确定收益。

## 每日目录

```text
股票/实盘/YYYY-MM-DD/
  input/
    00_当日记录.md
    screenshots/
  output/
    01_截图识别台账.md
    02_信息线索收件箱.md
    03_主动研究任务.md
    04_证据核验记录.md
    10_操作复盘.md
    20_做T策略.md
    30_短线机会.md
    35_建仓卡.md
    40_明日操作计划.md
    50_持仓板块校准.md
    60_市场横向对比.md
    99_漏洞审计.md
```

图片只进入文件系统，不进入数据库。数据库只存截图识别后的结构化结果。

## 数据库

SQLite schema 位于 `db/schema.sql`，覆盖：

- 交易日记录
- 截图识别事实
- 信息线索
- 主动研究任务
- 证据核验记录
- 建仓卡
- 账户快照
- 持仓
- 成交
- 做 T 建议
- 短线候选
- 明日计划
- 漏洞审计
- 调研报告
- 调研报告指标、资产映射、证据台账和漏洞审计

## 短线候选初始化规则

短线机会挖掘先使用以下规则初始化：

- 竞价涨幅大于等于 1% 且小于等于 5%
- 竞价金额大于 1000 万
- 换手率大于 2%
- 流通市值大于 50 亿
- 均线多头排列
- 非 ST
- 非科创
- 非新股

如数据中出现北交所标的，默认也排除，除非后续明确纳入。

## 选股策略补充

当前策略新增“北美 AI 链优先”规则，详见
`research_system/selection_strategy.md`。

优先级从高到低：

1. 北美 AI 链直接映射：AI PCB、CPO/光模块、光棒/高规格光纤、AI
   服务器/交换机、高速互连。
2. 公司级证据：H1、重大订单、收入、毛利、扣非、经营现金流和估值消化。
3. 板块共振：龙头、材料、设备、下游需求同步强化。
4. 交易触发：涨停开板、放量分歧、冲高回落不能直接追，要进入风险门。

商业航天单列观察，除非能证明订单收入或与 AI 通信/算力网络有实质映射，
否则不排在北美 AI 链前面。

`mimiwftt_cycle_capital_low_absorb` 是可选上游挖掘策略。它已经接入
`strategy-mine` 和 dashboard `/strategy-mining`，默认优先使用东方财富：

1. 用东方财富 `clist` 粗筛市场，默认 `max_pages=0` 抓取完整市场页；
   或用 `--symbols` 走东方财富 `ulist`
   检查指定标的。直连 `push2` 成功才是 `fresh`；若走 `push2delay`
   必须标为 `delayed`，不能伪装成实时交易触发。
2. 对短名单逐只优先拉东方财富前复权日 K，计算 250 日线、120 日位置、
   20/60 日斜率、成交额、换手、主力净流入和高位追涨风险。
3. 若东方财富日 K 路由不可用，先使用 Tencent 前复权日 K 二级校验；
   只有 Tencent 也不可用时才允许 baostock 前复权日 K 兜底。baostock
   兜底必须把整体数据质量降为 `partial`，候选项必须保留 fallback 证据缺口。
4. 同一候选必须用 Sina 和 Tencent 独立行情源复核并刷新短名单最新价；
   全市场实时一致性刷新按批次并发执行，任何批次错误或覆盖不足仍必须
   闭闸。全市场中少量非候选源间价差可以进入 `live_quarantined` 隔离状态：
   隔离比例必须不超过 1%，且隔离标的必须在预筛前剔除，不能进入候选、
   人工计划或任何交易级输出。短名单候选自己的两个独立源价格不一致时，
   仍必须硬阻断，不能输出命中候选。若东方财富截面是延迟源，候选评分
   使用独立源共识价，但报告必须保留东财原始价校验，并在候选
   `source_routes` 中标明价格来自独立源共识而非东财实时。
5. `market_data_live_quote_grade` 只表示短名单价格已通过盘中实时共识校验；
   它不能替代全市场实时截面，也不能绕过历史 K 线质量门。
6. 交易级数据门控独立于策略分数：价格源必须是非延迟东方财富实时源，
   或全市场 Sina/Tencent 双源实时一致性达到覆盖阈值；若使用
   `live_quarantined`，隔离后的 live 覆盖仍必须达到 98%，短名单也必须 live
   且 0 源间价差，历史 K 线不能走 baostock 兜底，报价/K 线同日校验不能异常，
   `market_data_trade_grade` 才能为 true。延迟行情不能伪装成盘中实时交易级。
   所有交易时段和行情年龄判断必须固定使用 `Asia/Shanghai`。
   报告生成时最新 live 报价也必须仍在 180 秒窗口内，慢运行不能输出交易级信号。
7. 收盘后如果东方财富截面、历史 K 线、Sina、Tencent 全部完成当日价格交叉
   校验，可以标记 `market_data_close_grade=true`，信号范围为
   `close_grade_research_candidate`。它只能用于次日标的挖掘和研究排队，
   不等同盘中实时交易信号。
8. `strategy-mine`、dashboard 和 API 默认启用交易级强制；未达交易级时隐藏
   候选。研究观察必须显式使用 `--allow-research-mode` 或
   `require_trade_grade=0`。
9. 行情最新价会与历史 K 线同日收盘价做交叉校验；若日期不一致或偏差超过
   1%，候选必须出现数据体系不一致的硬阻断，避免复权/延迟/源混用造成错误
   信号。
10. 只有 trade-grade 或 close-grade 数据许可和硬规则同时通过，才输出
   `mining_hit`；东方财富截面断开、覆盖不足、历史 K 线不足 250 日或兜底路由
   也失败时必须输出 `blocked` 或降级观察项，不能生成伪交易信号。
11. 命中项仍只是研究候选，必须进入信息线索、主动研究、证据核验、建仓卡、
   明日计划和 `pre-trade-check`。
   策略挖掘报告的 `direct_order_eligible` 必须始终为 `false`；
   `manual_plan_candidate_eligible=true` 只表示可进入人工计划复核，不是下单许可。
12. Dashboard 可显式勾选“使用同参数最新报告”复查上一轮结果；默认运行必须
   重新抓取行情。复用报告必须显示 `cache_status` 和报告年龄，不能冒充实时
   挖掘；复用报告的 `trade_signal_eligible`、`manual_plan_candidate_eligible`
   和 `direct_order_eligible` 必须强制为 `false`。

## 明确动作输出规则

允许输出明确动作，但每条动作必须包含：

```text
标的 / 动作 / 触发条件 / 价格或指标区间 / 仓位上限 / 底仓保护 /
失效条件 / 禁止操作条件 / 证据缺口 / 操作逻辑 / 原因分类 /
明日关注信息 / 分支决策点 / 执行步骤
```

如果截图识别置信度低、字段冲突、缺少成交、持仓、行情、板块或公司级证据，
Codex 必须先主动补齐证据：查当前目录、SQLite、监控日志、`/Users/franciscoqi/Desktop/Go`
调研输出，并在可能存在公开信息时立刻联网检索或查官方/行情源。若仍不能确认，
必须暂停依赖该细节的操作并向用户索要截图、导出或指令；不能把关键细节模糊
写成泛泛的 `等待补证据` 后继续推进。`等待补证据` 只能在补证据流程完成后使用，
且必须写明缺少的具体字段和已经尝试过的来源路线。

## 信息线索与建仓卡

系统新增一条从信息到交易的硬门：

1. 二手平台内容只能进入 `02_信息线索收件箱.md`，不能直接生成买点。
2. 线索必须转成可验证问题，例如“公司是否有公告、财报、订单、客户认证、
   产能或收入证据”。
3. 标为 `research_task` 的线索必须进入 `03_主动研究任务.md`，写明要查的
   证据、来源路线、输出目标和下一步决策。
4. 新 `买入观察` 必须引用 `35_建仓卡.md` 中状态为 `approved_observation`
   的建仓卡。
5. 建仓卡必须覆盖 G0-G6、四因子、仓位预算、失效条件、禁止操作条件，
   以及“为什么不直接买基金/ETF/指数替代”。
6. 无建仓卡买入不是系统允许动作，盘后必须在逐笔复盘中标记为
   `no_card_violation` 或 `plan_deviation`，并写出修复规则。

静态计划齐备检查：

```bash
python3 tools/a_stock_harness.py pre-trade-check --date 2026-06-15 --symbol 603629 --action 买入
```

只有同日同时具备以下静态材料时，命令才返回
`PLAN_READY_WAIT_TRIGGER`：

- `35_建仓卡.md` 有同标的 `approved_observation` 建仓卡；
- 该建仓卡能通过当前 `evidence_reviews` 与 `research-decision` 的证据回连复核；
- `40_明日操作计划.md` 有同标的 `买入观察`；
- 该买入计划的 `entry_card_id` 指向这张批准建仓卡。

`PLAN_READY_WAIT_TRIGGER` 仅表示本地建仓卡、证据回连和行动计划齐备；它不确认
实时触发、账户新鲜度、组合风险或 T+1/可用数量，也不是交易许可。命令退出码为：

- 非买入 `review`：`0`；
- `blocked`：`2`；
- `PLAN_READY_WAIT_TRIGGER`：`3`。

因此 shell 中不能把退出码 `0` 当作买入许可；买入计划齐备状态会故意返回 `3`。
静态材料不完整时命令返回 `blocked`，并列出需要先完成的研究任务。
买入、建仓、加仓、增仓、补仓、正T、买回、回补、反T及对应英文动作都按
新增风险路径检查；明确卖出/减仓等减风险动作返回 `review`，未知动作安全侧返回
`blocked`，不能借动作名称绕过闸门。

## 主动挖掘与来源雷达

`research-agenda` 是每天回答“今天该挖什么”的入口：

```bash
python3 tools/a_stock_harness.py research-agenda --date 2026-06-15
```

它会综合无卡买入、待验证建仓卡、信息线索、持仓缺口、明日计划证据缺口和
四因子观察池，生成只读研究队列。队列不是买入列表，只是证据任务列表。

`source-radar` 是每天回答“从哪里挖”的入口：

```bash
python3 tools/a_stock_harness.py source-radar
```

它只检查 A_Stock 和 Go 的本地来源文件是否存在、是否新鲜、分别用于查哪条
证据。来源雷达不能证明没有公告，也不能生成买卖或做 T 动作；stale 来源只能
作为历史基线，必须用公告、定期报告、交易所互动、Go 调研输出或独立来源继续补证据。

`research-decision` 会把来源雷达变成升级闸门：

- `confirmed` 证据必须写清 `source_title`、`source_path_or_url`、`checked_at`
  和 `key_finding`。
- `research-packet` 会为公司公告、定期报告、交易所互动、H1、订单、收入、
  毛利、现金流和财务质量证据生成 `official_refresh_tasks`。
- `official-refresh-sheet` 或 `/official-refresh` 会把这些任务转成可写回
  `04_证据核验记录.md` 的 `evidence_results` 草稿，并给出 CNINFO、交易所公告页、
  公司投资者关系方向的检索词、主入口、备用入口和路线失败记录位。
- `record-evidence` 会把单条查证结果写回 `04_证据核验记录.md`，并立刻返回
  `research-decision`；`confirmed` 或 `contradicted` 缺少真实来源细节时会拒绝写入。
- `entry-card-draft` 会把 `ready_for_card` 判定转成 G0-G6 建仓卡草稿；没有可回溯
  `source_lead_ids`、证据未过闸或证据被证伪时，只能生成 `waiting_evidence`
  或 `rejected` 草稿。
- `action-plan-draft` 会把 approved 建仓卡转成 `40_明日操作计划.md` 草稿；草稿里的
  触发条件、价格/指标区间和仓位仍是占位时，`validate-day` 与 `pre-trade-check`
  都会拦截，不能作为盘中买入依据。
- `complete-action-plan` 只接受具体触发条件、价格/指标区间、仓位上限、失效和
  禁止条件；若仍含占位词会拒绝写入，并在写入后返回 `pre-trade-check`。
- `daily-readiness` 会只读审计从 `research-agenda`、证据包、证据核验、建仓卡、
  行动计划到 `pre-trade-check` 的整条链路，返回当前阻断点和下一条命令。
- `market-context` 会把 `10_操作复盘.md`、`50_持仓板块校准.md` 和最新
  `tech-rotation` 信号汇总到 `60_市场横向对比.md`；A 股是主分析对象，
  美股只用于第二天 A 股映射观察，不直接生成买点。
- 这些任务没有完成时，对应证据只能写 `missing` 或 `route_limited`；不能把
  二手解读、旧 Go 文件或独立网页直接写成 `confirmed`。
- 手工写成 `approved_observation` 的建仓卡仍必须能用当前 `04_证据核验记录.md`
  重新得到 `ready_for_card`，且 `agenda_id` 标的和 `source_lead_ids` 必须能回连；
  否则 `pre-trade-check` 和 `complete-action-plan` 会拦截。
- 如果 `confirmed` 证据引用 stale/missing 的 A_Stock 或 Go 本地来源，必须先
  刷新该来源，或补同日核验的公告、交易所、定期报告或独立网页来源。
- 只在页面参数里勾选 `confirmed=E01,E02` 不等于完成核验；没有来源细节时仍会
  返回 `blocked` 或 `waiting_evidence`。

## 操作建议解释要求

每条操作建议必须讲清楚：

- 为什么这样操作。
- 问题属于标的逻辑、资金面、技术面、板块情绪、交易制度、证据不足、
  组合管理中的哪一类。
- 明天具体关注哪些信息。
- 每一步决策受哪些因素影响。
- 触发、否定、退出、等待分别怎么做。

`validate-day` 会检查做 T 策略、短线机会和明日计划里的结构化建议是否
包含这些字段。没有解释逻辑的建议视为未完成。

## 常用命令

```bash
python3 tools/a_stock_harness.py init-db
python3 tools/a_stock_harness.py init-day --date 2026-06-03
python3 tools/a_stock_harness.py validate-day 股票/实盘/2026-06-03
python3 tools/a_stock_harness.py ingest-day --date 2026-06-03
python3 tools/a_stock_harness.py query-summary --date 2026-06-03
python3 tools/a_stock_harness.py ingest-research-report --file research_system/reports/ai_mainline_h1_hard_trigger_2026-06-05.json
python3 tools/a_stock_harness.py query-research-reports
python3 tools/a_stock_harness.py research-agenda --date 2026-06-15
python3 tools/a_stock_harness.py source-radar
python3 tools/a_stock_harness.py strategy-mine --strategy mimiwftt_cycle_capital_low_absorb --universe mainboard --max-pages 0 --market-limit 30 --result-limit 20 --write
python3 tools/a_stock_harness.py strategy-mine --strategy mimiwftt_cycle_capital_low_absorb --symbols 002463,600519 --market-limit 20
python3 tools/a_stock_harness.py research-packet --date 2026-06-15 --agenda-id A20260615-001
python3 tools/a_stock_harness.py official-refresh-sheet --date 2026-06-15 --agenda-id A20260615-001
python3 tools/a_stock_harness.py record-evidence --date 2026-06-15 --agenda-id A20260615-001 --evidence-id E02 --status route_limited --attempt-route 公司公告 --route-error "官方路线连接失败"
python3 tools/a_stock_harness.py research-decision --date 2026-06-15 --agenda-id A20260615-001
python3 tools/a_stock_harness.py entry-card-draft --date 2026-06-15 --agenda-id A20260615-001 --write
python3 tools/a_stock_harness.py action-plan-draft --date 2026-06-15 --card-id C20260615-001 --write
python3 tools/a_stock_harness.py complete-action-plan --date 2026-06-15 --card-id C20260615-001 --trigger-condition "回踩确认且放量站回分时均价线" --price-or-indicator-range "10.00-10.80 或量比大于1.5且不追高" --position-limit "不超过总资产2%，首笔100股" --invalidation "跌破10.00或证据被证伪" --forbidden-conditions "禁止追高，禁止二手信息刺激买入"
python3 tools/a_stock_harness.py daily-readiness --date 2026-06-15 --agenda-id A20260615-001
python3 tools/a_stock_harness.py daily-readiness --date 2026-06-15 --card-id C20260615-001
python3 tools/a_stock_harness.py tech-rotation-once --date 2026-06-15 --dry-run
python3 tools/a_stock_harness.py market-context --date 2026-06-15 --write
python3 tools/a_stock_harness.py serve --host 127.0.0.1 --port 8765
```

## 调研报告板块

调研报告板块用于承接 `Go/AIPC` 这类长期研究结论，把报告拆成数据库对象，而不是只存一篇 Markdown：

- `research_reports`：报告头、日期、主题、结论和来源。
- `research_report_metrics`：路线数量、候选数量、触发命中数等指标。
- `research_report_assets`：A0/P0/P1/P2/P3/addenda 分层和标的状态。
- `research_report_evidence`：证据 ID、来源、claim、限制和置信度。
- `research_report_loopholes`：漏洞、修复/护栏和状态。

当前已入库报告：

```bash
python3 tools/a_stock_harness.py ingest-research-report --file research_system/reports/ai_mainline_h1_hard_trigger_2026-06-05.json
```

本地只读页面：

```text
http://127.0.0.1:8765/research-reports
```

## 定时监控与 Discord 提醒

每日复盘落库后，可以把第二天的明日计划、做 T 建议、短线候选自动转成监控规则。

推荐夜间收口命令：

```bash
python3 tools/a_stock_harness.py finalize-day --date 2026-06-04 --next-date 2026-06-05
```

这会依次完成 `validate-day`、`ingest-day`、生成监控规则、安装/刷新 macOS
LaunchAgent。当前也已创建 Codex 本地自动化
`a-stock-nightly-monitor-finalizer`，工作日夜间会检查最新已完成复盘并刷新下一
交易日监控。也可以单独生成监控规则：

```bash
python3 tools/a_stock_harness.py schedule-monitor --source-date 2026-06-04 --target-date 2026-06-05
```

监控规则会写入 SQLite 的 `monitor_rules`，并在
`股票/实盘/YYYY-MM-DD/monitor/rules.json` 生成一份可读快照。

单次检查：

```bash
python3 tools/a_stock_harness.py monitor-once --date 2026-06-05 --dry-run
```

定时轮询：

```bash
python3 tools/a_stock_harness.py monitor-run --date 2026-06-05 --interval-seconds 60 --send-discord
```

macOS 后台定时任务：

```bash
python3 tools/a_stock_harness.py install-monitor-agent --date 2026-06-05 --interval-seconds 60 --send-discord --market-hours-only
python3 tools/a_stock_harness.py monitor-agent-status --date 2026-06-05
python3 tools/a_stock_harness.py monitor-health --date 2026-06-05 --test-quotes
```

LaunchAgent 会把独立运行时和规则快照导出到
`~/Library/Application Support/A_Stock/`，避免 macOS 后台任务读取 Desktop
目录时遇到权限问题。后台日志位于：

```text
~/Library/Application Support/A_Stock/logs/a_stock_monitor_YYYY-MM-DD.out.log
~/Library/Application Support/A_Stock/logs/a_stock_monitor_YYYY-MM-DD.err.log
```

Discord 发送需要配置 webhook。复制 `config/monitor.env.example` 为
`config/monitor.env`，或编辑 `~/Library/Application Support/A_Stock/monitor.env`，
填入：

```bash
DISCORD_WEBHOOK_URL=https://discord.com/api/webhooks/...
```

配置后先发测试消息：

```bash
python3 tools/a_stock_harness.py test-discord --message "A_Stock webhook OK"
```

如果 HTTPS 行情源临时不可用，可以把外部行情程序写出的 JSON 放到以下任一位置，
监控会优先读取本地文件：

```text
股票/实盘/YYYY-MM-DD/monitor/live_quotes.json
~/Library/Application Support/A_Stock/live_quotes_YYYY-MM-DD.json
~/Library/Application Support/A_Stock/live_quotes.json
```

格式：

```json
{"quotes": [{"symbol": "002463", "name": "沪电股份", "price": 144.5, "pct_change": 2.61, "amount": 88000000}]}
```

生成当前监控标的的行情模板：

```bash
python3 tools/a_stock_harness.py quote-template --date 2026-06-05
```

把任意外部来源写出的行情 JSON 同步给后台监控：

```bash
python3 tools/a_stock_harness.py update-live-quotes --date 2026-06-05 --quotes-file path/to/live_quotes.json
```

监控输出是“操作信号候选”，不是自动下单指令。收到 Discord 提醒后必须回到
Web 详情页核对触发条件、禁止条件、T+1、底仓保护和证据缺口。

## 中美科技轮动监控

当需要判断“芯片/CPO/PCB 高位核心是否退潮，物理AI/机器人、商业航天等低位科技是否接力”
时，使用轮动监控层。它只生成轮动信号候选，不自动下单。

```bash
python3 tools/a_stock_harness.py tech-rotation-health --date 2026-06-08 --test-quotes
python3 tools/a_stock_harness.py tech-rotation-once --date 2026-06-08 --dry-run
python3 tools/a_stock_harness.py tech-rotation-run --date 2026-06-08 --interval-seconds 300 --send-discord
```

`--send-discord` 只在轮动状态或结论变化时推送；重复的同状态采样会落库，但标记为
`duplicate_state`，避免刷屏。

macOS 后台轮动监控：

```bash
python3 tools/a_stock_harness.py install-rotation-agent --date 2026-06-08 --interval-seconds 300 --send-discord
python3 tools/a_stock_harness.py rotation-agent-status --date 2026-06-08
python3 tools/a_stock_harness.py tech-rotation-health --date 2026-06-08 --test-quotes
```

后台轮动监控默认带 `--market-windows-only`，只在 A 股盘中和美股夜盘窗口采样；
周末或非交易窗口会跳过，不写重复快照。如果需要全天采样，可加 `--all-day`。

停止后台轮动监控：

```bash
python3 tools/a_stock_harness.py uninstall-rotation-agent --date 2026-06-08
```

Web 看板入口：

```text
http://127.0.0.1:8765/rotation?date=2026-06-08
```

轮动状态含义：

- `不切换`：没有形成高位 AI 退潮 + 低位科技接力的共同确认。
- `观察切换`：出现高低切迹象，但仍缺 H1、订单、经营数据或美股确认。
- `局部切换`：只有在公司级硬证据确认时才允许小仓验证。
- `禁止追高`：低位科技单日过热或证据不足，不能追涨切换。
- `source-route limitation`：行情源不足，不能把空数据当成无信号。

默认观察池包括 A 股 AI PCB、CPO/光通信、芯片/AI硬件、物理AI/机器人、
商业航天、玻璃基板/6G扩散，以及美股 AI 核心和航天/机器人映射。非主板
标的只用于板块温度观察，默认不进入可执行主板候选池。

数据质量边界：当前稳定行情路线是 Yahoo chart，能覆盖中美标的价格、涨跌幅、
成交量和成交额。若某个篮子的成交额字段缺失或为 0，系统会把资金方向降级标记为
“涨跌幅 + 上涨占比代理”，不能把它当成精确主力净流入。

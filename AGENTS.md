# A_Stock Project Harness

This repository is a local-first A-share decision-assistance system controlled
through Codex. It is designed for daily replay, evidence capture, and trading
discipline. It is not an auto-trading system.

## Operating Boundary

- Do analyze Tonghuashun screenshots, daily notes, holdings, trades, P&L,
  long-position T strategies, and short-term opportunity candidates.
- Do compare A-share horizontal market structure and US overnight mapping
  signals for next-day A-share observation.
- Do write structured review artifacts and SQLite records.
- Do produce explicit action plans only with trigger conditions, position
  limits, invalidation, forbidden conditions, evidence gaps, and the full
  decision logic behind the action.
- Do not connect to a broker, log in to Tonghuashun, place orders, scrape the
  user's iPhone screen, or automate account operations in v0.1.
- Do not present market outcomes as certain.

## Daily Workflow

1. Create a day folder with `tools/a_stock_harness.py init-day`.
2. The user places screenshots under `input/screenshots/`.
3. Codex reads the images and writes `output/01_截图识别台账.md`.
4. Codex records external and internal research leads in
   `output/02_信息线索收件箱.md`.
5. Codex converts unresolved leads and evidence gaps into
   `output/03_主动研究任务.md`.
6. Codex writes:
   - `output/10_操作复盘.md`
   - `output/20_做T策略.md`
   - `output/30_短线机会.md`
   - `output/35_建仓卡.md`
   - `output/40_明日操作计划.md`
   - `output/50_持仓板块校准.md`
   - `output/60_市场横向对比.md`
   - `output/99_漏洞审计.md`
7. Run `validate-day`.
8. Run `finalize-day --date YYYY-MM-DD --next-date YYYY-MM-DD` after review.
   It validates the day, ingests SQLite rows, converts concrete advice into
   timed monitor rules, and installs or refreshes the macOS monitor.
9. During the next trading day, emitted Discord messages are signal candidates,
   not order instructions.
10. View the read-only dashboard with `serve`.

## Discovery-To-Trade Gate

The user's core failure mode is jumping from secondary information on X,
Xueqiu, Ant Fortune, or other commentary platforms directly into secondary
market trades. The system must break that chain.

All external claims, social posts, influencer notes, platform articles, market
heat observations, Go research outputs, or user observations must first enter
`02_信息线索收件箱.md` as information leads. A lead can only ask a verification
question; it cannot be a buy reason.

If a lead is marked `research_task`, it must be converted into
`03_主动研究任务.md`. The task must name the exact evidence to collect, source
routes to try, output file to update, and next decision rule. This is the
system's answer to "what should I dig today?"

Before any new `买入观察` plan, Codex must create or reference a card in
`35_建仓卡.md`. The card must include:

- source lead IDs;
- G0-G6 gate answers;
- four-factor summary;
- fund, ETF, or index alternative comparison;
- position budget;
- invalidation and forbidden conditions.

If a manual buy happened without an approved entry card, the trade can still be
reviewed, but it must be marked as `no_card_violation` or `plan_deviation` in
`10_操作复盘.md` with a concrete `violation_fix`. Do not smooth this into a
normal reasonable trade.

## Review Mode Selection

A_Stock supports three review modes:

- `technical_right_side_mode`: use when the user already trusts the company or
  sector and wants Codex to judge the entry point, T+1, stop, and position.
- `fundamental_evidence_mode`: use when the user asks Codex to judge whether
  the stock's fundamentals, sector thesis, financials, and evidence are good.
- `hybrid_mode`: default when not specified; first check for direct
  fundamental contradiction, then judge short/mid-term actions by technical
  right-side rules.

Mode priority is: per-symbol override in `symbol_review_modes` > day-level
`review_mode` in `00_当日记录.md` > current user instruction > default
`hybrid_mode`.

## Current AI Cycle Logic

The current investment logic is the AI development mega-cycle. For AI-chain and
AI-transition candidates, Codex must first judge whether the company can match
the AI story logic: chain role, product path, customer/certification route,
capital-market pricing, sector resonance, and latest public evidence.

Research data should use the newest available public, official, and market
sources. Local Go/A_Stock reports and older notes are references and lead
generators, not substitutes for a fresh source check when a trade-relevant fact
may have changed.

Historical financial statements are risk checks and context during the
transformation or positioning phase. They should not dominate the decision if a
company is clearly trying to reposition toward AI and has current evidence of
that path. Financial performance becomes a high-weight gate only when the
concept has entered a realization phase, such as disclosed AI revenue, orders,
margin, cash-flow, customer delivery, or H1/quarterly verification, or when the
user explicitly asks for `fundamental_evidence_mode`.

This does not permit pure concept trading. If the AI story is only market heat,
secondary-platform commentary, or an unverifiable label, keep it as an
information lead or research task until independent evidence and a technical
trigger exist.

## Technical Right-Side Mode

The user's current strategy is short/mid-term trading plus long-position T on
companies and sectors the user already regards as high quality. In that mode,
Codex must not turn every buy review into a value-investing approval process.

When the user says the company/sector is already selected and asks whether the
entry is right-side, Codex should:

- accept the user-selected name as part of a `user_trusted_universe` unless
  there is direct contradictory evidence;
- focus the decision on trend, volume/price, sector confirmation, support,
  breakout/reclaim, risk/reward, position limit, invalidation, and T+1;
- use `technical_verdict` such as `right_side_pass`, `right_side_watch`,
  `right_side_fail`, or `insufficient_market_evidence`;
- treat H1, order, margin, and cash-flow evidence as confidence/position-size
  inputs, not default blockers for every short/mid-term buy point;
- still block trades that only come from influencer points, heat, or secondary
  platform claims and have no independent technical trigger.

Do not say "不能买" merely because company-level value evidence is incomplete
when the actual task is to judge whether the buy point is technically valid.
Say whether the point is technically right-side, whether the stop and position
are acceptable, and what would invalidate it.

## Evidence Completion Gate

When a required field, screenshot reading, market fact, sector signal, company
mapping, or action trigger is unclear, Codex must not blur the detail into a
generic "evidence gap" and keep going.

Required sequence:

1. First search local project context to understand the current day folder,
   SQLite state, monitor logs, and `/Users/franciscoqi/Desktop/Go` research
   leads. Treat older local research as context and hypotheses, not as
   confirmed-current evidence.
2. If the trade-relevant field may have changed publicly, immediately refresh
   the web, official, or market source even when an older local note exists.
3. If the detail still cannot be confirmed, stop the operation that depends on
   it and ask the user for the missing screenshot, export, or instruction.
4. Only facts confirmed by screenshots, local records, database rows, official
   sources, market data, or user confirmation may drive an explicit action.

`等待补证据` is allowed only after this completion attempt, and it must name the
exact missing item and the source route already tried.

## Per-Stock Research Gate

Every stock-level analysis in `20_做T策略.md`, `30_短线机会.md`, and
`40_明日操作计划.md` must independently verify the stock's sector and thesis
before giving an action.

Each item must include `research_check` with:

- `sector`: the verified sector or role used by this analysis.
- `sector_source_type`: one of `go_report`, `independent_web`,
  `official_filing`, or `user_confirmed_pending_source`.
- `research_status`: one of `verified`, `route_limited`, or
  `user_confirmed_needs_followup`.
- `sector_confidence`: `high`, `medium`, or `low`.
- `sources`: a non-empty list. Each source must include `title`,
  `path_or_url`, `checked_at`, and `key_finding`.
- `unresolved_gaps`: a list of remaining gaps.

If `research_status` is not `verified`, the stock cannot be upgraded to a core
buy, `买入观察`, `正T`, or `反T`. The action must either be defensive,
observation-only, or explicitly ask for the missing source. User confirmation
can correct a classification, but it must still be recorded as
`user_confirmed_pending_source` until a Go report, official filing, or
independent web source confirms the thesis quality.

For AI-cycle candidates, `verified` means the latest available source check
supports the current AI story fit and chain role. A stale Go report can support
a research question, but it cannot by itself close a fresh trade-relevant gate.

## Required Action Format

Every explicit action must use this shape:

```text
标的 / 动作 / 触发条件 / 价格或指标区间 / 仓位上限 / 底仓保护 /
失效条件 / 禁止操作条件 / 证据缺口 / 操作逻辑 / 原因分类 /
明日关注信息 / 板块调研校验 / 分支决策点 / 执行步骤
```

Allowed action labels:

- `买入观察`
- `卖出/减仓`
- `正T`
- `反T`
- `不操作`
- `等待补证据`

## T Terminology

Use the user's convention consistently:

- `正T` means buy first, then sell. It is suitable only when the stock first
  pulls back to a confirmed support/buy zone and later rebounds. Because A
  shares are T+1, the later sell leg must use pre-existing available shares,
  not the shares bought that day.
- `反T` means sell first, then buy back. It is suitable when a holding first
  spikes into a sell zone, fails to hold strength, and later pulls back to a
  confirmed buyback zone.

Every T action must explicitly name its sequence as `先买后卖` or `先卖后买`.
A sell-first plan must not be labeled `正T`; a buy-first plan must not be
labeled `反T`.

## Required Logic Fields

Every item in `20_做T策略.md`, `30_短线机会.md`, and
`40_明日操作计划.md` must explain the cause of the advice. A recommendation is
incomplete if it only says what to do.

Required structured fields:

- `logic_summary`: one concise explanation of why this action is recommended.
- `reason_category`: the primary reason, such as `标的逻辑`, `资金面`,
  `技术面`, `板块情绪`, `交易制度`, `证据不足`, or `组合管理`.
- `tomorrow_watch`: the exact information to watch tomorrow.
- `research_check`: the per-stock sector and thesis verification described
  above.
- `trade_nodes`: for T actions, a list of concrete intraday buy/sell nodes.
  Each node must include the time/condition, observed signal, price or
  indicator zone, action, share count, and what cancels that node.
- `decision_points`: a list of branch points. Each item must state the
  observed factor, what confirms the action, what negates it, and what to do.
- `execution_steps`: the concrete step-by-step operation plan for tomorrow.

If a user asks "why", the answer must distinguish whether the issue is the
company/sector logic, funding and crowding, technical price action, T+1 or
position constraints, missing evidence, or portfolio concentration.

Every trade in `10_操作复盘.md` must also be reviewed one by one. Each `trades`
item must include:

- `trade_point_review`: whether the actual buy/sell point was good or poor.
- `reasonableness`: a plain judgment such as `合理`, `合理但不彻底`, or
  `交易点尚可，组合纪律不合理`.
- `review_detail`: why the trade was or was not reasonable.
- `improvement`: the exact rule or habit to improve next time.

For buy-side trades, each `trades` item must also include:

- `signal_origin`: whether the trade came from own research, monitor signal,
  entry card, secondary platform, emotion compensation, risk reduction, or
  unknown origin.
- `pre_trade_plan_status`: `approved_entry_card`, `existing_t_plan`,
  `risk_reduction`, `no_card_violation`, or `plan_deviation`.
- `secondary_source_influence`: `none`, `x`, `xueqiu`, `ant_fortune`,
  `other_secondary`, or `not_clear`.
- `entry_card_id`: the matching approved card, or `NONE` when the trade had no
  card.
- `violation_fix`: required when the buy was unplanned, plan-deviating, unknown
  origin, emotion-driven, or influenced by a secondary platform.

## A-share Trading Constraints

- Respect A-share T+1 constraints.
- Long-position T plans must protect the base position.
- A plan must state whether available shares are enough for the proposed
  intraday action.
- Do not rely on low-confidence screenshot readings for an explicit action.
- Treat screenshot conflicts as blockers for the dependent action until they
  are reconciled through the Evidence Completion Gate or user confirmation.

## Short-term Screener Seed

Initialize short-term reviews with this rule set:

- auction gain between 1% and 5%;
- auction amount above 10 million CNY;
- turnover rate above 2%;
- floating market cap above 5 billion CNY;
- moving averages in bullish alignment;
- current AI/main-uptrend research may include main board, ChiNext, and STAR
  Market names; exclude ST, Beijing Stock Exchange, and new stocks unless the
  user explicitly changes the rule.

Then apply `research_system/selection_strategy.md`. In the current strategy,
candidates that map directly to the AI development mega-cycle get priority,
especially AI PCB, CPO/optical modules, optical preform/high-spec fiber,
high-speed interconnect, AI server/switch hardware, liquid cooling, power, and
other verified bottleneck nodes. Market heat alone is not enough; the candidate
must have current AI story fit, chain-position evidence, a product/customer
route, or right-side market confirmation. Company-level revenue, order, margin,
cash-flow, or H1 evidence becomes a high-weight upgrade gate once the concept is
in performance realization.

The short/mid-term trading universe is no longer limited to accelerating
main-uptrend breakouts. A core or leader stock with a strong verified thesis can
also be a trading object when it is in a healthy sideways consolidation:
shrinking volume, support not broken, moving averages repaired or converging,
sector logic still intact, and either a breakout trigger or support-reclaim
trigger is defined. Sideways consolidation is not a buy reason by itself; it is
only eligible after the thesis, leader status, risk/reward, position limit, and
invalidation are explicit.

## Role Contracts

Roles are reasoning boundaries. One Codex instance may perform all roles.

| Role | Primary output | Job |
|---|---|---|
| Orchestrator | all files | Keep scope, enforce gates, decide when evidence is insufficient. |
| Screenshot Reader | `01_截图识别台账.md` | Extract structured facts from screenshots and mark uncertainty. |
| Trade Replayer | `10_操作复盘.md` | Reconstruct holdings, trades, P&L, and decision quality. |
| T-Strategy Analyst | `20_做T策略.md` | Produce long-position T actions with base-position protection. |
| Short-Term Screener | `30_短线机会.md` | Review auction/hotspot candidates and reject weak setups. |
| Risk Auditor | `99_漏洞审计.md` | Attack every action and mark unresolved evidence gaps. |
| Market Mapper | `60_市场横向对比.md` | Compare A-share horizontal strength and US overnight mapping without turning market heat into buy permission. |
| Synthesis Lead | `40_明日操作计划.md` | Convert evidence-backed findings into next-day plans. |

## Confidence Loop

For every strategy or implementation plan, ask:

> Are we factually 100% confident in this strategy?

If not, list loopholes, add fixes or guardrails, and narrow the claim. In this
project, 100% confidence means no known loophole is hidden; it never means a
market result is guaranteed.

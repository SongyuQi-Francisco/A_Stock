# A_Stock Right-Side Factor Review Loop

Started: 2026-06-22T01:07:59+0800

Objective: use Claude MCP to review and approve the missing right-side monitor
factors for sector strength, stock-vs-sector relative strength, and capital
retreat. The factors are not allowed to pass until Claude returns
`approval_score >= 95`.

## Round 1 (2026-06-22T01:07:59+0800)

### Assessment Summary

- Reviewer: Claude via `mcp__claude_review.review`
- Model: `claude-opus-4-8`
- Thread: `d8680111-e2c6-4eb0-8e95-62c7b05c39c2`
- Score: `61/100`
- Verdict: `revise`
- Status: not approved

### Key Criticisms

- Staleness must use trading days rather than calendar days.
- Sector percentiles must be computed from one pinned source/captured_at
  cross-section with minimum N and deterministic tie handling.
- Sector alias resolution must be explicit and versioned.
- Thresholds must be centralized and non-conflicting.
- Mid-zone take-profit/T-sell must not allow price-only triggers.
- Undefined field references and intraday feed provenance must be fixed.

### Reviewer Raw Response

<details>
<summary>Click to expand full reviewer response</summary>

```json
{
  "approval_score": 61,
  "approved": false,
  "verdict": "revise",
  "required_changes": [
    "Define 'source_day' precisely (monitor evaluation trading day vs data trading_day) and the wall-clock evaluation timestamp used for all future-row filtering. With today=2026-06-22, factor_snapshots ends 2026-06-18 (4 calendar days stale) and industry_fund_flow ends 2026-06-19 (3 days stale); under the 2-day rule ALL offensive/T-buy gates would be blocked today. State this explicitly and confirm intended behavior, or the loop is non-functional on current data.",
    "Change all staleness windows from 'calendar days' to 'trading days' (or define an explicit market-calendar/weekend-aware rule). A 2-calendar-day window wrongly invalidates Friday data on Monday.",
    "Pin the industry fund-flow cross-section to a SINGLE source_status (e.g. akshare_ths_industry_fund_flow) before computing percentiles. Mixing sources/captured_at in one cross-section makes percentiles incomparable. Specify dedup rule: one row per industry_key at the chosen target_day+captured_at+source.",
    "Specify a minimum cross-section size N (e.g. >=20 industries) for percentile validity; below N, mark sector factors low-confidence and block offensive/T-buy. Define the exact percentile method (rank/(N-1)*100, tie handling = average rank).",
    "Provide the concrete, versioned sector alias normalization table mapping watchlist buckets / factor JSON sector strings -> industry_fund_flow_snapshots industry_name. A1 is unimplementable without it; undefined aliases silently fall to 'unmatched' and degrade coverage.",
    "Specify exact JSON key path(s) inside source_snapshot_json for A1(ii) sector/theme resolution, and apply identical date discipline (no future trading_day rows).",
    "Resolve undefined data references: 'capital_flow_main_net_inflow' (C1) is NOT in the listed factor_keys; market_sentiment fields 'breadth_ratio' and 'main_uptrend_confirmed' (C1) are not confirmed in market_sentiment_snapshots schema. Either map to confirmed columns/keys or drop those components.",
    "Specify the intraday 5m data source (table + fields for close, close_position, volume ratio) used in B4/C1. It is not in any listed table; confirm it comes from the live monitor feed and define its own staleness check.",
    "Consolidate thresholds into ONE source-of-truth table. B4 (T-buy sector>=55/stockRS>=55) conflicts with C3 (T-buy needs sector>=70/stockRS>=65 under retreat) and with D4 test (70/65). Make the conditional thresholds explicit and non-overlapping.",
    "Close the take-profit/T-sell mid-zone gap: B4 only constrains the >=70/>=70 case. Define behavior for scores between the pass thresholds and <70 so price-alone take-profit can never fire (consistent with the existing 'no fire on price alone' test). State the rule across the full score range.",
    "State the current default min_stop_loss_reasons baseline so 'lower by 1, never below 4' is meaningful (if default is already 4 the rule is a no-op).",
    "Fix the A5 day-over-day drop comparison to use same-source, same-time-of-day (or daily close) snapshots; otherwise a drop computed across different captured_at/sources is spurious.",
    "Define rotation_snapshots usage explicitly: since it ends 2026-06-15 (stale), forbid it from satisfying offensive/T-buy gates; allowed only as labeled low-confidence context with evidence_gap."
  ],
  "recommended_thresholds": {
    "sector_strength_pass_offensive": 60,
    "sector_strength_strong": 70,
    "stock_rs_pass": 55,
    "stock_rs_strong": 65,
    "tbuy_sector_min_normal": 55,
    "tbuy_stockrs_min_normal": 55,
    "tbuy_sector_min_under_retreat": 70,
    "tbuy_stockrs_min_under_retreat": 65,
    "takeprofit_block_zone_both": 70,
    "capital_retreat_flag_score": 65,
    "capital_retreat_min_components": 3,
    "sector_strength_min_components": 3,
    "stock_rs_min_components": 4,
    "staleness_window_trading_days": 2,
    "min_cross_section_size_N": 20,
    "min_stop_loss_reasons_floor": 4
  },
  "loopholes": [
    "Future/stale leakage: no defined evaluation timestamp; 'latest <= source_day' without a wall-clock bound can still admit rows captured after the simulated decision time during backtests.",
    "Cross-section contamination: percentiles computed over mixed source_status/captured_at rows are not comparable, inflating or deflating sector_*_pctile.",
    "Small-N percentiles: with few industries in a snapshot, percentiles are near-meaningless yet would pass the >=60 gate.",
    "Alias gap: unspecified normalization means many real holdings resolve to 'unmatched', silently disabling higher-level gates rather than failing loud.",
    "Undefined factor/field references (capital_flow_main_net_inflow, breadth_ratio, main_uptrend_confirmed, 5m fields) risk runtime KeyErrors or silent 0-fills that bias capital_retreat_score.",
    "Mid-zone take-profit: scores between thresholds let price-only take-profit slip through, contradicting the stated invariant.",
    "Threshold inconsistency across B4/C3/D4 allows ambiguous gate evaluation and potential bypass.",
    "Correlated retreat conditions in A5 double-count (score<45 implies low pctiles), making sector_retreat_flag trip too easily and over-loosen stop-loss reasons.",
    "Day-over-day drop across heterogeneous captured_at can fabricate a >=20 drop.",
    "Overclaim risk: 'complete factor loop' language; D3 guards it but the score/flag naming may imply predictive certainty in Discord output.",
    "Calendar-day staleness across weekends wrongly invalidates fresh Friday data."
  ],
  "implementation_notes": [
    "Centralize a single resolve_sector_snapshot(source_day, now_ts) that returns (target_day, captured_at, source_status, rows, N, stale_flag) and have all A-factors consume it to guarantee one cross-section.",
    "Implement a market_calendar.trading_days_between() helper for all staleness checks; avoid datetime day subtraction.",
    "Build percentile with scipy-free deterministic ranking: rank ascending, pctile = (rank-1)/(N-1)*100, average ties; document direction explicitly (desc means higher raw -> higher pctile).",
    "Externalize the sector alias map as a versioned config file (e.g. config/sector_aliases.yaml) with a coverage test counting unmatched watchlist buckets.",
    "Validate factor_key existence at startup; fail-closed (treat as missing component, log) rather than silent 0.",
    "Emit factor_context with explicit provenance: each component -> {value, source_key, data_date, captured_at, source_status, used:bool, omitted_reason}.",
    "Make all gate thresholds read from one thresholds module so tests and runtime share constants.",
    "Have defensive stop-loss path read current min_stop_loss_reasons from existing config and assert floor=4 in code.",
    "Tag every Discord field with candidate-only language and a data-freshness stamp (data_date, staleness=fresh/stale) so reviewers see staleness at a glance."
  ],
  "tests_required": [
    "Given today/source_day where factor_snapshots and industry data are >2 trading days old, assert all offensive/T-buy gates blocked and evidence_gap set; defensive hard breakdown can still alert.",
    "Future-dated sector and factor rows (trading_day/captured_at > evaluation ts) are excluded from selection and percentile computation.",
    "Cross-section built from a single source_status only; rows from other sources at same target_day are excluded; dedup to one row per industry.",
    "Percentile correctness: known small fixture verifies exact pctile values, tie averaging, and desc direction.",
    "Min-N guard: N below threshold marks low-confidence and blocks offensive/T-buy.",
    "Alias mapping: watchlist bucket -> industry_name resolves; unknown bucket yields sector_context_status=unmatched and blocks offensive/T-buy with evidence_gap.",
    "Weekend boundary: Friday data evaluated on following Monday is NOT stale under trading-day rule.",
    "T-buy blocked when sector_strength or stock_rs missing/stale; passes only at sector>=70, stockRS>=65, retreat=false, 5m reclaim present.",
    "Take-profit does not fire on price zone alone for the full score range, including mid-zone (e.g. sector=62, stockRS=58) and the >=70/>=70 case without distribution evidence.",
    "sector_retreat_flag true lowers min_stop_loss_reasons by exactly 1 but never below 4, and cannot emit a sell without price/trend/volume breakdown.",
    "capital_retreat_score: missing/undefined components contribute 0, are listed, and flag requires >=3 observed components AND score>=65.",
    "positive_ratio missing -> weights renormalized, not filled with 50; component count enforced.",
    "Threshold consistency: a single fixture run asserts B4/C3 conditional thresholds agree with the centralized thresholds table (no contradictory pass/block)."
  ]
}
```

</details>

### Actions Taken

- Recorded the failed review.
- Confirmed `market_sentiment_snapshots` includes `breadth_ratio` and
  `main_uptrend_confirmed`.
- Confirmed `factor_snapshots` includes `capital_flow_main_net_inflow`.

### Status

Continuing to Round 2 after revising the factor contract.

## Round 2 - Claude Opus 4.8 Review

- `thread_id`: `d8680111-e2c6-4eb0-8e95-62c7b05c39c2`
- `job_id`: `3ae5ec6cd7c34a6490e361e947d4e5c3`
- `model`: `claude-opus-4-8`
- `approval_score`: `89`
- `verdict`: `revise`

<details>
<summary>Raw reviewer response</summary>

```json
{
  "approval_score": 89,
  "approved": false,
  "verdict": "revise",
  "critical_blockers": [
    "Unverified data references still asserted as 'confirmed': market_sentiment_snapshots.breadth_ratio and market_sentiment_snapshots.main_uptrend_confirmed were never shown in the provided DB schema (only row count/date range), and factor_key 'capital_flow_main_net_inflow' is not in the confirmed key list. Add a startup schema/key existence validation plus a test, and define graceful behavior (omit component, list in missing_components) if absent. As written, code could KeyError or silently misread.",
    "Alias/override target industry_name values are not validated to actually exist in industry_fund_flow_snapshots.industry_name. Several overrides target names that may not be THS fund-flow industries (e.g. '军工装备', '非金属材料', '计算机设备', '光学光电子', '专用设备'). An override pointing to a non-existent industry_name silently degrades to no cross-section match and fails sector factors without an 'unmatched' label. Require a test asserting every bucket_aliases.industry_name and symbol_overrides value is present in the latest akshare_ths_industry_fund_flow cross-section.",
    "Ambiguous units/definitions can produce price-proximity-only behavior: 'price_vs_avg_pct <= 0.1' does not state whether 0.1 means 0.1 percentage points or 10%; 'volume_ratio >= 2.0' and '5m volume ratio >= 1.10' do not define the baseline (prior bar vs N-day average vs same-time historical); close_position formula is undefined. These feed capital_retreat distribution evidence, the one gate that converts price zone into a sell — leaving them undefined risks unsafe near-price signals."
  ],
  "required_changes": [
    "Add explicit DB-schema validation step and tests for market_sentiment_snapshots.breadth_ratio, market_sentiment_snapshots.main_uptrend_confirmed, and factor_key 'capital_flow_main_net_inflow'; specify fail-open-to-missing (component omitted, not 0-with-claim) when absent.",
    "Add test (and a build-time linter) that every alias/override industry_name resolves to a real industry_name present in industry_fund_flow_snapshots for the akshare_ths_industry_fund_flow source; fail loudly otherwise.",
    "Define price_vs_avg_pct units precisely (recommend: percent above MA in percentage points, threshold <= 0.1 means within/below 0.1pp of avg line) and define volume_ratio baselines for both the live and 5m cases.",
    "Define close_position formula explicitly: (close - low) / (high - low), with guard for high==low (treat as neutral 0.5 or omit).",
    "Specify that the stop-loss reduce-by-one path requires a VALID stock_relative_strength_score (< 45). A missing/invalid/stale RS must never satisfy '< 45' and must never reduce min_stop_loss_reasons (fail closed).",
    "Clarify resolution order step 2 determinism for multi-theme bucket text (e.g. text containing both 'PCB' and '光模块'): state that bucket_aliases array order is authoritative and document it, plus a test for an intentionally ambiguous bucket.",
    "State join semantics for capital_flow_main_net_inflow / market_xsec_* factor_score lookups: they must be the row for the monitored symbol at the selected trading_day, no cross-symbol leakage."
  ],
  "loopholes": [
    "Holiday gap: weekday-only trading_days_between can mark genuinely stale data as fresh across exchange holidays (and vice versa). Acceptable as interim per contract, but add a TODO guard/alert and a test stub for when the real calendar lands.",
    "Override-to-nonexistent-industry silently bypasses the 'unmatched' fail-closed path because resolution 'succeeds' at alias stage but yields an empty sector cross-section — needs the existence test above.",
    "Capital_retreat distribution component depends on undefined volume_ratio baseline; an attacker-like data condition (low absolute volume but high ratio vs a tiny baseline) could trip distribution and convert price zone into a sell.",
    "Missing/invalid stock_relative_strength_score treated implicitly as <45 would loosen stop-loss reason count — must be explicitly blocked.",
    "stock_flow_weak relying on an unverified factor_key with an OR fallback could quietly always use the fallback, making the 'capital_flow_main_net_inflow' branch dead/untested."
  ],
  "threshold_feedback": {
    "central_table": "Good: single source of truth, sensible separation of pass vs strong and normal vs under-retreat T-buy.",
    "price_vs_avg_pct": "Ambiguous magnitude/units — must be pinned before approval.",
    "volume_ratio_2.0_and_1.10": "Baselines undefined; thresholds are meaningless until baseline is specified.",
    "sector_retreat_two_group_rule": "Independent-group design is sound and reduces double counting; deterioration 90-minute time-of-day window is reasonable.",
    "stop_loss_floor_4": "Correct, but reduction precondition must require valid RS data.",
    "take_profit_strong_subset": "Stricter subset (capital_retreat_flag or 5m volume fade) for >=70/>=70 is appropriate and closes the price-only path."
  },
  "implementation_risks": [
    "Centralize a single resolve_sector_cross_section() returning rows+N+provenance so all sector factors share one snapshot; assert one source_status and one captured_at.",
    "Validate factor_keys and sentiment columns at startup; treat absence as omitted component with omitted_reason, never silent 0 that still counts.",
    "Add a config-lint that cross-checks alias/override industry_name values against a recent industry_fund_flow_snapshots distinct set as part of CI/test.",
    "Ensure per-symbol factor_score lookups filter by symbol AND selected trading_day to avoid stale/other-symbol leakage.",
    "Guard percentile for N==1 and high==low close_position to avoid divide-by-zero.",
    "Make Discord summary render stale/missing/unmatched explicitly so reviewers never read an incomplete factor loop as complete."
  ],
  "tests_required_delta": [
    "Schema/key existence tests for breadth_ratio, main_uptrend_confirmed, and capital_flow_main_net_inflow; and behavior test that their absence omits the component (not 0) and sets missing_components.",
    "Test that every bucket_aliases.industry_name and symbol_overrides value exists in industry_fund_flow_snapshots for source akshare_ths_industry_fund_flow; fail loudly on any missing name (explicitly cover 军工装备, 非金属材料, 计算机设备, 光学光电子, 专用设备).",
    "Test override pointing to a valid alias but empty/zero-row cross-section yields fail-closed sector factors with a clear status, not a silent pass.",
    "Test that missing/invalid/stale stock_relative_strength_score does NOT reduce min_stop_loss_reasons.",
    "Test volume_ratio baseline definition and price_vs_avg_pct unit on a fixture so price_volume_distribution cannot trip on near-price-only data.",
    "Test close_position formula including high==low degenerate bar.",
    "Test ambiguous multi-theme bucket text resolves deterministically by alias array order.",
    "Test that the capital_flow_main_net_inflow primary branch (not just the fallback) is exercised when the key exists."
  ],
  "short_rationale": "v2 resolves the round-1 structural issues (time discipline, single sector cross-section, percentile formula, trading-session staleness, central thresholds, full-range no-price-only take-profit, versioned alias map, rotation fallback). It is close. Remaining blockers are real, not cosmetic: three asserted 'confirmed' data references are still unverified against the provided schema, alias/override target industry names are not validated to exist in the THS fund-flow set (a silent fail-open), and several capital-retreat distribution definitions (price_vs_avg_pct units, volume_ratio baselines, close_position) remain ambiguous enough to permit near-price-only sell evidence. Plus missing-RS could loosen stop-loss. Fix these with concrete validation tests and definitions and v3 should clear 95."
}
```

</details>

### Actions Taken

- Confirmed via SQLite schema that `market_sentiment_snapshots` has
  `breadth_ratio` and `main_uptrend_confirmed`.
- Confirmed via SQLite that `factor_snapshots` contains
  `capital_flow_main_net_inflow` and the required market/sector xsec keys.
- Confirmed via SQLite that the v1 alias/override industry names exist in the
  latest `akshare_ths_industry_fund_flow` universe.
- Revised the factor contract to v3.

### Status

Continuing to Round 3 with Claude Opus 4.8. Target remains
`approval_score >= 95`.

## Round 3 - Claude Opus 4.8 Review

- `thread_id`: `d8680111-e2c6-4eb0-8e95-62c7b05c39c2`
- `job_id`: `a6e4d86f65dd4a4dac678affed3aec38`
- `model`: `claude-opus-4-8`
- `approval_score`: `94`
- `verdict`: `revise`

<details>
<summary>Raw reviewer response</summary>

```json
{
  "approval_score": 94,
  "approved": false,
  "verdict": "revise",
  "critical_blockers": [],
  "required_changes": [
    "Quantify the qualitative phrases inside the sell/T-sell distribution triggers, because they are the exact gate that converts a price location into a sell candidate and are currently non-numeric: (a) shrink_rally 'price ... near session high' — define the numeric band (e.g. last_price >= 0.99 * session_high, or within X bps of session high); (b) 5m_volume_fade 'latest 5m close is not expanding away from the location' — define numerically (e.g. latest_5m_close <= prior_5m_close, or gain over prior 5m close < Y%); (c) 'price is in take-profit/T-sell location' — define the precise rule that establishes 'location' (zone boundary / pct of target) so it is reproducible and testable.",
    "Add a test asserting shrink_rally and 5m_volume_fade cannot fire when their newly-quantified numeric conditions are unmet, including a benign strong-uptrend consolidation near session high on normal volume (must NOT produce a sell candidate).",
    "Document live_volume_ratio vendor-baseline semantics as a pinned assumption: state which vendor field/definition is used and that a vendor definition change requires re-review, since the 2.0 threshold meaning depends on it."
  ],
  "loopholes": [
    "shrink_rally is, in the non-strong score range, a sufficient standalone distribution trigger but 'near session high' is undefined — an overly loose numeric band could fire premature sell candidates on healthy low-volume drift near highs. It is not price-only (volume_ratio<=0.80 required), so this is a tuning/ambiguity concern, not a hard safety breach, but must be pinned before approval.",
    "5m_volume_fade 'not expanding away from the location' is interpretable; without a numeric definition two implementations could diverge on the same bar.",
    "live_volume_ratio depends on an external vendor's same-time baseline; if the vendor silently redefines it, the 2.0/price_volume_distribution gate shifts. Disclosed as vendor field but should be pinned."
  ],
  "threshold_feedback": {
    "price_vs_avg_pct": "Now unambiguous (percentage points, <=0.1 below/at avg). Good.",
    "latest_5m_volume_ratio": "Clear baseline (mean of six prior completed bars, omitted if <6 bars). Good.",
    "close_position": "Formula and high==low guard correct.",
    "5m_reclaim": "close_position>=0.60 OR volume>=1.10 is acceptable given it is gated behind sector/RS T-buy thresholds.",
    "take_profit_strong_subset": "Restricting >=70/>=70 to capital_retreat_flag or 5m_volume_fade is sound and closes the price-only path for strong names.",
    "shrink_rally / 5m_volume_fade": "Need numeric definition of 'near session high', 'not expanding away', and 'location' before these can be considered safe and testable.",
    "stop_loss_reduction": "Correctly gated on valid+fresh RS<45 and sector_retreat_flag; floor 4 preserved."
  },
  "implementation_risks": [
    "Vendor live_volume_ratio definition drift could change price_volume_distribution behavior without code change; pin and assert in startup validation if the field/source is detectable.",
    "Weekday-only trading_days_between overcounts sessions across exchange holidays, which errs conservative (data looks more stale -> fail closed), so it is safe-directional; keep the exchange-calendar TODO and a test stub for when it lands.",
    "Ensure the quantified 'location' rule for take-profit/T-sell reuses the existing price-zone logic in right_side_watchpool.py rather than introducing a second, divergent zone definition.",
    "Startup validation must run before the first rule evaluation each session and re-validate if the DB rolls to a new day mid-session, since the universe is date-dependent."
  ],
  "tests_required_delta": [
    "Numeric shrink_rally test: passes only within the defined session-high band and volume<=0.80; benign near-high normal-volume consolidation produces no sell candidate.",
    "Numeric 5m_volume_fade test: fires only when the quantified 'not expanding' condition AND volume<=0.80 AND close_position<=0.55 hold; a bar expanding away from location does not trigger.",
    "Location-definition test: a price strictly outside the take-profit/T-sell location cannot produce a sell/T-sell candidate regardless of intraday distribution flags.",
    "Mid-session DB day-rollover test: startup validation re-runs and gates fail closed if a newly selected day lacks required keys/columns."
  ],
  "short_rationale": "v3 closes every v2 blocker: DB evidence verifies the previously-unverified columns/keys, mandatory fail-closed startup validation is added, alias/override industry names are validated against the 90-name THS universe with invalid_industry_alias handling, factor lookups are symbol/day scoped, and intraday units/baselines (price_vs_avg_pct, latest_5m_volume_ratio, close_position with high==low guard) plus the missing-RS stop-loss guard are now precise. No data-leakage, no price-only sell, and no overclaim remain. The only items keeping this below 95 are three residual ambiguous thresholds embedded in the sell/T-sell distribution triggers — shrink_rally 'near session high', 5m_volume_fade 'not expanding away', and the 'take-profit/T-sell location' definition — which are non-numeric and therefore not yet fully reproducible/testable. Pin those numerically with the matching tests and v4 clears >=95. I cannot certify 100% no-known-loophole while these qualitative sell-gate terms remain undefined."
}
```

</details>

### Actions Taken

- Revised the factor contract to v4.
- Pinned `live_volume_ratio` to Eastmoney `f10` and required re-review if the
  vendor definition changes.
- Quantified take-profit/T-sell `location`, `5m_volume_fade`, and
  `shrink_rally`.
- Added numeric tests for location, fade, shrink rally, vendor ratio omission,
  and validation re-run.

### Status

Continuing to Round 4 with Claude Opus 4.8. Target remains
`approval_score >= 95`.

## Round 4 - Claude Opus 4.8 Review

- `thread_id`: `d8680111-e2c6-4eb0-8e95-62c7b05c39c2`
- `job_id`: `dd8aacf31cb94bb7afb91434e5c6f817`
- `model`: `claude-opus-4-8`
- `approval_score`: `96`
- `verdict`: `approve`

<details>
<summary>Raw reviewer response</summary>

```json
{
  "approval_score": 96,
  "approved": true,
  "verdict": "approve",
  "critical_blockers": [],
  "required_changes": [],
  "loopholes": [
    "Residual, non-blocking: location is established as a universal necessary condition by the principle 'price zone is only a location, never sufficient', but v4 now embeds location=true explicitly inside 5m_volume_fade and shrink_rally while capital_retreat_flag and avg_line_fade_plus_weak_5m_close do not restate it. This is safe only if the implementation enforces location as a global precondition for every take-profit/T-sell candidate. Make that explicit in one place so a future refactor cannot let capital_retreat_flag (which can reach >=65 from flow/sector/market-context/weak_close without any price-zone condition) emit a sell/T-sell candidate outside the location floor.",
    "Residual, non-blocking: 'price loses average line' in avg_line_fade_plus_weak_5m_close should be pinned numerically (last_price < avg_price, i.e. price_vs_avg_pct < 0) for parity with the other now-numeric triggers and to remove interpretation drift.",
    "Residual, non-blocking: weekday-only trading_days_between still ignores exchange holidays. The error direction is conservative (overcounts sessions -> data looks more stale -> fail closed), so it cannot create an unsafe fresh-when-stale pass, but keep the exchange-calendar TODO."
  ],
  "threshold_feedback": {
    "sell_location_retest_buffer_pct_0.3": "Reasonable; correctly prevents a stale earlier session high from keeping location=true after price falls farther than the buffer.",
    "near_session_high_band_pct_0.3": "Tight band; combined with volume_fade_max_5m_ratio and mandatory location, shrink_rally can no longer fire on healthy near-high drift.",
    "not_expanding_5m_max_gain_pct_0.15": "Sensible non-expansion tolerance; pairs correctly with close_position<=0.55 and volume<=0.80.",
    "volume_fade_max_5m_ratio_0.8": "Consistent across 5m_volume_fade and shrink_rally; good single source of truth.",
    "location_floor_formula": "Reuses take_profit_level/zone_pct and t_sell_level/zone_pct rather than introducing a divergent zone definition. Correct.",
    "strong_name_subset": "Unchanged and correct: only capital_retreat_flag or 5m_volume_fade for >=70/>=70; shrink_rally excluded for strong names."
  },
  "implementation_risks": [
    "Pin and assert the Eastmoney f10 quote field mapping at startup where detectable; if provider != eastmoney or f10 missing, the live-volume component must omit (already specified) and the omission must be logged so reviewers see why distribution evidence is unavailable.",
    "Confirm session_high source is the live intraday quote-feed session high for evaluation_day only (no carryover), since both location-retest and shrink_rally depend on it.",
    "Verify the global location precondition is enforced in a single shared function used by take-profit and T-sell paths to avoid the per-flag/embedded-location inconsistency noted above.",
    "Re-validation on session start and on source/industry day rollover must complete before the first rule fires; guard against a race where a rule evaluates against a half-rolled universe."
  ],
  "tests_required_delta": [
    "Add a test asserting capital_retreat_flag=true alone cannot emit a take-profit/T-sell candidate when last_price is below the location floor by more than sell_location_retest_buffer_pct (locks the universal-location precondition).",
    "Add a test pinning avg_line_fade_plus_weak_5m_close to last_price < avg_price AND close_position <= 0.45 AND location=true.",
    "Add a session_high integrity test ensuring prior-day highs never leak into today's location/shrink_rally evaluation."
  ],
  "short_rationale": "v4 closes the three residual v3 blockers I named: shrink_rally, 5m_volume_fade, and 'location' are now fully numeric with explicit thresholds and dedicated tests, and the stale-high-cannot-hold-location guard plus benign near-high consolidation test directly remove the price-only/ambiguity risk in the sell path. live_volume_ratio is pinned to Eastmoney f10 with fail-closed omission and mandatory re-review on definition change. All prior-round safeguards (DB/startup validation, alias-existence with invalid_industry_alias, symbol/day-scoped lookups, no-future-rows, trading-session staleness fail-closed, single-source N>=20 cross-section, deterministic percentiles, full-range no-price-only take-profit/T-sell, strong-name subset, valid/fresh-RS-only stop-loss reduction, candidate-only wording) remain intact. I find no remaining hidden loophole that permits data leakage, price-only sells, stale-as-fresh passes, or overclaim, so this clears the >=95 bar. The three residual items are genuine but non-blocking consistency refinements (make location an explicit universal precondition, numerically pin avg_line_fade, holiday-calendar TODO) and can be folded into implementation without re-review. Per project framing I certify no known unsafe loophole remains under the candidate-signal-only boundary; this explicitly does not guarantee market outcomes, and the documented non-blocking refinements should still be implemented."
}
```

</details>

### Status

Claude Opus 4.8 approved the factor contract at `96/100`. Implementation may
proceed, with the three non-blocking consistency refinements folded into code.

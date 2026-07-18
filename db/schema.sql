PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS trading_days (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  account_name TEXT NOT NULL DEFAULT '兴业',
  market_context TEXT,
  emotion_state TEXT,
  daily_summary TEXT,
  review_status TEXT NOT NULL DEFAULT 'draft',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(trading_day, account_name)
);

CREATE TABLE IF NOT EXISTS screenshot_facts (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  account_name TEXT NOT NULL DEFAULT '兴业',
  batch_id TEXT,
  screenshot_type TEXT,
  recognized_at TEXT,
  symbols_json TEXT NOT NULL DEFAULT '[]',
  fields_json TEXT NOT NULL DEFAULT '{}',
  confidence REAL,
  unclear_fields_json TEXT NOT NULL DEFAULT '[]',
  source_note TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (trading_day, account_name) REFERENCES trading_days(trading_day, account_name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS information_leads (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  account_name TEXT NOT NULL DEFAULT '兴业',
  lead_id TEXT NOT NULL,
  source_type TEXT,
  source_title TEXT,
  source_url_or_path TEXT,
  captured_at TEXT,
  raw_claim TEXT,
  claimed_symbols_json TEXT NOT NULL DEFAULT '[]',
  claimed_theme TEXT,
  verification_question TEXT,
  verification_status TEXT,
  source_quality TEXT,
  next_step TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(trading_day, account_name, lead_id),
  FOREIGN KEY (trading_day, account_name) REFERENCES trading_days(trading_day, account_name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS research_tasks (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  account_name TEXT NOT NULL DEFAULT '兴业',
  task_id TEXT NOT NULL,
  priority TEXT,
  task_source TEXT,
  linked_ids_json TEXT NOT NULL DEFAULT '[]',
  symbols_json TEXT NOT NULL DEFAULT '[]',
  chain_node TEXT,
  research_question TEXT,
  required_evidence_json TEXT NOT NULL DEFAULT '[]',
  source_routes_json TEXT NOT NULL DEFAULT '[]',
  output_target TEXT,
  status TEXT,
  next_decision TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(trading_day, account_name, task_id),
  FOREIGN KEY (trading_day, account_name) REFERENCES trading_days(trading_day, account_name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS entry_cards (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  account_name TEXT NOT NULL DEFAULT '兴业',
  card_id TEXT NOT NULL,
  symbol TEXT,
  name TEXT,
  source_lead_ids_json TEXT NOT NULL DEFAULT '[]',
  thesis TEXT,
  status TEXT,
  position_budget TEXT,
  invalidation TEXT,
  forbidden_conditions TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(trading_day, account_name, card_id),
  FOREIGN KEY (trading_day, account_name) REFERENCES trading_days(trading_day, account_name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS evidence_reviews (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  account_name TEXT NOT NULL DEFAULT '兴业',
  agenda_id TEXT NOT NULL,
  evidence_id TEXT NOT NULL,
  symbol TEXT,
  name TEXT,
  status TEXT,
  source_title TEXT,
  source_path_or_url TEXT,
  checked_at TEXT,
  key_finding TEXT,
  impact TEXT,
  note TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(trading_day, account_name, agenda_id, evidence_id),
  FOREIGN KEY (trading_day, account_name) REFERENCES trading_days(trading_day, account_name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS account_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  account_name TEXT NOT NULL DEFAULT '兴业',
  total_assets REAL,
  available_cash REAL,
  position_value REAL,
  daily_pnl REAL,
  total_pnl REAL,
  position_ratio REAL,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(trading_day, account_name),
  FOREIGN KEY (trading_day, account_name) REFERENCES trading_days(trading_day, account_name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS investment_accounts (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  account_name TEXT NOT NULL UNIQUE,
  account_type TEXT NOT NULL DEFAULT 'manual_holding_account',
  strategy_profile TEXT,
  base_currency TEXT NOT NULL DEFAULT 'CNY',
  target_allocation_json TEXT NOT NULL DEFAULT '{}',
  risk_policy_json TEXT NOT NULL DEFAULT '{}',
  source_note TEXT,
  status TEXT NOT NULL DEFAULT 'active',
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS positions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  account_name TEXT NOT NULL DEFAULT '兴业',
  symbol TEXT,
  name TEXT,
  quantity REAL,
  available_quantity REAL,
  cost_price REAL,
  current_price REAL,
  market_value REAL,
  pnl REAL,
  pnl_ratio REAL,
  holding_type TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (trading_day, account_name) REFERENCES trading_days(trading_day, account_name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS position_calibrations (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  account_name TEXT NOT NULL DEFAULT '兴业',
  symbol TEXT NOT NULL,
  name TEXT,
  calibrated_sector TEXT,
  strategy_bucket TEXT,
  confidence TEXT,
  evidence_route TEXT,
  note TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(trading_day, account_name, symbol),
  FOREIGN KEY (trading_day, account_name) REFERENCES trading_days(trading_day, account_name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS trades (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  account_name TEXT NOT NULL DEFAULT '兴业',
  trade_time TEXT,
  symbol TEXT,
  name TEXT,
  side TEXT,
  price REAL,
  quantity REAL,
  amount REAL,
  fee REAL,
  source_batch_id TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (trading_day, account_name) REFERENCES trading_days(trading_day, account_name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS t_strategy_actions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  account_name TEXT NOT NULL DEFAULT '兴业',
  symbol TEXT,
  name TEXT,
  action TEXT,
  trigger_condition TEXT,
  price_or_indicator_range TEXT,
  position_limit TEXT,
  base_position_protection TEXT,
  invalidation TEXT,
  forbidden_conditions TEXT,
  evidence_gap TEXT,
  execution_status TEXT,
  result_review TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (trading_day, account_name) REFERENCES trading_days(trading_day, account_name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS short_term_candidates (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  account_name TEXT NOT NULL DEFAULT '兴业',
  symbol TEXT,
  name TEXT,
  auction_gain_pct REAL,
  auction_amount REAL,
  turnover_rate_pct REAL,
  float_market_cap REAL,
  ma_alignment TEXT,
  is_st INTEGER,
  is_star_market INTEGER,
  is_new_stock INTEGER,
  selected_reason TEXT,
  reject_reason TEXT,
  action_plan TEXT,
  result TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (trading_day, account_name) REFERENCES trading_days(trading_day, account_name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS daily_action_plans (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  account_name TEXT NOT NULL DEFAULT '兴业',
  symbol TEXT,
  name TEXT,
  action TEXT,
  trigger_condition TEXT,
  price_or_indicator_range TEXT,
  position_limit TEXT,
  base_position_protection TEXT,
  invalidation TEXT,
  forbidden_conditions TEXT,
  evidence_gap TEXT,
  priority TEXT,
  risk_level TEXT,
  status TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (trading_day, account_name) REFERENCES trading_days(trading_day, account_name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS loophole_audits (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  account_name TEXT NOT NULL DEFAULT '兴业',
  question TEXT,
  loophole TEXT,
  fix_or_guardrail TEXT,
  status TEXT,
  severity TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (trading_day, account_name) REFERENCES trading_days(trading_day, account_name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS monitor_rules (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  target_day TEXT NOT NULL,
  account_name TEXT NOT NULL DEFAULT '兴业',
  source_day TEXT NOT NULL,
  source_kind TEXT NOT NULL,
  source_table TEXT NOT NULL,
  source_id INTEGER NOT NULL,
  symbol TEXT,
  name TEXT,
  action TEXT,
  priority TEXT,
  reason_category TEXT,
  status TEXT NOT NULL DEFAULT 'active',
  rule_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(target_day, account_name, source_kind, source_id)
);

CREATE TABLE IF NOT EXISTS signal_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  target_day TEXT NOT NULL,
  rule_id INTEGER,
  symbol TEXT,
  name TEXT,
  signal_key TEXT NOT NULL,
  signal_type TEXT,
  message TEXT,
  quote_json TEXT NOT NULL DEFAULT '{}',
  sent_to_discord INTEGER NOT NULL DEFAULT 0,
  delivery_status TEXT NOT NULL DEFAULT 'pending',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(target_day, rule_id, signal_key),
  FOREIGN KEY (rule_id) REFERENCES monitor_rules(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS sync_runs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_key TEXT NOT NULL UNIQUE,
  trading_day TEXT,
  account_name TEXT NOT NULL DEFAULT '兴业',
  source TEXT NOT NULL,
  sync_type TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'running',
  started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  finished_at TEXT,
  rows_inserted INTEGER NOT NULL DEFAULT 0,
  rows_updated INTEGER NOT NULL DEFAULT 0,
  summary_json TEXT NOT NULL DEFAULT '{}',
  error TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS raw_ingest_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT,
  account_name TEXT NOT NULL DEFAULT '兴业',
  source TEXT NOT NULL,
  source_kind TEXT NOT NULL,
  external_id TEXT NOT NULL,
  captured_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  payload_json TEXT NOT NULL DEFAULT '{}',
  checksum TEXT NOT NULL,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(source, source_kind, external_id, checksum)
);

CREATE TABLE IF NOT EXISTS rotation_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  target_day TEXT NOT NULL,
  captured_at TEXT NOT NULL,
  market TEXT NOT NULL,
  group_key TEXT NOT NULL,
  basket_key TEXT NOT NULL,
  basket_name TEXT NOT NULL,
  symbols_json TEXT NOT NULL DEFAULT '[]',
  quote_count INTEGER NOT NULL DEFAULT 0,
  avg_pct_change REAL,
  median_pct_change REAL,
  positive_ratio REAL,
  total_amount REAL,
  leader_json TEXT NOT NULL DEFAULT '{}',
  laggard_json TEXT NOT NULL DEFAULT '{}',
  source_status TEXT NOT NULL DEFAULT 'ok',
  source_note TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS factor_definitions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  factor_key TEXT NOT NULL UNIQUE,
  factor_name TEXT NOT NULL,
  factor_group TEXT NOT NULL,
  factor_type TEXT NOT NULL DEFAULT 'number',
  data_source TEXT NOT NULL DEFAULT 'local_factor_dictionary',
  description TEXT,
  operators_json TEXT NOT NULL DEFAULT '["gte","lte","between","rank_desc","rank_asc"]',
  enabled INTEGER NOT NULL DEFAULT 1,
  sort_order INTEGER NOT NULL DEFAULT 0,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS factor_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  symbol TEXT NOT NULL,
  name TEXT,
  factor_key TEXT NOT NULL,
  factor_value REAL,
  factor_value_text TEXT,
  factor_score REAL,
  source_status TEXT NOT NULL DEFAULT 'local_seed',
  source_snapshot_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(trading_day, symbol, factor_key)
);

CREATE TABLE IF NOT EXISTS quant_screener_runs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_date TEXT NOT NULL,
  query_json TEXT NOT NULL DEFAULT '{}',
  matched_count INTEGER NOT NULL DEFAULT 0,
  result_symbols_json TEXT NOT NULL DEFAULT '[]',
  source_status TEXT NOT NULL DEFAULT 'local',
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS market_sentiment_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  target_day TEXT NOT NULL,
  captured_at TEXT NOT NULL,
  sentiment_score REAL,
  regime_key TEXT,
  regime_label TEXT,
  main_uptrend_confirmed INTEGER NOT NULL DEFAULT 0,
  confirmation_passed_count INTEGER,
  breadth_ratio REAL,
  limit_up_count INTEGER,
  limit_down_count INTEGER,
  strong_theme_count INTEGER,
  weak_theme_count INTEGER,
  position_ratio REAL,
  source_status TEXT NOT NULL DEFAULT 'local_market_sentiment_snapshot',
  source_note TEXT,
  cards_json TEXT NOT NULL DEFAULT '[]',
  components_json TEXT NOT NULL DEFAULT '[]',
  risk_flags_json TEXT NOT NULL DEFAULT '[]',
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(target_day, captured_at, source_status)
);

CREATE TABLE IF NOT EXISTS industry_fund_flow_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  target_day TEXT NOT NULL,
  captured_at TEXT NOT NULL,
  industry_key TEXT NOT NULL,
  industry_name TEXT NOT NULL,
  net_inflow REAL,
  main_net_inflow REAL,
  total_amount REAL,
  avg_pct_change REAL,
  positive_ratio REAL,
  source_status TEXT NOT NULL DEFAULT 'derived_from_rotation',
  source_note TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(target_day, captured_at, industry_key)
);

CREATE TABLE IF NOT EXISTS watchlist_quote_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  trading_day TEXT NOT NULL,
  captured_at TEXT NOT NULL,
  symbol TEXT NOT NULL,
  name TEXT,
  last_price REAL,
  pct_change REAL,
  amount REAL,
  quote_state TEXT NOT NULL DEFAULT 'local_snapshot',
  source_tags_json TEXT NOT NULL DEFAULT '[]',
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(trading_day, captured_at, symbol)
);

CREATE TABLE IF NOT EXISTS rotation_signals (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  target_day TEXT NOT NULL,
  captured_at TEXT NOT NULL,
  state TEXT NOT NULL,
  headline TEXT,
  high_ai_score REAL,
  low_tech_score REAL,
  us_ai_score REAL,
  us_low_tech_score REAL,
  evidence_state TEXT,
  action_bias TEXT,
  observation_guide_json TEXT NOT NULL DEFAULT '[]',
  loopholes_json TEXT NOT NULL DEFAULT '[]',
  delivery_status TEXT NOT NULL DEFAULT 'preview',
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS research_reports (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  report_key TEXT NOT NULL UNIQUE,
  report_date TEXT NOT NULL,
  title TEXT NOT NULL,
  theme TEXT,
  status TEXT,
  decision TEXT,
  summary TEXT,
  source_path TEXT,
  source_url TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS research_report_metrics (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  report_id INTEGER NOT NULL,
  metric_key TEXT NOT NULL,
  label TEXT NOT NULL,
  value TEXT,
  unit TEXT,
  sort_order INTEGER NOT NULL DEFAULT 0,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(report_id, metric_key),
  FOREIGN KEY (report_id) REFERENCES research_reports(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS research_report_assets (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  report_id INTEGER NOT NULL,
  bucket TEXT,
  symbol TEXT,
  name TEXT,
  role TEXT,
  signal_status TEXT,
  action_state TEXT,
  leader_label TEXT,
  evidence_ids_json TEXT NOT NULL DEFAULT '[]',
  notes TEXT,
  sort_order INTEGER NOT NULL DEFAULT 0,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (report_id) REFERENCES research_reports(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS research_report_evidence (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  report_id INTEGER NOT NULL,
  evidence_id TEXT NOT NULL,
  source_type TEXT,
  source_url TEXT,
  claim TEXT,
  summary TEXT,
  confidence TEXT,
  limitations TEXT,
  tickers_json TEXT NOT NULL DEFAULT '[]',
  themes_json TEXT NOT NULL DEFAULT '[]',
  sort_order INTEGER NOT NULL DEFAULT 0,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(report_id, evidence_id),
  FOREIGN KEY (report_id) REFERENCES research_reports(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS research_report_loopholes (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  report_id INTEGER NOT NULL,
  loophole TEXT NOT NULL,
  fix_or_guardrail TEXT,
  status TEXT,
  severity TEXT,
  sort_order INTEGER NOT NULL DEFAULT 0,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (report_id) REFERENCES research_reports(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS watchlist_groups (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  group_name TEXT NOT NULL UNIQUE,
  sort_order INTEGER NOT NULL DEFAULT 0,
  note TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS watchlist_items (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  symbol TEXT NOT NULL,
  name TEXT,
  group_id INTEGER NOT NULL,
  source TEXT,
  thesis TEXT,
  priority TEXT,
  industry_bucket TEXT,
  strategy_bucket TEXT,
  watch_status TEXT NOT NULL DEFAULT 'watching',
  evidence_state TEXT NOT NULL DEFAULT 'unverified',
  added_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  fields_json TEXT NOT NULL DEFAULT '{}',
  UNIQUE(symbol, group_id),
  FOREIGN KEY (group_id) REFERENCES watchlist_groups(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS ai_matrix_sessions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id TEXT NOT NULL UNIQUE,
  title TEXT,
  mode TEXT NOT NULL DEFAULT 'decision_matrix',
  real_time_search INTEGER NOT NULL DEFAULT 0,
  selected_date TEXT,
  status TEXT NOT NULL DEFAULT 'active',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  fields_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS ai_matrix_messages (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id TEXT NOT NULL,
  role TEXT NOT NULL,
  content TEXT NOT NULL,
  intent_json TEXT NOT NULL DEFAULT '{}',
  result_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (session_id) REFERENCES ai_matrix_sessions(session_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS ai_matrix_tasks (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  task_id TEXT NOT NULL UNIQUE,
  session_id TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'completed',
  question TEXT NOT NULL,
  intent_json TEXT NOT NULL DEFAULT '{}',
  result_json TEXT NOT NULL DEFAULT '{}',
  cost_points INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (session_id) REFERENCES ai_matrix_sessions(session_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS app_settings (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  setting_key TEXT NOT NULL UNIQUE,
  setting_value_json TEXT NOT NULL DEFAULT '{}',
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS qimen_wallet (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  balance_points INTEGER NOT NULL DEFAULT 300,
  frozen_points INTEGER NOT NULL DEFAULT 0,
  total_recharge_points INTEGER NOT NULL DEFAULT 300,
  total_spent_points INTEGER NOT NULL DEFAULT 0,
  wallet_status TEXT NOT NULL DEFAULT 'active',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS qimen_sessions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id TEXT NOT NULL UNIQUE,
  question_type TEXT,
  question_goal TEXT,
  question_summary TEXT,
  calendar_type TEXT,
  time_input TEXT,
  current_stage TEXT,
  output_preference TEXT,
  mode TEXT,
  status TEXT NOT NULL DEFAULT 'success',
  input_json TEXT NOT NULL DEFAULT '{}',
  result_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS qimen_jobs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id TEXT NOT NULL UNIQUE,
  session_id TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'success',
  mode TEXT,
  run_mode TEXT,
  charge_plan TEXT,
  charge_points INTEGER NOT NULL DEFAULT 0,
  progress_text TEXT,
  error_message TEXT,
  started_at TEXT,
  finished_at TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  fields_json TEXT NOT NULL DEFAULT '{}',
  FOREIGN KEY (session_id) REFERENCES qimen_sessions(session_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS qimen_billing (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id TEXT,
  job_id TEXT,
  change_type TEXT NOT NULL,
  points INTEGER NOT NULL DEFAULT 0,
  balance_after INTEGER NOT NULL DEFAULT 0,
  frozen_after INTEGER NOT NULL DEFAULT 0,
  remark TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS qimen_redeem_codes (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  code TEXT NOT NULL UNIQUE,
  batch_no TEXT NOT NULL,
  points INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'unused',
  used_username TEXT,
  used_at TEXT,
  remark TEXT,
  void_reason TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  fields_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS local_users (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  username TEXT NOT NULL UNIQUE,
  display_name TEXT,
  is_admin INTEGER NOT NULL DEFAULT 0,
  is_active INTEGER NOT NULL DEFAULT 1,
  is_permanent INTEGER NOT NULL DEFAULT 1,
  expires_at TEXT,
  device_limit INTEGER NOT NULL DEFAULT 1,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  fields_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS subscription_payments (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  order_no TEXT NOT NULL UNIQUE,
  username TEXT,
  contact TEXT,
  payment_order_tail TEXT,
  product_id TEXT,
  product_name TEXT,
  product_category TEXT,
  price REAL NOT NULL DEFAULT 0,
  quantity INTEGER NOT NULL DEFAULT 1,
  total_price REAL NOT NULL DEFAULT 0,
  payment_channel TEXT,
  delivery_method TEXT,
  status TEXT NOT NULL DEFAULT 'pending',
  admin_note TEXT,
  snapshot_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS admin_logs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  action TEXT NOT NULL,
  target_type TEXT,
  target_id TEXT,
  note TEXT,
  fields_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_screenshot_facts_day ON screenshot_facts(trading_day);
CREATE INDEX IF NOT EXISTS idx_information_leads_day_status ON information_leads(trading_day, verification_status);
CREATE INDEX IF NOT EXISTS idx_research_tasks_day_status ON research_tasks(trading_day, status);
CREATE INDEX IF NOT EXISTS idx_research_tasks_day_priority ON research_tasks(trading_day, priority);
CREATE INDEX IF NOT EXISTS idx_entry_cards_day_symbol ON entry_cards(trading_day, symbol);
CREATE INDEX IF NOT EXISTS idx_entry_cards_day_status ON entry_cards(trading_day, status);
CREATE INDEX IF NOT EXISTS idx_positions_day_symbol ON positions(trading_day, symbol);
CREATE INDEX IF NOT EXISTS idx_trades_day_symbol ON trades(trading_day, symbol);
CREATE INDEX IF NOT EXISTS idx_t_actions_day_symbol ON t_strategy_actions(trading_day, symbol);
CREATE INDEX IF NOT EXISTS idx_short_candidates_day_symbol ON short_term_candidates(trading_day, symbol);
CREATE INDEX IF NOT EXISTS idx_action_plans_day_symbol ON daily_action_plans(trading_day, symbol);
CREATE INDEX IF NOT EXISTS idx_loopholes_day ON loophole_audits(trading_day);
CREATE INDEX IF NOT EXISTS idx_monitor_rules_day_symbol ON monitor_rules(target_day, symbol);
CREATE INDEX IF NOT EXISTS idx_signal_events_day_symbol ON signal_events(target_day, symbol);
CREATE INDEX IF NOT EXISTS idx_qimen_sessions_created ON qimen_sessions(created_at);
CREATE INDEX IF NOT EXISTS idx_qimen_jobs_session ON qimen_jobs(session_id, created_at);
CREATE INDEX IF NOT EXISTS idx_qimen_billing_created ON qimen_billing(created_at);
CREATE INDEX IF NOT EXISTS idx_qimen_redeem_codes_status ON qimen_redeem_codes(status, batch_no);
CREATE INDEX IF NOT EXISTS idx_subscription_payments_status ON subscription_payments(status, created_at);
CREATE INDEX IF NOT EXISTS idx_admin_logs_created ON admin_logs(created_at);
CREATE INDEX IF NOT EXISTS idx_rotation_snapshots_day_group ON rotation_snapshots(target_day, group_key, captured_at);
CREATE INDEX IF NOT EXISTS idx_rotation_signals_day ON rotation_signals(target_day, captured_at);
CREATE INDEX IF NOT EXISTS idx_factor_definitions_group ON factor_definitions(factor_group, enabled, sort_order);
CREATE INDEX IF NOT EXISTS idx_factor_snapshots_day_symbol ON factor_snapshots(trading_day, symbol);
CREATE INDEX IF NOT EXISTS idx_quant_screener_runs_date ON quant_screener_runs(run_date, created_at);
CREATE INDEX IF NOT EXISTS idx_market_sentiment_snapshots_day ON market_sentiment_snapshots(target_day, captured_at);
CREATE INDEX IF NOT EXISTS idx_industry_flow_day_name ON industry_fund_flow_snapshots(target_day, industry_name, captured_at);
CREATE INDEX IF NOT EXISTS idx_watchlist_quote_day_symbol ON watchlist_quote_snapshots(trading_day, symbol, captured_at);
CREATE INDEX IF NOT EXISTS idx_research_reports_date ON research_reports(report_date);
CREATE INDEX IF NOT EXISTS idx_research_assets_report_bucket ON research_report_assets(report_id, bucket);
CREATE INDEX IF NOT EXISTS idx_research_evidence_report ON research_report_evidence(report_id, evidence_id);
CREATE INDEX IF NOT EXISTS idx_watchlist_items_symbol ON watchlist_items(symbol);
CREATE INDEX IF NOT EXISTS idx_watchlist_items_group ON watchlist_items(group_id, watch_status);
CREATE INDEX IF NOT EXISTS idx_watchlist_items_priority_industry ON watchlist_items(priority, industry_bucket, watch_status);
CREATE INDEX IF NOT EXISTS idx_ai_matrix_messages_session ON ai_matrix_messages(session_id, created_at);
CREATE INDEX IF NOT EXISTS idx_ai_matrix_tasks_session ON ai_matrix_tasks(session_id, created_at);

function drawAssetChart() {
  const canvas = document.getElementById("assetChart");
  if (!canvas) return;
  const series = JSON.parse(canvas.dataset.series || "[]").filter(row => row.total_assets !== null);
  const ctx = canvas.getContext("2d");
  const width = canvas.clientWidth;
  const height = canvas.height;
  canvas.width = width * window.devicePixelRatio;
  canvas.height = height * window.devicePixelRatio;
  ctx.scale(window.devicePixelRatio, window.devicePixelRatio);
  ctx.clearRect(0, 0, width, height);

  if (series.length === 0) {
    ctx.fillStyle = "#66736f";
    ctx.font = "13px -apple-system, BlinkMacSystemFont, Segoe UI, sans-serif";
    ctx.fillText("暂无资产曲线数据", 12, 28);
    return;
  }

  const pad = 24;
  const values = series.map(row => Number(row.total_assets));
  const min = Math.min(...values);
  const max = Math.max(...values);
  const span = Math.max(max - min, 1);

  ctx.strokeStyle = "#dce3df";
  ctx.lineWidth = 1;
  ctx.beginPath();
  ctx.moveTo(pad, height - pad);
  ctx.lineTo(width - pad, height - pad);
  ctx.stroke();

  ctx.strokeStyle = "#0f766e";
  ctx.lineWidth = 2;
  ctx.beginPath();
  values.forEach((value, index) => {
    const x = pad + (index / Math.max(values.length - 1, 1)) * (width - pad * 2);
    const y = pad + (1 - (value - min) / span) * (height - pad * 2);
    if (index === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  });
  ctx.stroke();

  ctx.fillStyle = "#15201d";
  values.forEach((value, index) => {
    const x = pad + (index / Math.max(values.length - 1, 1)) * (width - pad * 2);
    const y = pad + (1 - (value - min) / span) * (height - pad * 2);
    ctx.beginPath();
    ctx.arc(x, y, 3, 0, Math.PI * 2);
    ctx.fill();
  });
}

function initPageAutoRefresh() {
  const panel = document.querySelector("[data-market-auto-refresh='enabled'], [data-watchlist-auto-refresh='enabled']");
  if (!panel) return;
  const refreshUrl = panel.dataset.refreshUrl;
  const seconds = Math.max(30, Number(panel.dataset.refreshSeconds || 60));
  if (!refreshUrl || !Number.isFinite(seconds)) return;

  const countdown = panel.querySelector("[data-refresh-countdown]");
  let remaining = seconds;
  const updateCountdown = () => {
    if (countdown) countdown.textContent = String(Math.max(0, remaining));
  };
  updateCountdown();

  window.setInterval(() => {
    remaining -= 1;
    updateCountdown();
  }, 1000);
  window.setTimeout(() => {
    window.location.assign(refreshUrl);
  }, seconds * 1000);
}

function initMarketLiveStream() {
  const panel = document.querySelector("[data-market-live-stream='enabled']");
  if (!panel) return;
  const streamUrl = panel.dataset.streamUrl;
  if (!streamUrl) return;

  const state = panel.querySelector("[data-market-stream-state]");
  const eventName = panel.querySelector("[data-market-stream-event]");
  const updated = panel.querySelector("[data-market-stream-updated]");
  const detail = panel.querySelector("[data-market-stream-detail]");
  const setText = (node, text) => {
    if (node) node.textContent = text;
  };
  const describeEvent = (name, payload) => {
    if (name === "snapshot") {
      const summary = payload.summary || {};
      const regime = summary.market_regime || {};
      return `市场状态 ${regime.label || "-"}，状态分 ${summary.market_score ?? "-"}，涨停/跌停 ${summary.limit_distribution?.limit_up_count ?? 0}/${summary.limit_distribution?.limit_down_count ?? 0}`;
    }
    if (name === "quote_consensus") {
      const summary = payload.summary || {};
      return `行情共识：已验证 ${summary.validated ?? 0}，单源较弱 ${summary.weak ?? 0}，缺源 ${summary.missing ?? 0}，不一致 ${summary.mismatch ?? 0}`;
    }
    if (name === "audit") {
      const readable = payload.readable_summary || {};
      return readable.conclusion || "截面审计事件已收到。";
    }
    if (name === "done") {
      return "推送观察完成；如需继续观察，可重新开启或使用页面轮询。";
    }
    return payload.boundary || "推送观察事件已收到。";
  };

  const handlePayload = (name, payload, source) => {
    setText(eventName, name === "quote_consensus" ? "行情共识" : name === "snapshot" ? "市场摘要" : name === "audit" ? "截面审计" : name);
    setText(updated, `事件 ${payload.event_id ?? "-"} · ${new Date().toLocaleTimeString()}`);
    setText(detail, describeEvent(name, payload));
    if (name === "done") {
      setText(state, "推送完成");
      if (source) source.close();
    }
  };
  const parseSseText = (text) => text
    .split(/\n\n+/)
    .map((block) => {
      const lines = block.split(/\n/);
      const nameLine = lines.find((line) => line.startsWith("event:"));
      const dataLine = lines.find((line) => line.startsWith("data:"));
      if (!nameLine || !dataLine) return null;
      let payload = {};
      try {
        payload = JSON.parse(dataLine.slice(5).trim() || "{}");
      } catch (_error) {
        payload = {};
      }
      return {name: nameLine.slice(6).trim(), payload};
    })
    .filter(Boolean);

  if (window.EventSource) {
    setText(state, "推送已连接");
    const source = new EventSource(streamUrl);
    ["meta", "snapshot", "quote_consensus", "audit", "done"].forEach((name) => {
      source.addEventListener(name, (event) => {
        let payload = {};
        try {
          payload = JSON.parse(event.data || "{}");
        } catch (_error) {
          payload = {};
        }
        handlePayload(name, payload, source);
      });
    });
    source.onerror = () => {
      setText(state, "推送中断");
      setText(detail, "推送连接中断；可改用页面轮询或手动刷新截面审计。");
      source.close();
    };
    return;
  }

  if (!window.fetch) {
    setText(state, "推送不可用");
    setText(detail, "当前浏览器不支持 EventSource 或 fetch；可改用页面轮询。");
    return;
  }
  setText(state, "推送读取中");
  fetch(streamUrl)
    .then((response) => response.text())
    .then((text) => {
      parseSseText(text).forEach((item) => handlePayload(item.name, item.payload, null));
    })
    .catch(() => {
      setText(state, "推送中断");
      setText(detail, "推送连接中断；可改用页面轮询或手动刷新截面审计。");
    });
}

function initWatchlistLiveStream() {
  const panel = document.querySelector("[data-watchlist-live-stream='enabled']");
  if (!panel) return;
  const streamUrl = panel.dataset.streamUrl;
  if (!streamUrl) return;

  const state = panel.querySelector("[data-watchlist-stream-state]");
  const eventName = panel.querySelector("[data-watchlist-stream-event]");
  const updated = panel.querySelector("[data-watchlist-stream-updated]");
  const detail = panel.querySelector("[data-watchlist-stream-detail]");
  const setText = (node, text) => {
    if (node) node.textContent = text;
  };
  const describeEvent = (name, payload) => {
    if (name === "snapshot") {
      const summary = payload.summary || {};
      return `自选 ${summary.group_label || "全部"}，队列 ${summary.queue_total ?? 0}，本次推送 ${summary.stream_item_count ?? 0} 个，行情状态 ${summary.quote_state || "-"}`;
    }
    if (name === "quote_consensus") {
      const readable = payload.readable_summary || {};
      const summary = payload.summary || {};
      return `${readable.conclusion || "行情共识事件已收到。"} 已核验 ${summary.validated ?? 0}，需复核 ${(summary.weak ?? 0) + (summary.missing ?? 0) + (summary.mismatch ?? 0)}`;
    }
    if (name === "action_cards") {
      const summary = payload.summary || {};
      return `行动卡：${summary.item_count ?? 0} 个标的，${summary.card_count ?? 0} 张卡；只导向核验和交易前检查。`;
    }
    if (name === "done") {
      return "自选推送观察完成；如需继续观察，可重新开启或使用页面轮询。";
    }
    return payload.boundary || "自选推送观察事件已收到。";
  };

  const handlePayload = (name, payload, source) => {
    setText(eventName, name === "quote_consensus" ? "行情共识" : name === "snapshot" ? "自选摘要" : name === "action_cards" ? "行动卡" : name);
    setText(updated, `事件 ${payload.event_id ?? "-"} · ${new Date().toLocaleTimeString()}`);
    setText(detail, describeEvent(name, payload));
    if (name === "done") {
      setText(state, "推送完成");
      if (source) source.close();
    }
  };
  const parseSseText = (text) => text
    .split(/\n\n+/)
    .map((block) => {
      const lines = block.split(/\n/);
      const nameLine = lines.find((line) => line.startsWith("event:"));
      const dataLine = lines.find((line) => line.startsWith("data:"));
      if (!nameLine || !dataLine) return null;
      let payload = {};
      try {
        payload = JSON.parse(dataLine.slice(5).trim() || "{}");
      } catch (_error) {
        payload = {};
      }
      return {name: nameLine.slice(6).trim(), payload};
    })
    .filter(Boolean);

  if (window.EventSource) {
    setText(state, "推送已连接");
    const source = new EventSource(streamUrl);
    ["meta", "snapshot", "quote_consensus", "action_cards", "done"].forEach((name) => {
      source.addEventListener(name, (event) => {
        let payload = {};
        try {
          payload = JSON.parse(event.data || "{}");
        } catch (_error) {
          payload = {};
        }
        handlePayload(name, payload, source);
      });
    });
    source.onerror = () => {
      setText(state, "推送中断");
      setText(detail, "推送连接中断；可改用页面轮询或手动刷新行情共识。");
      source.close();
    };
    return;
  }

  if (!window.fetch) {
    setText(state, "推送不可用");
    setText(detail, "当前浏览器不支持 EventSource 或 fetch；可改用页面轮询。");
    return;
  }
  setText(state, "推送读取中");
  fetch(streamUrl)
    .then((response) => response.text())
    .then((text) => {
      parseSseText(text).forEach((item) => handlePayload(item.name, item.payload, null));
    })
    .catch(() => {
      setText(state, "推送中断");
      setText(detail, "推送连接中断；可改用页面轮询或手动刷新行情共识。");
    });
}

function initSectorLiveStream() {
  const panel = document.querySelector("[data-sector-live-stream='enabled']");
  if (!panel) return;
  const streamUrl = panel.dataset.streamUrl;
  if (!streamUrl) return;

  const state = panel.querySelector("[data-sector-stream-state]");
  const eventName = panel.querySelector("[data-sector-stream-event]");
  const updated = panel.querySelector("[data-sector-stream-updated]");
  const detail = panel.querySelector("[data-sector-stream-detail]");
  const setText = (node, text) => {
    if (node) node.textContent = text;
  };
  const describeEvent = (name, payload) => {
    if (name === "panorama") {
      const summary = payload.summary || {};
      return `行业全景：${summary.filtered_count ?? summary.item_count ?? 0} 项，分组 ${summary.group_count ?? 0} 个，上涨/下跌 ${summary.total_up_count ?? 0}/${summary.total_down_count ?? 0}`;
    }
    if (name === "live_components") {
      const readable = payload.readable_summary || {};
      const summary = payload.summary || {};
      return `${readable.conclusion || "行业成分审计事件已收到。"} 行业 ${summary.filtered_industry_count ?? summary.industry_count ?? 0} 个，成分 ${summary.component_count ?? 0} 个。`;
    }
    if (name === "action_cards") {
      const summary = payload.summary || {};
      return `行动卡：${summary.item_count ?? 0} 个行业，${summary.card_count ?? 0} 张卡；只导向成分审计、筛选器、研报和交易门禁。`;
    }
    if (name === "done") {
      return "行业推送观察完成；如需继续观察，可重新开启或手动刷新成分审计。";
    }
    return payload.boundary || "行业推送观察事件已收到。";
  };

  const handlePayload = (name, payload, source) => {
    setText(eventName, name === "panorama" ? "行业全景" : name === "live_components" ? "成分审计" : name === "action_cards" ? "行动卡" : name);
    setText(updated, `事件 ${payload.event_id ?? "-"} · ${new Date().toLocaleTimeString()}`);
    setText(detail, describeEvent(name, payload));
    if (name === "done") {
      setText(state, "推送完成");
      if (source) source.close();
    }
  };
  const parseSseText = (text) => text
    .split(/\n\n+/)
    .map((block) => {
      const lines = block.split(/\n/);
      const nameLine = lines.find((line) => line.startsWith("event:"));
      const dataLine = lines.find((line) => line.startsWith("data:"));
      if (!nameLine || !dataLine) return null;
      let payload = {};
      try {
        payload = JSON.parse(dataLine.slice(5).trim() || "{}");
      } catch (_error) {
        payload = {};
      }
      return {name: nameLine.slice(6).trim(), payload};
    })
    .filter(Boolean);

  if (window.EventSource) {
    setText(state, "推送已连接");
    const source = new EventSource(streamUrl);
    ["meta", "panorama", "live_components", "action_cards", "done"].forEach((name) => {
      source.addEventListener(name, (event) => {
        let payload = {};
        try {
          payload = JSON.parse(event.data || "{}");
        } catch (_error) {
          payload = {};
        }
        handlePayload(name, payload, source);
      });
    });
    source.onerror = () => {
      setText(state, "推送中断");
      setText(detail, "推送连接中断；可改用手动刷新成分审计。");
      source.close();
    };
    return;
  }

  if (!window.fetch) {
    if ((state?.textContent || "").includes("连接中")) {
      setText(state, "推送不可用");
      setText(detail, "当前浏览器不支持 EventSource 或 fetch；可改用手动刷新成分审计。");
    }
    return;
  }
  setText(state, "推送读取中");
  fetch(streamUrl)
    .then((response) => response.text())
    .then((text) => {
      parseSseText(text).forEach((item) => handlePayload(item.name, item.payload, null));
    })
    .catch(() => {
      setText(state, "推送中断");
      setText(detail, "推送连接中断；可改用手动刷新成分审计。");
    });
}

function initStockChartLiveStream() {
  const panel = document.querySelector("[data-stock-chart-live-stream='enabled']");
  if (!panel) return;
  const streamUrl = panel.dataset.streamUrl;
  if (!streamUrl) return;

  const state = panel.querySelector("[data-stock-stream-state]");
  const eventName = panel.querySelector("[data-stock-stream-event]");
  const updated = panel.querySelector("[data-stock-stream-updated]");
  const detail = panel.querySelector("[data-stock-stream-detail]");
  const setText = (node, text) => {
    if (node) node.textContent = text;
  };
  const describeEvent = (name, payload) => {
    if (name === "snapshot") {
      const summary = payload.summary || {};
      return `个股 ${summary.symbol || "-"} ${summary.name || ""}，样本 ${summary.sample_points ?? 0}，分时 ${summary.minute_count ?? 0}，数据质量 ${summary.data_health_label || "-"}`;
    }
    if (name === "quote_consensus") {
      const readable = payload.readable_summary || {};
      const summary = payload.summary || {};
      return `${readable.conclusion || "行情共识事件已收到。"} 已验证 ${summary.validated ?? 0}，需复核 ${(summary.weak ?? 0) + (summary.missing ?? 0) + (summary.mismatch ?? 0)}`;
    }
    if (name === "kline_audit") {
      const summary = payload.summary || {};
      return `K线审计：${summary.status_label || "-"}，样本 ${summary.point_count ?? 0} 条；只做数据质量核验。`;
    }
    if (name === "forward_returns") {
      const summary = payload.summary || {};
      return `前向复盘：${summary.total ?? 0} 项历史回放；不代表未来收益或交易许可。`;
    }
    if (name === "done") {
      return "个股推送观察完成；如需继续观察，可重新开启或手动刷新行情/K线。";
    }
    return payload.boundary || "个股推送观察事件已收到。";
  };

  const handlePayload = (name, payload, source) => {
    setText(eventName, name === "quote_consensus" ? "行情共识" : name === "snapshot" ? "个股摘要" : name === "kline_audit" ? "K线审计" : name === "forward_returns" ? "前向复盘" : name);
    setText(updated, `事件 ${payload.event_id ?? "-"} · ${new Date().toLocaleTimeString()}`);
    setText(detail, describeEvent(name, payload));
    if (name === "done") {
      setText(state, "推送完成");
      if (source) source.close();
    }
  };
  const parseSseText = (text) => text
    .split(/\n\n+/)
    .map((block) => {
      const lines = block.split(/\n/);
      const nameLine = lines.find((line) => line.startsWith("event:"));
      const dataLine = lines.find((line) => line.startsWith("data:"));
      if (!nameLine || !dataLine) return null;
      let payload = {};
      try {
        payload = JSON.parse(dataLine.slice(5).trim() || "{}");
      } catch (_error) {
        payload = {};
      }
      return {name: nameLine.slice(6).trim(), payload};
    })
    .filter(Boolean);

  if (window.EventSource) {
    setText(state, "推送已连接");
    const source = new EventSource(streamUrl);
    ["meta", "snapshot", "quote_consensus", "kline_audit", "forward_returns", "done"].forEach((name) => {
      source.addEventListener(name, (event) => {
        let payload = {};
        try {
          payload = JSON.parse(event.data || "{}");
        } catch (_error) {
          payload = {};
        }
        handlePayload(name, payload, source);
      });
    });
    source.onerror = () => {
      setText(state, "推送中断");
      setText(detail, "推送连接中断；可改用手动刷新行情共识或真实K线审计。");
      source.close();
    };
    return;
  }

  if (!window.fetch) {
    if ((state?.textContent || "").includes("连接中")) {
      setText(state, "推送不可用");
      setText(detail, "当前浏览器不支持 EventSource 或 fetch；可改用手动刷新行情共识或真实K线审计。");
    }
    return;
  }
  setText(state, "推送读取中");
  fetch(streamUrl)
    .then((response) => response.text())
    .then((text) => {
      parseSseText(text).forEach((item) => handlePayload(item.name, item.payload, null));
    })
    .catch(() => {
      setText(state, "推送中断");
      setText(detail, "推送连接中断；可改用手动刷新行情共识或真实K线审计。");
    });
}

function initScreenerLiveStream() {
  const panel = document.querySelector("[data-screener-live-stream='enabled']");
  if (!panel) return;
  const streamUrl = panel.dataset.streamUrl;
  if (!streamUrl) return;

  const state = panel.querySelector("[data-screener-stream-state]");
  const eventName = panel.querySelector("[data-screener-stream-event]");
  const updated = panel.querySelector("[data-screener-stream-updated]");
  const detail = panel.querySelector("[data-screener-stream-detail]");
  const setText = (node, text) => {
    if (node) node.textContent = text;
  };
  const describeEvent = (name, payload) => {
    if (name === "preflight") {
      return `${payload.state_label || payload.source_status_label || "预检"}：${payload.source_status_detail || "已收到筛选预检事件。"}`;
    }
    if (name === "snapshot") {
      const summary = payload.summary || {};
      return `${summary.source_pool_label || "筛选池"}命中 ${summary.match_count ?? 0} 个，展示 ${summary.shown_count ?? 0} 个；只进入观察和核验。`;
    }
    if (name === "matches") {
      const summary = payload.summary || {};
      return `命中列表：${summary.match_count ?? 0} 个候选，本次推送 ${summary.shown_count ?? 0} 个；不代表可买。`;
    }
    if (name === "action_cards") {
      const summary = payload.summary || {};
      return `行动卡：${summary.item_count ?? 0} 个标的，${summary.card_count ?? 0} 张卡；只导向证据包和交易前检查。`;
    }
    if (name === "done") {
      return "筛选推送观察完成；如需继续观察，可重新开启或调整筛选条件。";
    }
    return payload.boundary || "筛选推送观察事件已收到。";
  };

  const handlePayload = (name, payload, source) => {
    setText(eventName, name === "preflight" ? "筛选预检" : name === "snapshot" ? "候选快照" : name === "matches" ? "命中列表" : name === "action_cards" ? "行动卡" : name);
    setText(updated, `事件 ${payload.event_id ?? "-"} · ${new Date().toLocaleTimeString()}`);
    setText(detail, describeEvent(name, payload));
    if (name === "done") {
      setText(state, "推送完成");
      if (source) source.close();
    }
  };
  const parseSseText = (text) => text
    .split(/\n\n+/)
    .map((block) => {
      const lines = block.split(/\n/);
      const nameLine = lines.find((line) => line.startsWith("event:"));
      const dataLine = lines.find((line) => line.startsWith("data:"));
      if (!nameLine || !dataLine) return null;
      let payload = {};
      try {
        payload = JSON.parse(dataLine.slice(5).trim() || "{}");
      } catch (_error) {
        payload = {};
      }
      return {name: nameLine.slice(6).trim(), payload};
    })
    .filter(Boolean);

  if (window.EventSource) {
    setText(state, "推送已连接");
    const source = new EventSource(streamUrl);
    ["meta", "preflight", "snapshot", "matches", "action_cards", "done"].forEach((name) => {
      source.addEventListener(name, (event) => {
        let payload = {};
        try {
          payload = JSON.parse(event.data || "{}");
        } catch (_error) {
          payload = {};
        }
        handlePayload(name, payload, source);
      });
    });
    source.onerror = () => {
      setText(state, "推送中断");
      setText(detail, "推送连接中断；可改用手动预检或刷新筛选页。");
      source.close();
    };
    return;
  }

  if (!window.fetch) {
    setText(state, "推送不可用");
    setText(detail, "当前浏览器不支持 EventSource 或 fetch；可改用手动预检。");
    return;
  }
  setText(state, "推送读取中");
  fetch(streamUrl)
    .then((response) => response.text())
    .then((text) => {
      parseSseText(text).forEach((item) => handlePayload(item.name, item.payload, null));
    })
    .catch(() => {
      setText(state, "推送中断");
      setText(detail, "推送连接中断；可改用手动预检或刷新筛选页。");
  });
}

function initFactorRefresh() {
  const panel = document.querySelector("[data-factor-refresh-panel]");
  if (!panel || !window.fetch) return;
  const button = panel.parentElement?.querySelector("[data-factor-refresh-button]");
  const progressTrack = panel.querySelector("[data-factor-progress-track]");
  const progressBar = panel.querySelector("[data-factor-progress-bar]");
  const progressValue = panel.querySelector("[data-factor-progress-value]");
  const progressText = panel.querySelector("[data-factor-progress-text]");
  const state = panel.querySelector("[data-factor-refresh-state]");
  const version = panel.querySelector("[data-factor-refresh-version]");
  const error = panel.querySelector("[data-factor-refresh-error]");
  const startUrl = panel.dataset.startUrl;
  const statusUrl = panel.dataset.statusUrl;
  const selectedDate = panel.dataset.date || "";
  let pollTimer = null;
  let watchingJobId = "";

  const setText = (node, value) => {
    if (node) node.textContent = value;
  };
  const schedulePoll = () => {
    if (pollTimer || !statusUrl) return;
    pollTimer = window.setTimeout(() => {
      pollTimer = null;
      fetch(statusUrl, {headers: {Accept: "application/json"}})
        .then((response) => {
          if (!response.ok) throw new Error(`HTTP ${response.status}`);
          return response.json();
        })
        .then((payload) => applyStatus(payload))
        .catch((requestError) => showRequestError(requestError));
    }, 800);
  };
  const showRequestError = (requestError) => {
    panel.classList.remove("status-idle", "status-queued", "status-running", "status-succeeded");
    panel.classList.add("status-failed");
    setText(state, "状态读取失败");
    setText(progressText, "无法读取因子更新状态");
    if (error) {
      error.hidden = false;
      error.textContent = String(requestError?.message || requestError || "未知错误");
    }
    if (button) button.disabled = false;
  };
  const applyStatus = (payload) => {
    const status = payload.status || "idle";
    const progress = Math.max(0, Math.min(100, Number(payload.progress || 0)));
    const snapshot = payload.snapshot || {};
    const labels = {
      idle: "当前数据库版本",
      queued: "等待更新",
      running: "正在更新",
      succeeded: "已更新至当前可用行情",
      failed: "更新失败",
    };
    panel.classList.remove("status-idle", "status-queued", "status-running", "status-succeeded", "status-failed");
    panel.classList.add(`status-${status}`);
    if (progressBar) progressBar.style.width = `${progress}%`;
    if (progressTrack) progressTrack.setAttribute("aria-valuenow", String(progress));
    setText(progressValue, `${progress}%`);
    setText(progressText, payload.progress_text || "等待刷新");
    setText(state, payload.state_label || labels[status] || status);
    const versionParts = [
      `数据日 ${snapshot.data_day || "-"}`,
      `写入 ${snapshot.updated_at || "-"}`,
    ];
    if (snapshot.quote_time) versionParts.push(`行情 ${snapshot.quote_time}`);
    if (snapshot.data_quality_label) versionParts.push(`来源 ${snapshot.data_quality_label}`);
    if (snapshot.symbol_count && snapshot.factor_count) {
      versionParts.push(`覆盖 ${snapshot.symbol_count} 只 × ${snapshot.factor_count} 项`);
    } else if (snapshot.quote_count) {
      versionParts.push(`行情样本 ${snapshot.quote_count} 只`);
    }
    setText(version, versionParts.join(" · "));
    if (error) {
      error.hidden = !payload.error;
      error.textContent = payload.error || "";
    }
    const running = status === "queued" || status === "running";
    if (button) button.disabled = running || payload.can_refresh === false;
    if (running) {
      watchingJobId = watchingJobId || payload.job_id || "";
      schedulePoll();
      return;
    }
    if (status === "succeeded" && watchingJobId && payload.job_id === watchingJobId) {
      watchingJobId = "";
      window.setTimeout(() => window.location.reload(), 900);
    }
  };

  if (button && startUrl) {
    button.addEventListener("click", () => {
      button.disabled = true;
      setText(state, "正在启动更新");
      setText(progressText, "正在创建因子刷新任务");
      fetch(startUrl, {
        method: "POST",
        headers: {"Content-Type": "application/json", Accept: "application/json"},
        body: JSON.stringify({date: selectedDate}),
      })
        .then((response) => {
          if (!response.ok) throw new Error(`HTTP ${response.status}`);
          return response.json();
        })
        .then((payload) => {
          watchingJobId = payload.job_id || "";
          applyStatus(payload);
        })
        .catch((requestError) => showRequestError(requestError));
    });
  }

  if (statusUrl) {
    fetch(statusUrl, {headers: {Accept: "application/json"}})
      .then((response) => response.json())
      .then((payload) => applyStatus(payload))
      .catch((requestError) => showRequestError(requestError));
  }
}

function initFactorMatrixExport() {
  const button = document.querySelector("[data-factor-export-button]");
  const table = document.querySelector("[data-factor-matrix-table]");
  if (!button || !table) return;
  const defaultLabel = button.textContent.trim() || "导出图片";
  const cleanText = (value) => String(value || "").replace(/\s+/g, " ").trim();
  const fitText = (ctx, value, maxWidth) => {
    const text = cleanText(value);
    if (ctx.measureText(text).width <= maxWidth) return text;
    let end = text.length;
    while (end > 1 && ctx.measureText(`${text.slice(0, end)}…`).width > maxWidth) end -= 1;
    return `${text.slice(0, end)}…`;
  };
  const readRows = () => Array.from(table.querySelectorAll("[data-factor-matrix-row]")).map((row) => {
    const cells = row.cells;
    const rankText = cleanText(cells[0]?.querySelector(".muted-line")?.textContent);
    const rankMatch = rankText.match(/#(\d+)/);
    const factors = {};
    Array.from(cells[2]?.querySelectorAll(".mini-score-row") || []).forEach((factorRow) => {
      const label = cleanText(factorRow.querySelector("span")?.textContent);
      const score = cleanText(factorRow.querySelector("strong")?.textContent);
      if (label) factors[label] = score;
    });
    return {
      rank: rankMatch ? rankMatch[1] : "-",
      target: cleanText(cells[0]?.querySelector("strong")?.textContent),
      composite: cleanText(cells[1]?.querySelector(".composite-score")?.textContent),
      industry: factors["行业"] || "-",
      fund: factors["资金"] || "-",
      quality: factors["质量"] || "-",
      sentiment: factors["情绪"] || "-",
      gate: cleanText(cells[3]?.querySelector(".state-badge")?.textContent),
    };
  });
  const exportMatrix = () => {
    const rows = readRows();
    if (!rows.length) return;
    const columns = [
      {key: "rank", label: "排名", width: 82, align: "center"},
      {key: "target", label: "标的", width: 310, align: "left"},
      {key: "composite", label: "综合", width: 120, align: "center"},
      {key: "industry", label: "行业", width: 140, align: "center"},
      {key: "fund", label: "资金", width: 140, align: "center"},
      {key: "quality", label: "质量", width: 140, align: "center"},
      {key: "sentiment", label: "情绪", width: 140, align: "center"},
      {key: "gate", label: "门槛状态", width: 190, align: "center"},
    ];
    const scale = 1.25;
    const margin = 36;
    const titleHeight = 118;
    const headerHeight = 48;
    const rowHeight = 44;
    const footerHeight = 52;
    const tableWidth = columns.reduce((total, column) => total + column.width, 0);
    const width = margin * 2 + tableWidth;
    const height = titleHeight + headerHeight + rows.length * rowHeight + footerHeight;
    const canvas = document.createElement("canvas");
    canvas.width = Math.ceil(width * scale);
    canvas.height = Math.ceil(height * scale);
    const ctx = canvas.getContext("2d");
    if (!ctx) throw new Error("Canvas unavailable");
    ctx.scale(scale, scale);
    ctx.fillStyle = "#ffffff";
    ctx.fillRect(0, 0, width, height);
    ctx.fillStyle = "#0f766e";
    ctx.fillRect(0, 0, 10, height);
    ctx.fillStyle = "#15201d";
    ctx.font = "700 32px 'PingFang SC', 'Microsoft YaHei', sans-serif";
    ctx.textBaseline = "middle";
    ctx.fillText("股票评价矩阵", margin, 40);
    ctx.fillStyle = "#66736f";
    ctx.font = "17px 'PingFang SC', 'Microsoft YaHei', sans-serif";
    const source = cleanText(table.dataset.exportSource) || "量化因子池";
    const dataDay = cleanText(table.dataset.exportDate) || "未标注";
    const exportedAt = new Date().toLocaleString("zh-CN", {hour12: false});
    ctx.fillText(`${source} · 数据日 ${dataDay} · ${rows.length} 只`, margin, 75);
    ctx.fillText(`导出时间 ${exportedAt}`, margin, 100);

    let y = titleHeight;
    ctx.fillStyle = "#e8f2ef";
    ctx.fillRect(margin, y, tableWidth, headerHeight);
    let x = margin;
    ctx.font = "700 18px 'PingFang SC', 'Microsoft YaHei', sans-serif";
    columns.forEach((column) => {
      ctx.fillStyle = "#24413b";
      ctx.textAlign = column.align === "left" ? "left" : "center";
      const textX = column.align === "left" ? x + 12 : x + column.width / 2;
      ctx.fillText(column.label, textX, y + headerHeight / 2);
      x += column.width;
    });
    y += headerHeight;
    ctx.font = "17px 'PingFang SC', 'Microsoft YaHei', sans-serif";
    rows.forEach((row, rowIndex) => {
      ctx.fillStyle = rowIndex % 2 === 0 ? "#ffffff" : "#f8faf9";
      ctx.fillRect(margin, y, tableWidth, rowHeight);
      ctx.strokeStyle = "#dce3df";
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(margin, y + rowHeight);
      ctx.lineTo(margin + tableWidth, y + rowHeight);
      ctx.stroke();
      x = margin;
      columns.forEach((column) => {
        ctx.fillStyle = column.key === "composite" ? "#0f766e" : "#15201d";
        ctx.font = column.key === "composite"
          ? "700 18px 'PingFang SC', 'Microsoft YaHei', sans-serif"
          : "17px 'PingFang SC', 'Microsoft YaHei', sans-serif";
        ctx.textAlign = column.align === "left" ? "left" : "center";
        const textX = column.align === "left" ? x + 12 : x + column.width / 2;
        const value = fitText(ctx, row[column.key], column.width - 24);
        ctx.fillText(value, textX, y + rowHeight / 2);
        x += column.width;
      });
      y += rowHeight;
    });
    ctx.fillStyle = "#66736f";
    ctx.font = "16px 'PingFang SC', 'Microsoft YaHei', sans-serif";
    ctx.textAlign = "left";
    ctx.fillText("仅为量化观察排序导出，不生成交易许可。", margin, height - footerHeight / 2);

    button.disabled = true;
    button.textContent = "生成中";
    canvas.toBlob((blob) => {
      if (!blob) {
        button.disabled = false;
        button.textContent = "导出失败";
        window.setTimeout(() => { button.textContent = defaultLabel; }, 1600);
        return;
      }
      const day = dataDay.replace(/[^0-9-]/g, "") || "latest";
      const url = URL.createObjectURL(blob);
      const link = document.createElement("a");
      link.href = url;
      link.download = `A_Stock_factor_matrix_${day}_${rows.length}.png`;
      document.body.appendChild(link);
      link.click();
      link.remove();
      button.dataset.lastExportRows = String(rows.length);
      button.dataset.lastExportWidth = String(canvas.width);
      button.dataset.lastExportHeight = String(canvas.height);
      button.dataset.lastExportBytes = String(blob.size);
      button.disabled = false;
      button.textContent = "已导出";
      window.setTimeout(() => { button.textContent = defaultLabel; }, 1600);
      window.setTimeout(() => URL.revokeObjectURL(url), 2000);
    }, "image/png");
  };
  button.addEventListener("click", () => {
    try {
      exportMatrix();
    } catch (_error) {
      button.disabled = false;
      button.textContent = "导出失败";
      window.setTimeout(() => { button.textContent = defaultLabel; }, 1600);
    }
  });
}

window.addEventListener("DOMContentLoaded", drawAssetChart);
window.addEventListener("DOMContentLoaded", initPageAutoRefresh);
window.addEventListener("DOMContentLoaded", initMarketLiveStream);
window.addEventListener("DOMContentLoaded", initWatchlistLiveStream);
window.addEventListener("DOMContentLoaded", initSectorLiveStream);
window.addEventListener("DOMContentLoaded", initStockChartLiveStream);
window.addEventListener("DOMContentLoaded", initScreenerLiveStream);
window.addEventListener("DOMContentLoaded", initFactorRefresh);
window.addEventListener("DOMContentLoaded", initFactorMatrixExport);
window.addEventListener("resize", drawAssetChart);

/* Thai Stock Screener — Frontend Application */
(() => {
  'use strict';

  // ==================== STATE ====================
  const state = {
    activeTab: 'screener',
    meta: null,
    selectedDate: '',
    allStocks: [],
    filteredStocks: [],
    activePreset: 'uptrend', // Default active on load
    sortCol: 'macd_12_26_9_hist_accel_pct',
    sortDir: 'desc',
    watchlist: new Set(),
    customFilter: null,

    // Drawer & Chart state
    drawerSymbol: null,
    drawerDetail: null,
    chartCandles: [],
    chartTimeframe: 180,
    subChartMode: 'macd', // 'macd' | 'rsi'
    mainChart: null,
    subChart: null,
    chartResizeObserver: null,

    // Tab data cache flags
    portfolioLoaded: false,
    aiRadarLoaded: false,
    performanceLoaded: false,
    perfData: null,
    perfTrades: [],
    perfOrders: [],
    perfPeriodMode: 'weekly', // 'weekly' | 'monthly'
    perfHistorySubtab: 'trades', // 'trades' | 'orders'
    perfEquityChart: null,
    perfResizeObserver: null,
  };

  // ==================== HELPERS ====================
  const $ = (id) => document.getElementById(id);

  function escapeHtml(str) {
    if (str === null || str === undefined) return '';
    return String(str)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#039;');
  }

  function tradingViewUrl(symbol) {
    const sym = String(symbol || '').trim().toUpperCase();
    return `https://www.tradingview.com/chart/?symbol=SET%3A${encodeURIComponent(sym)}`;
  }

  function renderTvLink(symbol) {
    if (!symbol) return '';
    const url = tradingViewUrl(symbol);
    return `<a href="${url}" target="_blank" rel="noopener noreferrer" onclick="event.stopPropagation()" title="เปิด ${escapeHtml(symbol)} ใน TradingView" class="inline-flex items-center gap-0.5 px-1.5 py-0.2 rounded text-[10px] font-medium bg-sky-500/10 text-sky-400 hover:bg-sky-500/25 hover:text-sky-300 border border-sky-500/25 transition">TV↗</a>`;
  }

  function isNum(v) {
    return v !== null && v !== undefined && v !== '' && Number.isFinite(Number(v));
  }

  function fmtNum(v, decimals = 2) {
    if (!isNum(v)) return '—';
    return Number(v).toLocaleString('en-US', {
      minimumFractionDigits: decimals,
      maximumFractionDigits: decimals,
    });
  }

  function fmtInt(v) {
    if (!isNum(v)) return '—';
    return Math.round(Number(v)).toLocaleString('en-US');
  }

  function fmtPct(v, decimals = 2, showSign = true) {
    if (!isNum(v)) return '—';
    const num = Number(v);
    const sign = showSign && num > 0 ? '+' : '';
    return `${sign}${num.toFixed(decimals)}%`;
  }

  function chgColorClass(v) {
    if (!isNum(v) || Number(v) === 0) return 'text-slate-300';
    return Number(v) > 0 ? 'text-emerald-400' : 'text-rose-400';
  }

  function debounce(fn, delay = 160) {
    let timer;
    return (...args) => {
      clearTimeout(timer);
      timer = setTimeout(() => fn(...args), delay);
    };
  }

  async function fetchJson(url) {
    const res = await fetch(url);
    if (!res.ok) {
      throw new Error(`HTTP ${res.status} (${url})`);
    }
    return res.json();
  }

  async function loadPreferences() {
    try {
      const prefs = await fetchJson('/api/preferences');
      if (Array.isArray(prefs.watchlist)) {
        state.watchlist = new Set(prefs.watchlist.map((s) => String(s).trim().toUpperCase()).filter(Boolean));
      }
      state.customFilter = prefs.custom_filter && typeof prefs.custom_filter === 'object' ? prefs.custom_filter : null;
      checkCustomPresetButton();
      updatePresetCounts();
      if (state.drawerSymbol) {
        updateDrawerStarIcon();
      }
    } catch (e) {
      console.error('Failed to load preferences from server:', e);
    }
  }

  async function saveWatchlist() {
    const symbols = Array.from(state.watchlist);
    try {
      const res = await fetch('/api/preferences/watchlist', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ symbols }),
      });
      if (!res.ok) {
        throw new Error(`HTTP ${res.status} (/api/preferences/watchlist)`);
      }
    } catch (e) {
      console.error('Failed to save watchlist to server:', e);
    }
  }

  function toggleWatchlist(symbol) {
    if (!symbol) return;
    if (state.watchlist.has(symbol)) {
      state.watchlist.delete(symbol);
    } else {
      state.watchlist.add(symbol);
    }
    saveWatchlist();
    updatePresetCounts();
    if (state.activeTab === 'screener') {
      applyFiltersAndRender();
    }
    if (state.drawerSymbol === symbol) {
      updateDrawerStarIcon();
    }
  }

  // ==================== BADGE FORMATTERS ====================
  function renderZoneBadge(zone) {
    if (!zone) return '<span class="text-slate-500">—</span>';
    const map = {
      STRONG_BUY_ZONE: ['Strong Buy', 'bg-emerald-500/15 text-emerald-400 border-emerald-500/30'],
      BUY_ZONE: ['Buy Zone', 'bg-teal-500/15 text-teal-400 border-teal-500/30'],
      SELL_ZONE: ['Sell Zone', 'bg-amber-500/15 text-amber-400 border-amber-500/30'],
      STRONG_SELL_ZONE: ['Strong Sell', 'bg-rose-500/15 text-rose-400 border-rose-500/30'],
    };
    const [label, cls] = map[zone] || [zone.replace(/_/g, ' '), 'bg-slate-800 text-slate-300 border-slate-700'];
    return `<span class="inline-block px-2 py-0.5 rounded text-[11px] font-medium border ${cls}">${escapeHtml(label)}</span>`;
  }

  function renderSignalBadge(status) {
    if (!status) return '<span class="text-slate-500">—</span>';
    const map = {
      EXPLOSIVE_VOLUME_SURGE: ['Explosive Vol', 'bg-orange-500/15 text-orange-400 border-orange-500/30'],
      CONFIRMED_BY_VOLUME: ['Vol Confirmed', 'bg-emerald-500/15 text-emerald-400 border-emerald-500/30'],
      NEUTRAL: ['Neutral', 'bg-slate-800 text-slate-400 border-slate-700'],
      LOW_VOLUME_WARNING: ['Low Vol Warn', 'bg-amber-500/15 text-amber-300 border-amber-500/30'],
      HIGH_VOLUME_SELLOFF: ['High Vol Sell', 'bg-rose-500/15 text-rose-400 border-rose-500/30'],
    };
    const [label, cls] = map[status] || [status.replace(/_/g, ' '), 'bg-slate-800 text-slate-300 border-slate-700'];
    return `<span class="inline-block px-2 py-0.5 rounded text-[11px] font-medium border ${cls}">${escapeHtml(label)}</span>`;
  }

  function renderTrendCell(row) {
    const t = row.trend_status || 'unknown';
    const tMap = {
      uptrend: '<span class="text-emerald-400 font-medium">Uptrend</span>',
      sideway: '<span class="text-amber-400 font-medium">Sideway</span>',
      downtrend: '<span class="text-rose-400 font-medium">Downtrend</span>',
    };
    const dot = (ok, title) =>
      `<span title="${title}" class="inline-block w-2 h-2 rounded-full ${ok ? 'bg-emerald-400' : 'bg-slate-700'}"></span>`;
    return `
      <div class="flex items-center gap-2">
        ${tMap[t] || `<span class="text-slate-400">${escapeHtml(t)}</span>`}
        <div class="flex items-center gap-1" title="EMA Alignment: C>20 | 20>50 | 50>200">
          ${dot(row.close_above_ema20, 'Close > EMA20')}
          ${dot(row.ema20_above_ema50, 'EMA20 > EMA50')}
          ${dot(row.ema50_above_ema200, 'EMA50 > EMA200')}
        </div>
      </div>
    `;
  }

  function renderAiVerdictCell(row) {
    if (!row.ai_decision) return '<span class="text-slate-600">—</span>';
    const d = row.ai_decision.toUpperCase();
    const clsMap = {
      BUY: 'bg-emerald-500/15 text-emerald-400 border-emerald-500/30',
      HOLD: 'bg-sky-500/15 text-sky-400 border-sky-500/30',
      SELL: 'bg-rose-500/15 text-rose-400 border-rose-500/30',
      SKIP: 'bg-slate-800 text-slate-400 border-slate-700',
    };
    const cls = clsMap[d] || 'bg-slate-800 text-slate-300 border-slate-700';
    const conf = isNum(row.ai_confidence) ? ` ${Math.round(row.ai_confidence)}%` : '';
    return `<span class="inline-block px-2 py-0.5 rounded text-[11px] font-mono-num font-medium border ${cls}">${escapeHtml(d)}${conf}</span>`;
  }

  // ==================== URL ROUTING (HISTORY API) ====================
  const VALID_TABS = new Set(['screener', 'portfolio', 'ai-radar', 'performance']);
  const VALID_PRESETS = new Set(['uptrend', 'golden_cross', 'bot', 'strong_buy_vol', 'ai_top', 'watchlist', 'all']);

  function parseRouteFromUrl() {
    const path = (window.location.pathname || '/').replace(/\/+$/, '') || '/';
    const params = new URLSearchParams(window.location.search || '');
    let tab = 'screener';
    let symbol = (params.get('symbol') || '').trim().toUpperCase() || null;

    if (path === '/portfolio') tab = 'portfolio';
    else if (path === '/ai-radar') tab = 'ai-radar';
    else if (path === '/performance') tab = 'performance';
    else if (path.startsWith('/stocks/')) {
      tab = 'screener';
      const seg = decodeURIComponent(path.slice('/stocks/'.length)).split('/')[0].trim().toUpperCase();
      if (seg) symbol = seg;
    } else {
      tab = 'screener';
    }

    const rawPreset = (params.get('preset') || '').trim();
    const preset = VALID_PRESETS.has(rawPreset) ? rawPreset : 'uptrend';
    const date = (params.get('date') || '').trim() || '';
    const perfPeriod = params.get('period') === 'monthly' ? 'monthly' : 'weekly';
    const perfSubtab = params.get('subtab') === 'orders' ? 'orders' : 'trades';
    const perfDays = ['0', '30', '90', '180', '365'].includes(params.get('days')) ? params.get('days') : null;

    return { tab, preset, date, symbol, perfPeriod, perfSubtab, perfDays };
  }

  function buildUrlFromState() {
    const params = new URLSearchParams();
    let pathname = '/';

    if (state.activeTab === 'screener') {
      pathname = '/screener';
      if (state.activePreset && state.activePreset !== 'uptrend') {
        params.set('preset', state.activePreset);
      }
      const latestDate = state.meta && state.meta.available_dates && state.meta.available_dates[0];
      if (state.selectedDate && latestDate && state.selectedDate !== latestDate) {
        params.set('date', state.selectedDate);
      }
    } else if (state.activeTab === 'portfolio') {
      pathname = '/portfolio';
    } else if (state.activeTab === 'ai-radar') {
      pathname = '/ai-radar';
    } else if (state.activeTab === 'performance') {
      pathname = '/performance';
      if (state.perfPeriodMode && state.perfPeriodMode !== 'weekly') {
        params.set('period', state.perfPeriodMode);
      }
      if (state.perfHistorySubtab && state.perfHistorySubtab !== 'trades') {
        params.set('subtab', state.perfHistorySubtab);
      }
      const daysSel = $('perf-days-select')?.value;
      if (daysSel && daysSel !== '0') {
        params.set('days', daysSel);
      }
    }

    if (state.drawerSymbol) {
      params.set('symbol', state.drawerSymbol);
    }

    const qs = params.toString();
    return qs ? `${pathname}?${qs}` : pathname;
  }

  function syncUrl(mode = 'push') {
    const nextUrl = buildUrlFromState();
    const currentUrl = window.location.pathname + window.location.search;
    if (nextUrl === currentUrl) return;
    if (mode === 'replace') {
      window.history.replaceState({}, '', nextUrl);
    } else if (mode === 'push') {
      window.history.pushState({}, '', nextUrl);
    }
  }

  function applyTabUi(tab, loadIfNeeded = true) {
    if (!VALID_TABS.has(tab)) tab = 'screener';
    state.activeTab = tab;

    document.querySelectorAll('.nav-tab').forEach((b) => {
      const active = b.dataset.tab === tab;
      b.classList.toggle('nav-tab-active', active);
      b.classList.toggle('text-slate-400', !active);
    });

    $('tab-screener').classList.toggle('hidden', tab !== 'screener');
    $('tab-portfolio').classList.toggle('hidden', tab !== 'portfolio');
    $('tab-ai-radar').classList.toggle('hidden', tab !== 'ai-radar');
    $('tab-performance').classList.toggle('hidden', tab !== 'performance');

    if (loadIfNeeded) {
      if (tab === 'portfolio' && !state.portfolioLoaded) loadPortfolioTab();
      if (tab === 'ai-radar' && !state.aiRadarLoaded) loadAiRadarTab();
      if (tab === 'performance') {
        if (!state.performanceLoaded) loadPerformanceTab();
        else if (state.perfData) setTimeout(() => renderEquityChart(state.perfData.equity_curve || []), 50);
      }
    }
  }

  function applyPresetUi(preset) {
    state.activePreset = VALID_PRESETS.has(preset) ? preset : 'uptrend';
    document.querySelectorAll('.preset-btn').forEach((b) => {
      b.classList.toggle('preset-pill-active', b.dataset.preset === state.activePreset);
    });
  }

  function applyPerfModeUi(periodMode, subtabMode) {
    state.perfPeriodMode = periodMode === 'monthly' ? 'monthly' : 'weekly';
    document.querySelectorAll('.perf-period-btn').forEach((b) => {
      const active = b.dataset.perfPeriod === state.perfPeriodMode;
      b.className = `perf-period-btn px-2.5 py-1 rounded-md text-xs font-medium transition ${active ? 'bg-emerald-500/20 text-emerald-300' : 'text-slate-400 hover:text-slate-200'}`;
    });

    state.perfHistorySubtab = subtabMode === 'orders' ? 'orders' : 'trades';
    const isTrades = state.perfHistorySubtab === 'trades';
    document.querySelectorAll('.perf-subtab-btn').forEach((b) => {
      const active = b.dataset.perfSubtab === state.perfHistorySubtab;
      b.className = `perf-subtab-btn px-3 py-1 rounded-md text-xs font-medium transition ${active ? 'bg-emerald-500/20 text-emerald-300' : 'text-slate-400 hover:text-slate-200'}`;
    });
    $('perf-trades-wrap')?.classList.toggle('hidden', !isTrades);
    $('perf-trades-filters')?.classList.toggle('hidden', !isTrades);
    $('perf-orders-wrap')?.classList.toggle('hidden', isTrades);
    $('perf-orders-filters')?.classList.toggle('hidden', isTrades);
    $('perf-orders-filters')?.classList.toggle('flex', !isTrades);
  }

  async function applyRouteFromUrl() {
    const route = parseRouteFromUrl();
    applyPresetUi(route.preset);
    if (route.perfDays !== null && $('perf-days-select')) {
      $('perf-days-select').value = route.perfDays;
    }
    applyPerfModeUi(route.perfPeriod, route.perfSubtab);
    applyTabUi(route.tab, true);

    if (route.date && route.date !== state.selectedDate && state.meta && (state.meta.available_dates || []).includes(route.date)) {
      state.selectedDate = route.date;
      $('tradeDateSelect').value = route.date;
      await loadDateData(route.date);
    } else if (state.activeTab === 'screener') {
      applyFiltersAndRender();
    }

    if (state.activeTab === 'performance' && state.perfData) {
      renderPeriodSummary();
    }

    if (route.symbol) {
      if (state.drawerSymbol !== route.symbol) {
        openStockDrawer(route.symbol, { historyMode: 'none' });
      }
    } else if (state.drawerSymbol) {
      closeStockDrawer({ historyMode: 'none' });
    }
  }

  // ==================== INITIALIZATION ====================
  async function init() {
    const initialRoute = parseRouteFromUrl();
    bindEvents();
    checkCustomPresetButton();

    applyPresetUi(initialRoute.preset);
    if (initialRoute.perfDays !== null && $('perf-days-select')) {
      $('perf-days-select').value = initialRoute.perfDays;
    }
    applyPerfModeUi(initialRoute.perfPeriod, initialRoute.perfSubtab);
    applyTabUi(initialRoute.tab, false);

    try {
      const [meta] = await Promise.all([
        fetchJson('/api/filters/meta'),
        loadPreferences(),
      ]);
      state.meta = meta;
      populateFilterMeta(meta);

      const dates = meta.available_dates || [];
      if (initialRoute.date && dates.includes(initialRoute.date)) {
        state.selectedDate = initialRoute.date;
      } else if (dates.length > 0) {
        state.selectedDate = dates[0];
      }
      if (state.selectedDate) {
        $('tradeDateSelect').value = state.selectedDate;
      }

      // Normalize root/deep-link URL via replaceState without adding extra history entry
      if (initialRoute.tab === 'screener') {
        await loadDateData(state.selectedDate);
      } else {
        // Load screener in background so switching back is instant
        loadDateData(state.selectedDate);
        if (initialRoute.tab === 'portfolio') await loadPortfolioTab();
        else if (initialRoute.tab === 'ai-radar') await loadAiRadarTab();
        else if (initialRoute.tab === 'performance') await loadPerformanceTab();
      }

      if (initialRoute.symbol) {
        openStockDrawer(initialRoute.symbol, { historyMode: 'none' });
      }
      syncUrl('replace');
    } catch (err) {
      console.error('Init error:', err);
      $('screener-tbody').innerHTML = `<tr><td colspan="15" class="py-12 text-center text-rose-400">ไม่สามารถเชื่อมต่อ API ได้: ${escapeHtml(err.message)}</td></tr>`;
    }

    if (window.lucide) lucide.createIcons();
  }

  function populateFilterMeta(meta) {
    const dateSel = $('tradeDateSelect');
    dateSel.innerHTML = (meta.available_dates || [])
      .map((d) => `<option value="${escapeHtml(d)}">${escapeHtml(d)}</option>`)
      .join('');

    const fillSelect = (id, items, defaultLabel = 'ทั้งหมด') => {
      const el = $(id);
      if (!el) return;
      el.innerHTML = `<option value="">${defaultLabel}</option>` +
        (items || []).map((v) => `<option value="${escapeHtml(v)}">${escapeHtml(v)}</option>`).join('');
    };

    fillSelect('filter-sector', meta.sectors, 'ทุก Sector');
    fillSelect('filter-trend', meta.trend_statuses);
    fillSelect('filter-zone', meta.market_zones);
    fillSelect('filter-signal', meta.signal_statuses);
    fillSelect('filter-dual-macd', meta.dual_macd_options);
  }

  async function loadDateData(tradeDate) {
    const refreshIcon = $('refreshIcon');
    if (refreshIcon) refreshIcon.classList.add('animate-spin');

    try {
      const dateParam = tradeDate ? `?trade_date=${encodeURIComponent(tradeDate)}` : '';
      const screenerUrl = tradeDate
        ? `/api/screener?trade_date=${encodeURIComponent(tradeDate)}&preset=all`
        : '/api/screener?preset=all';

      const [overview, screener] = await Promise.all([
        fetchJson(`/api/overview${dateParam}`),
        fetchJson(screenerUrl),
      ]);

      renderOverview(overview);
      state.allStocks = screener.items || [];
      updatePresetCounts();
      applyFiltersAndRender();
    } catch (err) {
      console.error('Load date error:', err);
      $('screener-tbody').innerHTML = `<tr><td colspan="15" class="py-12 text-center text-rose-400">โหลดข้อมูลล้มเหลว: ${escapeHtml(err.message)}</td></tr>`;
    } finally {
      if (refreshIcon) refreshIcon.classList.remove('animate-spin');
    }
  }

  // ==================== OVERVIEW & CHIPS ====================
  function renderOverview(ov) {
    if (!ov) return;
    const total = ov.total_stocks || 0;
    const tc = ov.trend_counts || {};
    const up = tc.uptrend || 0;
    const side = tc.sideway || 0;
    const down = tc.downtrend || 0;

    $('kpi-total').textContent = fmtInt(total);
    $('kpi-date-badge').textContent = ov.selected_date || ov.latest_trade_date || '—';
    $('kpi-up-mini').textContent = fmtInt(up);
    $('kpi-side-mini').textContent = fmtInt(side);
    $('kpi-down-mini').textContent = fmtInt(down);

    if (total > 0) {
      $('breadth-bar-up').style.width = `${(up / total) * 100}%`;
      $('breadth-bar-side').style.width = `${(side / total) * 100}%`;
      $('breadth-bar-down').style.width = `${(down / total) * 100}%`;
      $('kpi-uptrend-pct').textContent = `${((up / total) * 100).toFixed(1)}%`;
    } else {
      $('breadth-bar-up').style.width = '0%';
      $('breadth-bar-side').style.width = '0%';
      $('breadth-bar-down').style.width = '0%';
      $('kpi-uptrend-pct').textContent = '0%';
    }

    $('kpi-uptrend').textContent = fmtInt(up);
    $('kpi-strong-buy').textContent = fmtInt((ov.zone_counts || {}).STRONG_BUY_ZONE || 0);
    $('kpi-vol-surge').textContent = fmtInt((ov.signal_counts || {}).EXPLOSIVE_VOLUME_SURGE || 0);
    $('kpi-bot-picks').textContent = fmtInt(ov.bot_buy_count || 0);

    // Top 5 Vol Surge Chips
    const renderChips = (containerId, items, metricFn) => {
      const container = $(containerId);
      if (!items || items.length === 0) {
        container.innerHTML = '<span class="text-xs text-slate-500">ไม่มีข้อมูล</span>';
        return;
      }
      container.innerHTML = items.slice(0, 5).map((item) => `
        <button data-open-symbol="${escapeHtml(item.symbol)}" class="px-2.5 py-1 rounded-lg bg-slate-950 hover:bg-slate-800 border border-slate-800 hover:border-slate-600 text-xs flex items-center gap-1.5 transition">
          <span class="font-mono-num font-semibold text-white">${escapeHtml(item.symbol)}</span>
          <span class="font-mono-num text-[11px] ${metricFn(item).cls}">${metricFn(item).text}</span>
        </button>
      `).join('');
    };

    renderChips('top-vol-surge-chips', ov.top_vol_surge, (i) => ({
      text: `${fmtNum(i.vol_surge_ratio, 1)}x`,
      cls: 'text-orange-400',
    }));

    renderChips('top-macd-accel-chips', ov.top_macd_accel, (i) => ({
      text: fmtPct(i.macd_12_26_9_hist_accel_pct, 1),
      cls: chgColorClass(i.macd_12_26_9_hist_accel_pct),
    }));
  }

  // ==================== PRESETS & CLIENT FILTERING ====================
  function matchesPreset(item, preset) {
    switch (preset) {
      case 'uptrend':
        return item.trend_status === 'uptrend';
      case 'golden_cross':
        return (
          item.last_signal_cross_type === 'GOLDEN_CROSS' &&
          item.trend_status === 'uptrend' &&
          isNum(item.macd_12_26_9) &&
          Number(item.macd_12_26_9) > 0
        );
      case 'bot':
        return item.is_bot_pick === true;
      case 'strong_buy_vol':
        return (
          item.trend_status === 'uptrend' &&
          item.market_zone === 'STRONG_BUY_ZONE' &&
          ['CONFIRMED_BY_VOLUME', 'EXPLOSIVE_VOLUME_SURGE'].includes(item.signal_validation_status)
        );
      case 'ai_top':
        return (
          item.ai_top_pick === true ||
          (item.ai_decision === 'BUY' && isNum(item.ai_confidence) && Number(item.ai_confidence) >= 75)
        );
      case 'watchlist':
        return state.watchlist.has(item.symbol);
      case 'all':
      default:
        return true;
    }
  }

  function updatePresetCounts() {
    const presets = ['uptrend', 'golden_cross', 'bot', 'strong_buy_vol', 'ai_top', 'watchlist', 'all'];
    for (const p of presets) {
      const el = $(`preset-count-${p}`);
      if (el) {
        const count = state.allStocks.filter((item) => matchesPreset(item, p)).length;
        el.textContent = fmtInt(count);
      }
    }
  }

  function getFilterValues() {
    const numVal = (id) => {
      const v = $(id)?.value?.trim();
      return v === '' || v === undefined ? null : Number(v);
    };
    return {
      search: ($('filter-search')?.value || '').trim().toUpperCase(),
      sector: $('filter-sector')?.value || '',
      minTurnover: numVal('filter-min-turnover'),
      rsiMin: numVal('filter-rsi-min'),
      rsiMax: numVal('filter-rsi-max'),
      hideExcluded: $('filter-hide-excluded')?.checked ?? true,
      equityOnly: $('filter-equity-only')?.checked ?? false,
      trend: $('filter-trend')?.value || '',
      zone: $('filter-zone')?.value || '',
      signal: $('filter-signal')?.value || '',
      crossType: $('filter-cross-type')?.value || '',
      dualMacd: $('filter-dual-macd')?.value || '',
      priceMin: numVal('filter-price-min'),
      priceMax: numVal('filter-price-max'),
      volSurgeMin: numVal('filter-vol-surge-min'),
      daysCrossMax: numVal('filter-days-cross-max'),
      minVi: numVal('filter-min-vi'),
      aboveEma20: $('filter-above-ema20')?.checked ?? false,
      ema20_50: $('filter-ema20-50')?.checked ?? false,
      ema50_200: $('filter-ema50-200')?.checked ?? false,
    };
  }

  function applyFiltersAndRender() {
    const f = getFilterValues();

    let rows = state.allStocks.filter((item) => {
      if (!matchesPreset(item, state.activePreset)) return false;

      if (f.hideExcluded && item.is_excluded) return false;
      if (f.equityOnly && item.quote_type !== 'EQUITY') return false;

      if (f.search) {
        const sym = (item.symbol || '').toUpperCase();
        const name = (item.short_name || '').toUpperCase();
        if (!sym.includes(f.search) && !name.includes(f.search)) return false;
      }

      if (f.sector && item.sector !== f.sector) return false;
      if (f.minTurnover !== null && (!isNum(item.turnover_mb) || Number(item.turnover_mb) < f.minTurnover)) return false;
      if (f.rsiMin !== null && (!isNum(item.rsi14) || Number(item.rsi14) < f.rsiMin)) return false;
      if (f.rsiMax !== null && (!isNum(item.rsi14) || Number(item.rsi14) > f.rsiMax)) return false;

      if (f.trend && item.trend_status !== f.trend) return false;
      if (f.zone && item.market_zone !== f.zone) return false;
      if (f.signal && item.signal_validation_status !== f.signal) return false;
      if (f.crossType && item.last_signal_cross_type !== f.crossType) return false;
      if (f.dualMacd && item.dual_macd_confluence !== f.dualMacd) return false;

      if (f.priceMin !== null && (!isNum(item.close) || Number(item.close) < f.priceMin)) return false;
      if (f.priceMax !== null && (!isNum(item.close) || Number(item.close) > f.priceMax)) return false;

      if (f.volSurgeMin !== null && (!isNum(item.vol_surge_ratio) || Number(item.vol_surge_ratio) < f.volSurgeMin)) return false;
      if (f.daysCrossMax !== null && (!isNum(item.days_since_signal_cross) || Number(item.days_since_signal_cross) > f.daysCrossMax)) return false;
      if (f.minVi !== null && (!isNum(item.value_score) || Number(item.value_score) < f.minVi)) return false;

      if (f.aboveEma20 && !item.close_above_ema20) return false;
      if (f.ema20_50 && !item.ema20_above_ema50) return false;
      if (f.ema50_200 && !item.ema50_above_ema200) return false;

      return true;
    });

    // Sort
    const col = state.sortCol;
    const dir = state.sortDir === 'asc' ? 1 : -1;
    rows.sort((a, b) => {
      const va = a[col];
      const vb = b[col];
      const aNull = va === null || va === undefined || va === '';
      const bNull = vb === null || vb === undefined || vb === '';
      if (aNull && bNull) return 0;
      if (aNull) return 1; // Nulls always last
      if (bNull) return -1;

      if (typeof va === 'number' && typeof vb === 'number') {
        return (va - vb) * dir;
      }
      return String(va).localeCompare(String(vb)) * dir;
    });

    state.filteredStocks = rows;
    renderScreenerTable(rows);
    updateSortIcons();
  }

  function renderScreenerTable(rows) {
    const tbody = $('screener-tbody');
    const emptyEl = $('screener-empty-state');
    $('screener-result-count').textContent = `แสดง ${fmtInt(rows.length)} จาก ${fmtInt(state.allStocks.length)} ตัว`;

    if (rows.length === 0) {
      tbody.innerHTML = '';
      emptyEl.classList.remove('hidden');
      return;
    }

    emptyEl.classList.add('hidden');
    tbody.innerHTML = rows.map((r) => {
      const starred = state.watchlist.has(r.symbol);
      const badges = [];
      if (r.is_bot_pick) badges.push('<span class="px-1.5 py-0.2 rounded text-[10px] font-semibold bg-amber-500/20 text-amber-400 border border-amber-500/30">BOT</span>');
      if (r.in_portfolio) badges.push('<span class="px-1.5 py-0.2 rounded text-[10px] font-semibold bg-sky-500/20 text-sky-400 border border-sky-500/30">PORT</span>');
      if (r.ai_top_pick) badges.push('<span class="px-1.5 py-0.2 rounded text-[10px] font-semibold bg-purple-500/20 text-purple-400 border border-purple-500/30">AI TOP</span>');
      if (r.is_excluded) badges.push('<span class="px-1.5 py-0.2 rounded text-[10px] font-semibold bg-rose-500/20 text-rose-400 border border-rose-500/30">EXCL</span>');

      return `
        <tr data-symbol="${escapeHtml(r.symbol)}" class="cursor-pointer">
          <td class="py-2.5 px-2.5 text-center">
            <button data-star-symbol="${escapeHtml(r.symbol)}" class="p-1 rounded hover:bg-slate-800 transition ${starred ? 'text-amber-400' : 'text-slate-600 hover:text-amber-300'}" title="Watchlist">
              ${starred ? '★' : '☆'}
            </button>
          </td>
          <td class="py-2.5 px-3">
            <div class="flex items-center gap-1.5 flex-wrap">
              <span class="font-mono-num font-semibold text-white">${escapeHtml(r.symbol)}</span>
              ${renderTvLink(r.symbol)}
              ${badges.join('')}
            </div>
            <div class="text-[11px] text-slate-400 max-w-[170px] truncate">${escapeHtml(r.short_name || r.sector || '')}</div>
          </td>
          <td class="py-2.5 px-3 text-right font-mono-num font-medium text-white">${fmtNum(r.close, 2)}</td>
          <td class="py-2.5 px-3 text-right font-mono-num font-medium ${chgColorClass(r.chg_pct)}">${fmtPct(r.chg_pct, 2)}</td>
          <td class="py-2.5 px-3 text-right font-mono-num text-slate-300">${fmtNum(r.turnover_mb, 2)}</td>
          <td class="py-2.5 px-3 text-right font-mono-num ${isNum(r.vol_surge_ratio) && r.vol_surge_ratio >= 2 ? 'text-orange-400 font-semibold' : 'text-slate-300'}">${isNum(r.vol_surge_ratio) ? fmtNum(r.vol_surge_ratio, 2) + 'x' : '—'}</td>
          <td class="py-2.5 px-3">${renderTrendCell(r)}</td>
          <td class="py-2.5 px-3 text-right font-mono-num ${isNum(r.rsi14) && r.rsi14 >= 70 ? 'text-amber-400' : 'text-slate-300'}">${fmtNum(r.rsi14, 1)}</td>
          <td class="py-2.5 px-3 text-right font-mono-num ${chgColorClass(r.macd_12_26_9_hist)}">${fmtNum(r.macd_12_26_9_hist, 4)}</td>
          <td class="py-2.5 px-3 text-right font-mono-num ${chgColorClass(r.macd_12_26_9_hist_accel_pct)}">${fmtPct(r.macd_12_26_9_hist_accel_pct, 1)}</td>
          <td class="py-2.5 px-3">${renderZoneBadge(r.market_zone)}</td>
          <td class="py-2.5 px-3">${renderSignalBadge(r.signal_validation_status)}</td>
          <td class="py-2.5 px-3 text-right font-mono-num text-slate-300">${
            isNum(r.days_since_signal_cross)
              ? `${r.last_signal_cross_type === 'GOLDEN_CROSS' ? '<span class="px-1 py-0.2 mr-1 rounded text-[10px] bg-emerald-500/15 text-emerald-400 border border-emerald-500/30">GC</span>' : (r.last_signal_cross_type === 'DEAD_CROSS' ? '<span class="px-1 py-0.2 mr-1 rounded text-[10px] bg-rose-500/15 text-rose-400 border border-rose-500/30">DC</span>' : '')}${fmtInt(r.days_since_signal_cross)}d`
              : '—'
          }</td>
          <td class="py-2.5 px-3 text-right font-mono-num ${isNum(r.value_score) && r.value_score >= 70 ? 'text-emerald-400 font-semibold' : 'text-slate-300'}">${fmtNum(r.value_score, 1)}</td>
          <td class="py-2.5 px-3">${renderAiVerdictCell(r)}</td>
        </tr>
      `;
    }).join('');
  }

  function updateSortIcons() {
    document.querySelectorAll('.sort-th').forEach((th) => {
      const col = th.dataset.sort;
      const icon = th.querySelector('.sort-icon');
      if (!icon) return;
      if (col === state.sortCol) {
        icon.textContent = state.sortDir === 'asc' ? ' ▲' : ' ▼';
        th.classList.add('text-emerald-400');
      } else {
        icon.textContent = '';
        th.classList.remove('text-emerald-400');
      }
    });
    const quickSort = $('quick-sort-select');
    if (quickSort) {
      const val = `${state.sortCol}:${state.sortDir}`;
      const hasOption = Array.from(quickSort.options).some((o) => o.value === val);
      if (hasOption) quickSort.value = val;
    }
  }

  // ==================== CUSTOM FILTER PRESET & CSV ====================
  let _presetBtnTimer = null;
  function flashButtonLabel(btnId, tempText, durationMs = 1500, isError = false) {
    const btn = $(btnId);
    if (!btn) return;
    const label = btn.querySelector('span');
    if (!label) return;
    if (!btn.dataset.origLabel) {
      btn.dataset.origLabel = label.textContent;
    }
    label.textContent = tempText;
    btn.classList.toggle('text-emerald-400', !isError);
    btn.classList.toggle('text-rose-400', isError);
    btn.classList.remove('text-amber-300');
    clearTimeout(_presetBtnTimer);
    _presetBtnTimer = setTimeout(() => {
      label.textContent = btn.dataset.origLabel;
      btn.classList.remove('text-emerald-400', 'text-rose-400');
      btn.classList.add('text-amber-300');
    }, durationMs);
  }

  function saveCustomFilterPreset() {
    const data = {
      activePreset: state.activePreset,
      sortCol: state.sortCol,
      sortDir: state.sortDir,
      search: $('filter-search').value,
      sector: $('filter-sector').value,
      minTurnover: $('filter-min-turnover').value,
      rsiMin: $('filter-rsi-min').value,
      rsiMax: $('filter-rsi-max').value,
      hideExcluded: $('filter-hide-excluded').checked,
      equityOnly: $('filter-equity-only').checked,
      trend: $('filter-trend').value,
      zone: $('filter-zone').value,
      signal: $('filter-signal').value,
      crossType: $('filter-cross-type').value,
      dualMacd: $('filter-dual-macd').value,
      priceMin: $('filter-price-min').value,
      priceMax: $('filter-price-max').value,
      volSurgeMin: $('filter-vol-surge-min').value,
      daysCrossMax: $('filter-days-cross-max').value,
      minVi: $('filter-min-vi').value,
      aboveEma20: $('filter-above-ema20').checked,
      ema20_50: $('filter-ema20-50').checked,
      ema50_200: $('filter-ema50-200').checked,
    };
    state.customFilter = data;
    checkCustomPresetButton();
    fetch('/api/preferences/custom-filter', {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ filter: data }),
    }).then((res) => {
      if (!res.ok) throw new Error(`HTTP ${res.status} (/api/preferences/custom-filter)`);
      flashButtonLabel('save-custom-preset-btn', 'บันทึกแล้ว ✓', 1800, false);
    }).catch((e) => {
      console.error('Failed to save custom filter to server:', e);
      flashButtonLabel('save-custom-preset-btn', 'บันทึกไม่สำเร็จ', 2200, true);
    });
  }

  function loadCustomFilterPreset() {
    const d = state.customFilter;
    if (!d) return;
    try {
      if (d.activePreset && VALID_PRESETS.has(d.activePreset)) {
        applyPresetUi(d.activePreset);
      }
      if (d.sortCol) {
        state.sortCol = d.sortCol;
      }
      if (d.sortDir === 'asc' || d.sortDir === 'desc') {
        state.sortDir = d.sortDir;
      }
      updateSortIcons();
      $('filter-search').value = d.search || '';
      $('filter-sector').value = d.sector || '';
      $('filter-min-turnover').value = d.minTurnover || '';
      $('filter-rsi-min').value = d.rsiMin || '';
      $('filter-rsi-max').value = d.rsiMax || '';
      $('filter-hide-excluded').checked = d.hideExcluded ?? true;
      $('filter-equity-only').checked = d.equityOnly ?? false;
      $('filter-trend').value = d.trend || '';
      $('filter-zone').value = d.zone || '';
      $('filter-signal').value = d.signal || '';
      $('filter-cross-type').value = d.crossType || '';
      $('filter-dual-macd').value = d.dualMacd || '';
      $('filter-price-min').value = d.priceMin || '';
      $('filter-price-max').value = d.priceMax || '';
      $('filter-vol-surge-min').value = d.volSurgeMin || '';
      $('filter-days-cross-max').value = d.daysCrossMax || '';
      $('filter-min-vi').value = d.minVi || '';
      $('filter-above-ema20').checked = d.aboveEma20 ?? false;
      $('filter-ema20-50').checked = d.ema20_50 ?? false;
      $('filter-ema50-200').checked = d.ema50_200 ?? false;
      applyFiltersAndRender();
      flashButtonLabel('load-custom-preset-btn', 'โหลดแล้ว ✓', 1200, false);
    } catch (e) {
      console.error('Failed to load custom filter:', e);
    }
  }

  function checkCustomPresetButton() {
    const btn = $('load-custom-preset-btn');
    if (!btn) return;
    if (state.customFilter) {
      btn.classList.remove('hidden');
    } else {
      btn.classList.add('hidden');
    }
  }

  function resetAllFilters() {
    $('filter-search').value = '';
    $('filter-sector').value = '';
    $('filter-min-turnover').value = '';
    $('filter-rsi-min').value = '';
    $('filter-rsi-max').value = '';
    $('filter-hide-excluded').checked = true;
    $('filter-equity-only').checked = false;
    $('filter-trend').value = '';
    $('filter-zone').value = '';
    $('filter-signal').value = '';
    $('filter-cross-type').value = '';
    $('filter-dual-macd').value = '';
    $('filter-price-min').value = '';
    $('filter-price-max').value = '';
    $('filter-vol-surge-min').value = '';
    $('filter-days-cross-max').value = '';
    $('filter-min-vi').value = '';
    $('filter-above-ema20').checked = false;
    $('filter-ema20-50').checked = false;
    $('filter-ema50-200').checked = false;
    applyFiltersAndRender();
  }

  function exportCsv() {
    const rows = state.filteredStocks;
    if (!rows || rows.length === 0) return;

    const cols = [
      'symbol', 'short_name', 'sector', 'close', 'chg_pct', 'turnover_mb', 'vol_surge_ratio',
      'trend_status', 'rsi14', 'macd_12_26_9_hist', 'macd_12_26_9_hist_accel_pct', 'market_zone',
      'signal_validation_status', 'last_signal_cross_type', 'days_since_signal_cross', 'value_score', 'ai_decision', 'ai_confidence'
    ];
    const esc = (v) => {
      if (v === null || v === undefined) return '';
      let s = String(v);
      // Mitigate CSV formula injection for non-numeric strings
      if (typeof v === 'string' && /^[=+\-@\t\r]/.test(s)) {
        s = "'" + s;
      }
      s = s.replace(/"/g, '""');
      return /[",\r\n]/.test(s) ? `"${s}"` : s;
    };

    const csvLines = [
      cols.join(','),
      ...rows.map((r) => cols.map((c) => esc(r[c])).join(',')),
    ];

    const blob = new Blob(['\uFEFF' + csvLines.join('\n')], { type: 'text/csv;charset=utf-8;' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `thai-stock-screener-${state.selectedDate || 'latest'}.csv`;
    a.click();
    URL.revokeObjectURL(url);
  }

  // ==================== TAB 2: PORTFOLIO & QUEUE ====================
  async function loadPortfolioTab() {
    try {
      const [port, queue] = await Promise.all([
        fetchJson('/api/portfolio'),
        fetchJson('/api/autobuy-queue?limit=50'),
      ]);
      renderPortfolio(port);
      renderAutoBuyQueue(queue);
      state.portfolioLoaded = true;
    } catch (err) {
      console.error('Portfolio load error:', err);
      $('portfolio-tbody').innerHTML = `<tr><td colspan="12" class="py-10 text-center text-rose-400">โหลดข้อมูลพอร์ตล้มเหลว: ${escapeHtml(err.message)}</td></tr>`;
    }
  }

  function renderPortfolio(data) {
    const s = data.summary || {};
    $('port-kpi-holdings').textContent = fmtInt(s.holding_count);
    $('port-kpi-bot').textContent = fmtInt(s.bot_managed_count);
    $('port-kpi-value').textContent = fmtNum(s.total_market_value, 2);
    $('port-kpi-cost').textContent = fmtNum(s.total_cost, 2);

    const profitEl = $('port-kpi-profit');
    profitEl.className = `mt-1.5 text-2xl font-bold font-mono-num ${chgColorClass(s.total_profit)}`;
    profitEl.textContent = `${fmtNum(s.total_profit, 2)} (${fmtPct(s.total_profit_pct, 2)})`;

    const items = data.items || [];
    const tbody = $('portfolio-tbody');
    if (items.length === 0) {
      tbody.innerHTML = '<tr><td colspan="12" class="py-10 text-center text-slate-500">ไม่มีหุ้นในพอร์ต</td></tr>';
      return;
    }

    tbody.innerHTML = items.map((p) => `
      <tr data-symbol="${escapeHtml(p.symbol)}" class="cursor-pointer">
        <td class="py-2.5 px-3">
          <div class="flex items-center gap-1.5">
            <span class="font-mono-num font-semibold text-white">${escapeHtml(p.symbol)}</span>
            ${renderTvLink(p.symbol)}
          </div>
        </td>
        <td class="py-2.5 px-3 text-right font-mono-num">${fmtInt(p.current_volume)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-slate-300">${fmtNum(p.average_price, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-white">${fmtNum(p.market_price, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num font-medium ${chgColorClass(p.profit)}">${fmtNum(p.profit, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num font-medium ${chgColorClass(p.percent_profit)}">${fmtPct(p.percent_profit, 2)}</td>
        <td class="py-2.5 px-3 text-slate-300">${escapeHtml(p.trend_status || '—')}</td>
        <td class="py-2.5 px-3">
          <span class="text-xs text-slate-200">${escapeHtml(p.signal_type || '—')}</span>
          ${p.signal_reason ? `<div class="text-[10px] text-slate-400 max-w-[200px] truncate" title="${escapeHtml(p.signal_reason)}">${escapeHtml(p.signal_reason)}</div>` : ''}
        </td>
        <td class="py-2.5 px-3 text-right font-mono-num text-rose-400">${fmtNum(p.initial_stop_loss, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-amber-400">${fmtNum(p.trailing_stop_loss, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-slate-300">${fmtPct(p.buffer_to_initial_sl_pct, 2, false)}</td>
        <td class="py-2.5 px-3">
          ${p.is_managed_by_bot
            ? '<span class="px-2 py-0.5 rounded text-[11px] bg-amber-500/15 text-amber-400 border border-amber-500/30">BOT</span>'
            : '<span class="px-2 py-0.5 rounded text-[11px] bg-slate-800 text-slate-400">Manual</span>'}
        </td>
      </tr>
    `).join('');
  }

  function renderAutoBuyQueue(data) {
    const items = data.items || [];
    $('autobuy-total-badge').textContent = `${fmtInt(data.total || items.length)} รายการ`;
    const tbody = $('autobuy-tbody');
    if (items.length === 0) {
      tbody.innerHTML = '<tr><td colspan="10" class="py-10 text-center text-slate-500">ไม่มีรายการใน Auto-Buy Queue</td></tr>';
      return;
    }

    const statusCls = (st) => {
      const s = (st || '').toUpperCase();
      if (['EXECUTED', 'FILLED', 'DONE'].includes(s)) return 'bg-emerald-500/15 text-emerald-400 border-emerald-500/30';
      if (['PENDING', 'QUEUED', 'WAITING'].includes(s)) return 'bg-amber-500/15 text-amber-400 border-amber-500/30';
      if (['FAILED', 'ERROR', 'REJECTED', 'CANCELLED'].includes(s)) return 'bg-rose-500/15 text-rose-400 border-rose-500/30';
      return 'bg-slate-800 text-slate-300 border-slate-700';
    };

    tbody.innerHTML = items.map((q) => `
      <tr data-symbol="${escapeHtml(q.symbol)}" class="cursor-pointer">
        <td class="py-2.5 px-3 font-mono-num text-slate-300">${escapeHtml(q.trade_date || '—')}</td>
        <td class="py-2.5 px-3">
          <div class="flex items-center gap-1.5">
            <span class="font-mono-num font-semibold text-white">${escapeHtml(q.symbol)}</span>
            ${renderTvLink(q.symbol)}
          </div>
        </td>
        <td class="py-2.5 px-3 text-slate-300">${escapeHtml(q.source_type || '—')}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-white">${fmtInt(q.recommended_shares)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-emerald-400">${fmtNum(q.trigger_price, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-rose-400">${fmtNum(q.stop_loss_plan, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num">${isNum(q.confidence_score) ? fmtNum(q.confidence_score, 0) + '%' : '—'}</td>
        <td class="py-2.5 px-3 font-mono-num">${escapeHtml(q.vi_grade || '—')}</td>
        <td class="py-2.5 px-3"><span class="px-2 py-0.5 rounded text-[11px] font-medium border ${statusCls(q.status)}">${escapeHtml(q.status || '—')}</span></td>
        <td class="py-2.5 px-3 text-xs text-slate-400 max-w-[240px] truncate" title="${escapeHtml(q.error_message || q.execute_after || '')}">${escapeHtml(q.error_message || q.execute_after || '—')}</td>
      </tr>
    `).join('');
  }

  // ==================== TAB 3: AI RADAR ====================
  async function loadAiRadarTab() {
    const days = $('ai-days-select').value || '30';
    const decision = $('ai-decision-select').value || 'ALL';
    try {
      const data = await fetchJson(`/api/ai/history?days=${encodeURIComponent(days)}&decision=${encodeURIComponent(decision)}`);
      renderAiRadar(data);
      state.aiRadarLoaded = true;
    } catch (err) {
      console.error('AI Radar load error:', err);
      $('ai-history-tbody').innerHTML = `<tr><td colspan="11" class="py-10 text-center text-rose-400">โหลดข้อมูล AI Radar ล้มเหลว: ${escapeHtml(err.message)}</td></tr>`;
    }
  }

  function renderAiRadar(data) {
    const s = data.summary || {};
    $('ai-kpi-total').textContent = fmtInt(s.total_evals);
    $('ai-kpi-buy').textContent = fmtInt(s.buy_count);

    const fmtWinCard = (winPct, avgRet, sample) => {
      if (!isNum(winPct)) return '<span class="text-slate-500">ไม่มีข้อมูล</span>';
      return `<span class="text-emerald-400">${fmtNum(winPct, 1)}%</span> <span class="text-xs font-normal text-slate-400">(${fmtPct(avgRet, 2)}, n=${fmtInt(sample)})</span>`;
    };
    $('ai-kpi-5d').innerHTML = fmtWinCard(s.win_rate_5d_pct, s.avg_return_5d_pct, s.sample_5d);
    $('ai-kpi-10d').innerHTML = fmtWinCard(s.win_rate_10d_pct, s.avg_return_10d_pct, s.sample_10d);

    const items = data.items || [];
    const tbody = $('ai-history-tbody');
    if (items.length === 0) {
      tbody.innerHTML = '<tr><td colspan="11" class="py-10 text-center text-slate-500">ไม่มีประวัติการประเมินในช่วงที่เลือก</td></tr>';
      return;
    }

    tbody.innerHTML = items.map((a) => `
      <tr data-symbol="${escapeHtml(a.symbol)}" class="cursor-pointer">
        <td class="py-2.5 px-3 font-mono-num text-slate-300">${escapeHtml(a.trade_date || '—')}</td>
        <td class="py-2.5 px-3">
          <div class="flex items-center gap-1.5">
            <span class="font-mono-num font-semibold text-white">${escapeHtml(a.symbol)}</span>
            ${renderTvLink(a.symbol)}
            ${a.is_top_pick ? '<span class="px-1.5 py-0.2 rounded text-[10px] bg-purple-500/20 text-purple-400 border border-purple-500/30">TOP</span>' : ''}
          </div>
        </td>
        <td class="py-2.5 px-3">${renderAiVerdictCell({ ai_decision: a.decision, ai_confidence: null })}</td>
        <td class="py-2.5 px-3 text-right font-mono-num">${isNum(a.confidence_score) ? fmtNum(a.confidence_score, 0) + '%' : '—'}</td>
        <td class="py-2.5 px-3 font-mono-num text-amber-300">${escapeHtml(a.vi_grade || '—')}</td>
        <td class="py-2.5 px-3 text-slate-300">${escapeHtml(a.momentum_verdict || '—')}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-white">${fmtNum(a.entry_close, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num ${chgColorClass(a.ret_3d_pct)}">${fmtPct(a.ret_3d_pct, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num ${chgColorClass(a.ret_5d_pct)}">${fmtPct(a.ret_5d_pct, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num ${chgColorClass(a.ret_10d_pct)}">${fmtPct(a.ret_10d_pct, 2)}</td>
        <td class="py-2.5 px-3 text-xs text-slate-400 max-w-[260px] truncate" title="${escapeHtml(a.verdict_text || '')}">${escapeHtml(a.verdict_text || '—')}</td>
      </tr>
    `).join('');
  }

  // ==================== TAB 4: PERFORMANCE & HISTORY ====================
  async function loadPerformanceTab() {
    const days = $('perf-days-select')?.value || '0';
    try {
      const [summaryData] = await Promise.all([
        fetchJson(`/api/performance/summary?period=${encodeURIComponent(state.perfPeriodMode)}&days=${encodeURIComponent(days)}`),
        loadPerfTrades(),
        loadPerfOrders(),
      ]);
      state.perfData = summaryData;
      renderPerformanceDashboard(summaryData);
      state.performanceLoaded = true;
    } catch (err) {
      console.error('Performance load error:', err);
      $('perf-period-tbody').innerHTML = `<tr><td colspan="6" class="py-8 text-center text-rose-400">โหลดข้อมูลผลประกอบการล้มเหลว: ${escapeHtml(err.message)}</td></tr>`;
    }
  }

  async function loadPerfTrades() {
    const days = $('perf-days-select')?.value || '0';
    const symbol = ($('perf-trades-symbol')?.value || '').trim();
    const result = $('perf-trades-result')?.value || 'ALL';
    try {
      const url = `/api/performance/trades?days=${encodeURIComponent(days)}&symbol=${encodeURIComponent(symbol)}&result=${encodeURIComponent(result)}&limit=300`;
      const data = await fetchJson(url);
      state.perfTrades = data.items || [];
      renderClosedTradesTable(state.perfTrades);
    } catch (err) {
      console.error('Load closed trades error:', err);
      $('perf-trades-tbody').innerHTML = `<tr><td colspan="11" class="py-8 text-center text-rose-400">โหลดประวัติปิดไม้ล้มเหลว: ${escapeHtml(err.message)}</td></tr>`;
    }
  }

  async function loadPerfOrders() {
    const symbol = ($('perf-orders-symbol')?.value || '').trim();
    const side = $('perf-orders-side')?.value || 'ALL';
    const status = $('perf-orders-status')?.value || 'ALL';
    try {
      const url = `/api/performance/orders?symbol=${encodeURIComponent(symbol)}&side=${encodeURIComponent(side)}&status=${encodeURIComponent(status)}&limit=300`;
      const data = await fetchJson(url);
      state.perfOrders = data.items || [];
      renderOrdersTable(state.perfOrders);
    } catch (err) {
      console.error('Load orders error:', err);
      $('perf-orders-tbody').innerHTML = `<tr><td colspan="10" class="py-8 text-center text-rose-400">โหลดประวัติคำสั่งล้มเหลว: ${escapeHtml(err.message)}</td></tr>`;
    }
  }

  function renderPerformanceDashboard(data) {
    if (!data) return;
    const k = data.kpis || {};
    const tot = k.total_trades || 0;

    const netEl = $('perf-kpi-net-pnl');
    netEl.className = `mt-1.5 text-2xl font-bold font-mono-num ${chgColorClass(k.net_pnl_thb)}`;
    netEl.textContent = `${isNum(k.net_pnl_thb) ? (k.net_pnl_thb > 0 ? '+' : '') + fmtNum(k.net_pnl_thb, 2) : '—'} ฿`;
    $('perf-kpi-avg-pnl').textContent = `เฉลี่ย/ไม้: ${isNum(k.avg_pnl_thb) ? fmtNum(k.avg_pnl_thb, 2) + ' ฿' : '—'} (${fmtPct(k.avg_pnl_pct, 2)})`;

    $('perf-kpi-winrate').textContent = `${fmtNum(k.win_rate_pct, 1)}%`;
    if (tot > 0) {
      $('perf-wr-bar-win').style.width = `${((k.win_count || 0) / tot) * 100}%`;
      $('perf-wr-bar-be').style.width = `${((k.be_count || 0) / tot) * 100}%`;
      $('perf-wr-bar-loss').style.width = `${((k.loss_count || 0) / tot) * 100}%`;
    } else {
      $('perf-wr-bar-win').style.width = '0%';
      $('perf-wr-bar-be').style.width = '0%';
      $('perf-wr-bar-loss').style.width = '0%';
    }
    $('perf-kpi-wlb').textContent = `W ${fmtInt(k.win_count)} / L ${fmtInt(k.loss_count)} / BE ${fmtInt(k.be_count)}`;

    const pfEl = $('perf-kpi-pf');
    const pf = k.profit_factor;
    pfEl.className = `mt-1.5 text-2xl font-bold font-mono-num ${isNum(pf) && pf >= 1 ? 'text-emerald-400' : (isNum(pf) ? 'text-rose-400' : 'text-slate-400')}`;
    pfEl.textContent = isNum(pf) ? fmtNum(pf, 2) : '—';
    $('perf-kpi-gross').textContent = `กำไร +${fmtNum(k.gross_profit_thb, 0)} / ขาดทุน -${fmtNum(k.gross_loss_thb, 0)}`;

    $('perf-kpi-trades').textContent = fmtInt(tot);
    $('perf-kpi-hold').textContent = `ถือเฉลี่ย: ${fmtNum(k.avg_hold_days, 1)} วัน`;

    if (k.best_trade) {
      $('perf-kpi-best').textContent = `▲ ${k.best_trade.symbol} +${fmtNum(k.best_trade.pnl_thb, 2)}฿ (${fmtPct(k.best_trade.pnl_pct, 2)})`;
    } else {
      $('perf-kpi-best').textContent = '—';
    }
    if (k.worst_trade) {
      $('perf-kpi-worst').textContent = `▼ ${k.worst_trade.symbol} ${fmtNum(k.worst_trade.pnl_thb, 2)}฿ (${fmtPct(k.worst_trade.pnl_pct, 2)})`;
    } else {
      $('perf-kpi-worst').textContent = '—';
    }

    renderEquityChart(data.equity_curve || []);
    renderPeriodSummary();
    renderSymbolPnlTable();
  }

  function destroyPerfChart() {
    if (state.perfResizeObserver) {
      state.perfResizeObserver.disconnect();
      state.perfResizeObserver = null;
    }
    if (state.perfEquityChart) {
      state.perfEquityChart.remove();
      state.perfEquityChart = null;
    }
    const container = $('perf-equity-chart');
    if (container) container.innerHTML = '';
  }

  function renderEquityChart(curve) {
    destroyPerfChart();
    const container = $('perf-equity-chart');
    if (!container) return;

    const badge = $('perf-equity-badge');
    if (!curve || curve.length === 0) {
      if (badge) badge.textContent = 'ไม่มีข้อมูล';
      container.innerHTML = '<div class="h-full flex items-center justify-center text-xs text-slate-500">ยังไม่มีประวัติการปิดสถานะ</div>';
      return;
    }

    const lastPoint = curve[curve.length - 1];
    const lastVal = Number(lastPoint.cumulative_pnl_thb || 0);
    if (badge) {
      badge.className = `text-[11px] font-mono-num font-semibold ${chgColorClass(lastVal)}`;
      badge.textContent = `สะสมล่าสุด: ${lastVal > 0 ? '+' : ''}${fmtNum(lastVal, 2)} THB`;
    }

    if (!window.LightweightCharts) return;

    const isPositive = lastVal >= 0;
    const chart = LightweightCharts.createChart(container, {
      width: container.clientWidth || 500,
      height: container.clientHeight || 280,
      layout: {
        background: { type: 'solid', color: 'transparent' },
        textColor: '#94a3b8',
        fontFamily: 'JetBrains Mono, monospace',
        fontSize: 11,
      },
      grid: {
        vertLines: { color: 'rgba(30, 41, 59, 0.5)' },
        horzLines: { color: 'rgba(30, 41, 59, 0.5)' },
      },
      rightPriceScale: { borderColor: '#1e293b' },
      timeScale: { borderColor: '#1e293b', timeVisible: false },
    });

    const areaSeries = chart.addAreaSeries({
      lineColor: isPositive ? '#10b981' : '#f43f5e',
      topColor: isPositive ? 'rgba(16, 185, 129, 0.32)' : 'rgba(244, 63, 94, 0.32)',
      bottomColor: isPositive ? 'rgba(16, 185, 129, 0.02)' : 'rgba(244, 63, 94, 0.02)',
      lineWidth: 2,
      priceFormat: { type: 'price', precision: 2, minMove: 0.01 },
    });

    areaSeries.createPriceLine({
      price: 0,
      color: '#475569',
      lineWidth: 1,
      lineStyle: LightweightCharts.LineStyle.Dashed,
      axisLabelVisible: false,
    });

    areaSeries.setData(curve.map((pt) => ({
      time: pt.date,
      value: Number(pt.cumulative_pnl_thb || 0),
    })));
    chart.timeScale().fitContent();

    state.perfEquityChart = chart;
    state.perfResizeObserver = new ResizeObserver(() => {
      if (state.perfEquityChart && container.clientWidth > 0) {
        state.perfEquityChart.applyOptions({ width: container.clientWidth });
      }
    });
    state.perfResizeObserver.observe(container);
  }

  function renderPeriodSummary() {
    if (!state.perfData) return;
    const rows = state.perfPeriodMode === 'weekly'
      ? (state.perfData.weekly || [])
      : (state.perfData.monthly || []);

    const barsEl = $('perf-period-bars');
    const tbody = $('perf-period-tbody');

    if (rows.length === 0) {
      barsEl.innerHTML = '<div class="text-xs text-slate-500 text-center py-4">ไม่มีข้อมูลในช่วงที่เลือก</div>';
      tbody.innerHTML = '<tr><td colspan="6" class="py-6 text-center text-slate-500">ไม่มีข้อมูล</td></tr>';
      return;
    }

    const maxAbs = Math.max(...rows.map((r) => Math.abs(Number(r.pnl_thb || 0))), 1);
    barsEl.innerHTML = rows.slice(0, 8).map((r) => {
      const val = Number(r.pnl_thb || 0);
      const pctWidth = Math.max(4, (Math.abs(val) / maxAbs) * 100);
      const isPos = val >= 0;
      return `
        <div class="flex items-center gap-2 text-[11px]">
          <span class="w-16 font-mono-num text-slate-300 shrink-0">${escapeHtml(r.period)}</span>
          <div class="flex-1 h-4 bg-slate-950 rounded overflow-hidden flex items-center">
            <div class="h-full rounded ${isPos ? 'bg-emerald-500/80' : 'bg-rose-500/80'}" style="width:${pctWidth.toFixed(1)}%"></div>
          </div>
          <span class="w-20 text-right font-mono-num font-medium ${chgColorClass(val)}">${val > 0 ? '+' : ''}${fmtNum(val, 0)} ฿</span>
        </div>
      `;
    }).join('');

    tbody.innerHTML = rows.map((r) => `
      <tr class="hover:bg-slate-800/40">
        <td class="py-2 px-3 font-mono-num text-white" title="${escapeHtml(r.symbols || '')}">${escapeHtml(r.period)}</td>
        <td class="py-2 px-3 text-right font-mono-num text-slate-300">${fmtInt(r.trades)}</td>
        <td class="py-2 px-3 text-center font-mono-num">
          <span class="text-emerald-400">${fmtInt(r.win)}</span>/<span class="text-rose-400">${fmtInt(r.loss)}</span>
        </td>
        <td class="py-2 px-3 text-right font-mono-num text-slate-300">${fmtNum(r.win_rate_pct, 1)}%</td>
        <td class="py-2 px-3 text-right font-mono-num font-medium ${chgColorClass(r.pnl_thb)}">${Number(r.pnl_thb || 0) > 0 ? '+' : ''}${fmtNum(r.pnl_thb, 2)}</td>
        <td class="py-2 px-3 text-right font-mono-num ${chgColorClass(r.avg_pct)}">${fmtPct(r.avg_pct, 2)}</td>
      </tr>
    `).join('');
  }

  function renderSymbolPnlTable() {
    if (!state.perfData) return;
    const search = ($('perf-sym-search')?.value || '').trim().toUpperCase();
    const sortMode = $('perf-sym-sort')?.value || 'pnl_desc';

    let rows = (state.perfData.by_symbol || []).slice();
    if (search) {
      rows = rows.filter((r) => (r.symbol || '').toUpperCase().includes(search));
    }

    rows.sort((a, b) => {
      if (sortMode === 'pnl_asc') return (a.pnl_thb || 0) - (b.pnl_thb || 0);
      if (sortMode === 'wr_desc') return (b.win_rate_pct || 0) - (a.win_rate_pct || 0);
      if (sortMode === 'trades_desc') return (b.trades || 0) - (a.trades || 0);
      if (sortMode === 'avg_pct_desc') return (b.avg_pct || 0) - (a.avg_pct || 0);
      return (b.pnl_thb || 0) - (a.pnl_thb || 0);
    });

    $('perf-sym-count').textContent = `${fmtInt(rows.length)} ตัว`;
    const tbody = $('perf-symbol-tbody');
    if (rows.length === 0) {
      tbody.innerHTML = '<tr><td colspan="10" class="py-8 text-center text-slate-500">ไม่พบข้อมูลหุ้นในช่วงที่เลือก</td></tr>';
      return;
    }

    tbody.innerHTML = rows.map((r) => `
      <tr data-symbol="${escapeHtml(r.symbol)}" class="cursor-pointer">
        <td class="py-2.5 px-3">
          <div class="flex items-center gap-1.5">
            <span class="font-mono-num font-semibold text-white">${escapeHtml(r.symbol)}</span>
            ${renderTvLink(r.symbol)}
          </div>
        </td>
        <td class="py-2.5 px-3 text-right font-mono-num text-slate-200">${fmtInt(r.trades)}</td>
        <td class="py-2.5 px-3 text-center font-mono-num">
          <span class="text-emerald-400">${fmtInt(r.win)}</span> / <span class="text-rose-400">${fmtInt(r.loss)}</span> / <span class="text-slate-400">${fmtInt(r.be)}</span>
        </td>
        <td class="py-2.5 px-3 text-right font-mono-num text-slate-300">${fmtNum(r.win_rate_pct, 1)}%</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-slate-300">${fmtInt(r.total_volume)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num font-semibold ${chgColorClass(r.pnl_thb)}">${Number(r.pnl_thb || 0) > 0 ? '+' : ''}${fmtNum(r.pnl_thb, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num ${chgColorClass(r.avg_pct)}">${fmtPct(r.avg_pct, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-[11px]">
          <span class="text-emerald-400">${fmtPct(r.max_win_pct, 1)}</span> / <span class="text-rose-400">${fmtPct(r.max_loss_pct, 1)}</span>
        </td>
        <td class="py-2.5 px-3 text-right font-mono-num text-slate-300">${fmtNum(r.avg_hold_days, 1)}</td>
        <td class="py-2.5 px-3 font-mono-num text-slate-400">${escapeHtml(r.last_closed_date || '—')}</td>
      </tr>
    `).join('');
  }

  function renderClosedTradesTable(items) {
    const tbody = $('perf-trades-tbody');
    if (!items || items.length === 0) {
      tbody.innerHTML = '<tr><td colspan="11" class="py-8 text-center text-slate-500">ไม่พบประวัติปิดไม้ตามเงื่อนไข</td></tr>';
      return;
    }

    tbody.innerHTML = items.map((t) => `
      <tr data-symbol="${escapeHtml(t.symbol)}" class="cursor-pointer">
        <td class="py-2.5 px-3 font-mono-num text-slate-300">${escapeHtml(t.closed_date || '—')}</td>
        <td class="py-2.5 px-3">
          <div class="flex items-center gap-1.5">
            <span class="font-mono-num font-semibold text-white">${escapeHtml(t.symbol)}</span>
            ${renderTvLink(t.symbol)}
          </div>
        </td>
        <td class="py-2.5 px-3 font-mono-num text-slate-400">${escapeHtml(t.entry_date || '—')}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-slate-300">${fmtInt(t.hold_days)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-slate-200">${fmtInt(t.volume)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-slate-300">${fmtNum(t.entry_price, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-white">${fmtNum(t.closed_price, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num font-semibold ${chgColorClass(t.pnl_thb)}">${Number(t.pnl_thb || 0) > 0 ? '+' : ''}${fmtNum(t.pnl_thb, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num font-medium ${chgColorClass(t.pnl_pct)}">${fmtPct(t.pnl_pct, 2)}</td>
        <td class="py-2.5 px-3 text-xs text-slate-300">${escapeHtml(t.exit_reason || '—')}</td>
        <td class="py-2.5 px-3 font-mono-num text-xs text-slate-400">${escapeHtml(t.broker_order_no || '—')}</td>
      </tr>
    `).join('');
  }

  function renderOrdersTable(items) {
    const tbody = $('perf-orders-tbody');
    if (!items || items.length === 0) {
      tbody.innerHTML = '<tr><td colspan="10" class="py-8 text-center text-slate-500">ไม่พบประวัติคำสั่งตามเงื่อนไข</td></tr>';
      return;
    }

    const statusBadge = (st) => {
      const s = (st || '').toUpperCase();
      if (s === 'FILLED') return 'bg-emerald-500/15 text-emerald-400 border-emerald-500/30';
      if (s === 'PENDING') return 'bg-amber-500/15 text-amber-400 border-amber-500/30';
      if (s === 'EXPIRED' || s === 'CANCELLED') return 'bg-slate-800 text-slate-400 border-slate-700';
      if (s === 'REJECTED') return 'bg-rose-500/15 text-rose-400 border-rose-500/30';
      return 'bg-slate-800 text-slate-300 border-slate-700';
    };

    const fmtTs = (ts) => (ts ? String(ts).replace('T', ' ').slice(0, 19) : '—');

    tbody.innerHTML = items.map((o) => `
      <tr data-symbol="${escapeHtml(o.symbol)}" class="cursor-pointer">
        <td class="py-2.5 px-3 font-mono-num text-xs text-slate-300">${escapeHtml(fmtTs(o.created_at))}</td>
        <td class="py-2.5 px-3">
          <div class="flex items-center gap-1.5">
            <span class="font-mono-num font-semibold text-white">${escapeHtml(o.symbol)}</span>
            ${renderTvLink(o.symbol)}
          </div>
        </td>
        <td class="py-2.5 px-3">
          <span class="px-1.5 py-0.5 rounded text-[10px] font-semibold border ${o.side === 'BUY' ? 'bg-emerald-500/15 text-emerald-400 border-emerald-500/30' : 'bg-rose-500/15 text-rose-400 border-rose-500/30'}">${escapeHtml(o.side || '—')}</span>
        </td>
        <td class="py-2.5 px-3 text-xs text-slate-300">${escapeHtml(o.order_type || '—')}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-slate-200">${fmtInt(o.volume)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-slate-300">${fmtNum(o.target_price, 2)}</td>
        <td class="py-2.5 px-3 text-right font-mono-num text-white">${fmtNum(o.executed_price, 2)}</td>
        <td class="py-2.5 px-3"><span class="px-2 py-0.5 rounded text-[11px] font-medium border ${statusBadge(o.status)}">${escapeHtml(o.status || '—')}</span></td>
        <td class="py-2.5 px-3 font-mono-num text-xs text-slate-400">${escapeHtml(o.broker_order_no || '—')}</td>
        <td class="py-2.5 px-3 text-xs text-slate-400 max-w-[200px] truncate" title="${escapeHtml(o.error_message || '')}">${escapeHtml(o.error_message || '—')}</td>
      </tr>
    `).join('');
  }

  function exportGenericCsv(filename, rows, cols) {
    if (!rows || rows.length === 0) return;
    const esc = (v) => {
      if (v === null || v === undefined) return '';
      let s = String(v);
      if (typeof v === 'string' && /^[=+\-@\t\r]/.test(s)) s = "'" + s;
      s = s.replace(/"/g, '""');
      return /[",\r\n]/.test(s) ? `"${s}"` : s;
    };
    const csvLines = [cols.join(','), ...rows.map((r) => cols.map((c) => esc(r[c])).join(','))];
    const blob = new Blob(['\uFEFF' + csvLines.join('\n')], { type: 'text/csv;charset=utf-8;' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
  }

  // ==================== STOCK DETAIL DRAWER ====================
  async function openStockDrawer(symbol, opts = {}) {
    if (!symbol) return;
    const historyMode = opts.historyMode || 'push';
    const upperSym = String(symbol).trim().toUpperCase();
    state.drawerSymbol = upperSym;
    if (historyMode !== 'none') syncUrl(historyMode);

    const backdrop = $('stock-drawer-backdrop');
    const drawer = $('stock-drawer');
    backdrop.classList.remove('hidden');
    requestAnimationFrame(() => {
      backdrop.classList.remove('opacity-0');
      drawer.classList.remove('drawer-closed');
      drawer.classList.add('drawer-open');
    });

    $('drawer-symbol').textContent = upperSym;
    const tvLink = $('drawer-tv-link');
    if (tvLink) tvLink.href = tradingViewUrl(upperSym);
    $('drawer-subtitle').textContent = 'กำลังโหลดข้อมูล...';
    $('drawer-close-price').textContent = '—';
    $('drawer-chg-pct').textContent = '';
    $('drawer-badges').innerHTML = '';
    updateDrawerStarIcon();

    try {
      const [detail, chartData] = await Promise.all([
        fetchJson(`/api/stocks/${encodeURIComponent(upperSym)}/detail`),
        fetchJson(`/api/stocks/${encodeURIComponent(upperSym)}/chart?days=${state.chartTimeframe}`),
      ]);

      // Guard if user switched stocks while fetching
      if (state.drawerSymbol !== upperSym) return;

      state.drawerDetail = detail;
      state.chartCandles = (chartData.candles || []).slice().sort((a, b) => a.date.localeCompare(b.date));

      renderDrawerDetail(detail);
      renderCharts();
    } catch (err) {
      console.error('Drawer load error:', err);
      $('drawer-subtitle').textContent = `โหลดข้อมูลล้มเหลว: ${err.message}`;
    }
  }

  function closeStockDrawer(opts = {}) {
    const historyMode = opts.historyMode || 'push';
    const hadDrawer = Boolean(state.drawerSymbol);
    const backdrop = $('stock-drawer-backdrop');
    const drawer = $('stock-drawer');
    drawer.classList.remove('drawer-open');
    drawer.classList.add('drawer-closed');
    backdrop.classList.add('opacity-0');
    setTimeout(() => {
      if (!state.drawerSymbol) {
        backdrop.classList.add('hidden');
      }
    }, 220);
    destroyCharts();
    state.drawerSymbol = null;
    if (hadDrawer && historyMode !== 'none') syncUrl(historyMode);
  }

  function updateDrawerStarIcon() {
    const btn = $('drawer-star-btn');
    if (!btn) return;
    const starred = state.watchlist.has(state.drawerSymbol);
    btn.className = `transition ${starred ? 'text-amber-400' : 'text-slate-500 hover:text-amber-300'}`;
    btn.innerHTML = starred ? '<span class="text-xl leading-none">★</span>' : '<span class="text-xl leading-none">☆</span>';
  }

  function renderDrawerDetail(detail) {
    const snap = detail.snapshot || {};
    const vi = detail.vi_score;
    const aiList = detail.ai_history || [];
    const pos = detail.portfolio_position;

    $('drawer-symbol').textContent = detail.symbol;
    $('drawer-subtitle').textContent = [snap.short_name, snap.sector, snap.industry].filter(Boolean).join(' • ') || '—';
    $('drawer-close-price').textContent = isNum(snap.close) ? `฿${fmtNum(snap.close, 2)}` : '—';

    const chgEl = $('drawer-chg-pct');
    chgEl.textContent = fmtPct(snap.chg_pct, 2);
    chgEl.className = `text-xs font-semibold font-mono-num px-2 py-0.5 rounded ${
      isNum(snap.chg_pct) && snap.chg_pct > 0
        ? 'bg-emerald-500/15 text-emerald-400'
        : isNum(snap.chg_pct) && snap.chg_pct < 0
          ? 'bg-rose-500/15 text-rose-400'
          : 'bg-slate-800 text-slate-300'
    }`;

    const badges = [];
    if (snap.trend_status) badges.push(`<span class="px-2 py-0.5 rounded text-[11px] bg-slate-800 text-slate-200">${escapeHtml(snap.trend_status.toUpperCase())}</span>`);
    if (snap.market_zone) badges.push(renderZoneBadge(snap.market_zone));
    if (snap.is_bot_pick) badges.push('<span class="px-2 py-0.5 rounded text-[11px] font-semibold bg-amber-500/20 text-amber-400 border border-amber-500/30">BOT PICK</span>');
    $('drawer-badges').innerHTML = badges.join('');

    // Bot Banner
    const botBanner = $('drawer-bot-banner');
    if (snap.is_bot_pick && (snap.bot_reason || snap.bot_strategy)) {
      botBanner.classList.remove('hidden');
      $('drawer-bot-strategy').textContent = `Bot Pick • ${snap.bot_strategy || 'Strategy'}`;
      $('drawer-bot-reason').textContent = snap.bot_reason || '';
    } else {
      botBanner.classList.add('hidden');
    }

    // Trade Plan Calculator init
    $('calc-atr-badge').textContent = `ATR14: ${fmtNum(snap.atr14, 2)}`;
    if (isNum(snap.close)) {
      $('calc-entry').value = Number(snap.close).toFixed(2);
    }
    recalculateTradePlan();

    // Manual Buy Order Form init
    initManualOrderForm(snap);

    // Portfolio Position
    const portBody = $('drawer-portfolio-body');
    if (pos) {
      portBody.innerHTML = `
        <div class="grid grid-cols-2 sm:grid-cols-3 gap-2.5">
          <div><span class="text-slate-400 block text-[11px]">Shares</span><span class="font-mono-num text-white font-semibold">${fmtInt(pos.current_volume)}</span></div>
          <div><span class="text-slate-400 block text-[11px]">Avg / Market</span><span class="font-mono-num text-slate-200">${fmtNum(pos.average_price, 2)} / ${fmtNum(pos.market_price, 2)}</span></div>
          <div><span class="text-slate-400 block text-[11px]">P&amp;L</span><span class="font-mono-num font-semibold ${chgColorClass(pos.profit)}">${fmtNum(pos.profit, 2)} (${fmtPct(pos.percent_profit, 2)})</span></div>
          <div><span class="text-slate-400 block text-[11px]">Initial SL</span><span class="font-mono-num text-rose-400">${fmtNum(pos.initial_stop_loss, 2)}</span></div>
          <div><span class="text-slate-400 block text-[11px]">Trailing SL</span><span class="font-mono-num text-amber-400">${fmtNum(pos.trailing_stop_loss, 2)}</span></div>
          <div><span class="text-slate-400 block text-[11px]">Signal</span><span class="text-slate-200">${escapeHtml(pos.signal_type || '—')}</span></div>
        </div>
      `;
    } else {
      portBody.innerHTML = '<span class="text-slate-500">ยังไม่มีหุ้นตัวนี้ในพอร์ต</span>';
    }

    // Technical Snapshot Grid
    const techItems = [
      ['EMA20', fmtNum(snap.ema20, 2)],
      ['EMA50', fmtNum(snap.ema50, 2)],
      ['EMA200', fmtNum(snap.ema200, 2)],
      ['RSI14', fmtNum(snap.rsi14, 1)],
      ['Vol Surge', isNum(snap.vol_surge_ratio) ? fmtNum(snap.vol_surge_ratio, 2) + 'x' : '—'],
      ['MACD Accel%', fmtPct(snap.macd_12_26_9_hist_accel_pct, 1)],
      ['Dual MACD', snap.dual_macd_confluence || '—'],
      ['Days in Zone', isNum(snap.days_in_current_zone) ? fmtInt(snap.days_in_current_zone) + 'd' : '—'],
      ['Last Cross', snap.last_signal_cross_type ? `${snap.last_signal_cross_type} (${fmtInt(snap.days_since_signal_cross)}d)` : '—'],
    ];
    $('drawer-tech-grid').innerHTML = techItems.map(([k, v]) => `
      <div class="bg-slate-950/70 rounded-lg px-2.5 py-2">
        <span class="text-[10px] text-slate-400 block">${escapeHtml(k)}</span>
        <span class="font-mono-num text-slate-200 font-medium">${escapeHtml(v)}</span>
      </div>
    `).join('');

    // VI Fundamental Scores
    const viSummary = $('drawer-vi-summary');
    const viBars = $('drawer-vi-bars');
    if (vi && isNum(vi.value_score)) {
      viSummary.textContent = `Score: ${fmtNum(vi.value_score, 1)} ${isNum(vi.rank) ? `• Rank #${fmtInt(vi.rank)}` : ''}`;
      const metrics = [
        ['PE Score', vi.pe_score],
        ['PBV Score', vi.pbv_score],
        ['ROE Score', vi.roe_score],
        ['ROA Score', vi.roa_score],
        ['Yield Score', vi.yield_score],
        ['EPS Score', vi.eps_score],
        ['DPS Score', vi.dps_score],
        ['NPM Score', vi.npm_score],
        ['MG Score', vi.mg_score],
        ['D/E Score', vi.de_score],
        ['PEG Score', vi.peg_score],
        ['CG Score', vi.cg_score],
      ];
      viBars.innerHTML = metrics.map(([label, val]) => {
        const pct = isNum(val) ? Math.max(0, Math.min(100, Number(val))) : 0;
        const barCls = pct >= 70 ? 'bg-emerald-500' : pct >= 40 ? 'bg-amber-500' : 'bg-rose-500';
        return `
          <div class="bg-slate-950/60 rounded-lg p-2.5 space-y-1.5">
            <div class="flex justify-between text-[11px]">
              <span class="text-slate-400">${label}</span>
              <span class="font-mono-num text-slate-200">${fmtNum(val, 1)}</span>
            </div>
            <div class="w-full h-1.5 bg-slate-800 rounded-full overflow-hidden">
              <div class="${barCls} h-full rounded-full" style="width: ${pct}%"></div>
            </div>
          </div>
        `;
      }).join('');
    } else {
      viSummary.textContent = '—';
      viBars.innerHTML = '<span class="text-slate-500">ไม่มีข้อมูล VI Score</span>';
    }

    // AI Evaluation History
    const aiBox = $('drawer-ai-history');
    if (aiList.length > 0) {
      aiBox.innerHTML = aiList.map((a) => `
        <div class="bg-slate-950/70 border border-slate-800/80 rounded-lg p-3 space-y-1.5">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div class="flex items-center gap-2">
              <span class="font-mono-num text-slate-400">${escapeHtml(a.trade_date)}</span>
              ${renderAiVerdictCell({ ai_decision: a.decision, ai_confidence: a.confidence_score })}
              ${a.vi_grade ? `<span class="px-1.5 py-0.5 rounded bg-slate-800 text-amber-300 font-mono-num text-[11px]">VI: ${escapeHtml(a.vi_grade)}</span>` : ''}
            </div>
            <span class="text-[11px] text-slate-500">${escapeHtml(a.provider_used || '')}</span>
          </div>
          ${a.verdict_text ? `<p class="text-slate-300 leading-relaxed">${escapeHtml(a.verdict_text)}</p>` : ''}
        </div>
      `).join('');
    } else {
      aiBox.innerHTML = '<span class="text-slate-500">ไม่มีประวัติการประเมินจาก AI</span>';
    }
  }

  function recalculateTradePlan() {
    const snap = state.drawerDetail?.snapshot || {};
    const atr = Number(snap.atr14);
    const budget = Number($('calc-budget').value);
    const riskPct = Number($('calc-risk-pct').value);
    const mult = Number($('calc-atr-mult').value);
    const entry = Number($('calc-entry').value);

    const setDash = () => {
      $('calc-out-sl').textContent = '—';
      $('calc-out-tp1').textContent = '—';
      $('calc-out-tp2').textContent = '—';
      $('calc-out-shares').textContent = '—';
      $('calc-out-cost').textContent = '—';
      $('calc-out-loss').textContent = '—';
    };

    if (!isNum(atr) || atr <= 0 || !isNum(entry) || entry <= 0 || !isNum(budget) || budget <= 0 || !isNum(riskPct) || riskPct <= 0 || !isNum(mult) || mult <= 0) {
      setDash();
      return;
    }

    const sl = Math.max(0.01, entry - atr * mult);
    const riskPerShare = entry - sl;
    if (riskPerShare <= 0) {
      setDash();
      return;
    }

    const tp1 = entry + riskPerShare * 2;
    const tp2 = entry + riskPerShare * 3;
    const maxRiskAmt = budget * (riskPct / 100);
    const sharesByRisk = Math.floor(maxRiskAmt / riskPerShare);
    const sharesByBudget = Math.floor(budget / entry);
    const shares = Math.floor(Math.min(sharesByRisk, sharesByBudget) / 100) * 100;
    const posCost = shares * entry;
    const maxLoss = shares * riskPerShare;

    $('calc-out-sl').textContent = `฿${fmtNum(sl, 2)}`;
    $('calc-out-tp1').textContent = `฿${fmtNum(tp1, 2)}`;
    $('calc-out-tp2').textContent = `฿${fmtNum(tp2, 2)}`;
    $('calc-out-shares').textContent = `${fmtInt(shares)} หุ้น`;
    $('calc-out-cost').textContent = `฿${fmtNum(posCost, 0)}`;
    $('calc-out-loss').textContent = `-฿${fmtNum(maxLoss, 0)} (${fmtNum(riskPerShare, 2)}/sh)`;
  }

  // ==================== TRADINGVIEW LIGHTWEIGHT CHARTS v4.2.1 ====================
  function destroyCharts() {
    if (state.chartResizeObserver) {
      state.chartResizeObserver.disconnect();
      state.chartResizeObserver = null;
    }
    if (state.mainChart) {
      state.mainChart.remove();
      state.mainChart = null;
    }
    if (state.subChart) {
      state.subChart.remove();
      state.subChart = null;
    }
    const mainEl = $('tv-main-chart');
    const subEl = $('tv-sub-chart');
    if (mainEl) mainEl.innerHTML = '';
    if (subEl) subEl.innerHTML = '';
  }

  function renderCharts() {
    destroyCharts();

    const mainEl = $('tv-main-chart');
    const subEl = $('tv-sub-chart');
    if (!mainEl || !subEl || !window.LightweightCharts) return;

    const candles = state.chartCandles;
    if (!candles || candles.length === 0) {
      mainEl.innerHTML = '<div class="h-full flex items-center justify-center text-xs text-slate-500">ไม่มีข้อมูลกราฟ</div>';
      subEl.innerHTML = '';
      return;
    }

    const baseOpts = {
      layout: {
        background: { color: '#0b1120' },
        textColor: '#94a3b8',
        fontFamily: "'JetBrains Mono', monospace",
        fontSize: 11,
      },
      grid: {
        vertLines: { color: 'rgba(30, 41, 59, 0.5)' },
        horzLines: { color: 'rgba(30, 41, 59, 0.5)' },
      },
      crosshair: {
        mode: LightweightCharts.CrosshairMode.Normal,
      },
      rightPriceScale: {
        borderColor: '#1e293b',
      },
      timeScale: {
        borderColor: '#1e293b',
        timeVisible: false,
      },
    };

    const mainChart = LightweightCharts.createChart(mainEl, {
      ...baseOpts,
      width: mainEl.clientWidth,
      height: mainEl.clientHeight || 320,
    });
    state.mainChart = mainChart;

    const candleSeries = mainChart.addCandlestickSeries({
      upColor: '#10b981',
      downColor: '#f43f5e',
      borderVisible: false,
      wickUpColor: '#10b981',
      wickDownColor: '#f43f5e',
    });

    candleSeries.setData(
      candles
        .filter((c) => isNum(c.open) && isNum(c.high) && isNum(c.low) && isNum(c.close))
        .map((c) => ({
          time: c.date,
          open: Number(c.open),
          high: Number(c.high),
          low: Number(c.low),
          close: Number(c.close),
        }))
    );

    // Volume histogram (bottom 20%)
    const volSeries = mainChart.addHistogramSeries({
      priceFormat: { type: 'volume' },
      priceScaleId: '',
    });
    volSeries.priceScale().applyOptions({
      scaleMargins: { top: 0.8, bottom: 0 },
    });
    volSeries.setData(
      candles
        .filter((c) => isNum(c.volume))
        .map((c) => ({
          time: c.date,
          value: Number(c.volume),
          color: Number(c.close) >= Number(c.open) ? 'rgba(16, 185, 129, 0.32)' : 'rgba(244, 63, 94, 0.32)',
        }))
    );

    // Overlay helper
    const addLineOverlay = (field, color, lineWidth = 1) => {
      const series = mainChart.addLineSeries({
        color,
        lineWidth,
        priceLineVisible: false,
        lastValueVisible: false,
      });
      series.setData(
        candles
          .filter((c) => isNum(c[field]))
          .map((c) => ({ time: c.date, value: Number(c[field]) }))
      );
    };

    if ($('toggle-ema20').checked) addLineOverlay('ema20', '#38bdf8', 1.5);
    if ($('toggle-ema50').checked) addLineOverlay('ema50', '#fbbf24', 1.5);
    if ($('toggle-ema200').checked) addLineOverlay('ema200', '#fb7185', 1.5);
    if ($('toggle-bb').checked) {
      addLineOverlay('bb_upper', 'rgba(192, 132, 252, 0.65)', 1);
      addLineOverlay('bb_lower', 'rgba(192, 132, 252, 0.65)', 1);
    }

    // Crosshair OHLCV legend
    const candleByDate = new Map(candles.map((c) => [c.date, c]));
    mainChart.subscribeCrosshairMove((param) => {
      const legend = $('chart-ohlc-legend');
      if (!param || !param.time) return;
      const c = candleByDate.get(param.time);
      if (!c) return;
      legend.innerHTML = `
        <span class="text-slate-300">${escapeHtml(c.date)}</span>
        <span>O: <strong class="text-white">${fmtNum(c.open, 2)}</strong></span>
        <span>H: <strong class="text-emerald-400">${fmtNum(c.high, 2)}</strong></span>
        <span>L: <strong class="text-rose-400">${fmtNum(c.low, 2)}</strong></span>
        <span>C: <strong class="text-white">${fmtNum(c.close, 2)}</strong></span>
        <span>Vol: <strong class="text-slate-300">${fmtInt(c.volume)}</strong></span>
      `;
    });

    // Sub-chart (MACD or RSI)
    const subChart = LightweightCharts.createChart(subEl, {
      ...baseOpts,
      width: subEl.clientWidth,
      height: subEl.clientHeight || 145,
    });
    state.subChart = subChart;

    if (state.subChartMode === 'macd') {
      const histSeries = subChart.addHistogramSeries({ priceLineVisible: false, lastValueVisible: false });
      histSeries.setData(
        candles
          .filter((c) => isNum(c.macd_12_26_9_hist))
          .map((c) => ({
            time: c.date,
            value: Number(c.macd_12_26_9_hist),
            color: Number(c.macd_12_26_9_hist) >= 0 ? 'rgba(16, 185, 129, 0.6)' : 'rgba(244, 63, 94, 0.6)',
          }))
      );

      const macdLine = subChart.addLineSeries({ color: '#38bdf8', lineWidth: 1.5, priceLineVisible: false, lastValueVisible: false });
      macdLine.setData(candles.filter((c) => isNum(c.macd_12_26_9)).map((c) => ({ time: c.date, value: Number(c.macd_12_26_9) })));

      const sigLine = subChart.addLineSeries({ color: '#fb923c', lineWidth: 1.5, priceLineVisible: false, lastValueVisible: false });
      sigLine.setData(candles.filter((c) => isNum(c.macd_12_26_9_signal)).map((c) => ({ time: c.date, value: Number(c.macd_12_26_9_signal) })));
    } else {
      const rsiSeries = subChart.addLineSeries({ color: '#a78bfa', lineWidth: 1.8, priceLineVisible: false });
      rsiSeries.setData(candles.filter((c) => isNum(c.rsi14)).map((c) => ({ time: c.date, value: Number(c.rsi14) })));

      [70, 50, 30].forEach((lvl) => {
        rsiSeries.createPriceLine({
          price: lvl,
          color: lvl === 50 ? 'rgba(148, 163, 184, 0.35)' : 'rgba(251, 191, 36, 0.45)',
          lineWidth: 1,
          lineStyle: LightweightCharts.LineStyle.Dashed,
          axisLabelVisible: true,
        });
      });
    }

    mainChart.timeScale().fitContent();
    subChart.timeScale().fitContent();

    // Sync timeScale pan/zoom
    let isSyncing = false;
    mainChart.timeScale().subscribeVisibleLogicalRangeChange((range) => {
      if (isSyncing || !range || !state.subChart) return;
      isSyncing = true;
      state.subChart.timeScale().setVisibleLogicalRange(range);
      isSyncing = false;
    });
    subChart.timeScale().subscribeVisibleLogicalRangeChange((range) => {
      if (isSyncing || !range || !state.mainChart) return;
      isSyncing = true;
      state.mainChart.timeScale().setVisibleLogicalRange(range);
      isSyncing = false;
    });

    // Responsive ResizeObserver
    state.chartResizeObserver = new ResizeObserver(() => {
      if (state.mainChart && mainEl.clientWidth > 0) {
        state.mainChart.applyOptions({ width: mainEl.clientWidth });
      }
      if (state.subChart && subEl.clientWidth > 0) {
        state.subChart.applyOptions({ width: subEl.clientWidth });
      }
    });
    state.chartResizeObserver.observe(mainEl);
  }

  // ==================== EVENT BINDINGS ====================
  function bindEvents() {
    // Navigation tabs
    document.querySelectorAll('.nav-tab').forEach((btn) => {
      btn.addEventListener('click', () => {
        const tab = btn.dataset.tab;
        state.drawerSymbol = state.drawerSymbol; // keep drawer state explicit
        applyTabUi(tab, true);
        syncUrl('push');
      });
    });

    // Browser Back / Forward support
    window.addEventListener('popstate', () => {
      applyRouteFromUrl();
    });

    // Trade Date change & Refresh
    $('tradeDateSelect').addEventListener('change', (e) => {
      state.selectedDate = e.target.value;
      syncUrl('push');
      loadDateData(state.selectedDate);
    });

    $('refreshBtn').addEventListener('click', () => {
      if (state.activeTab === 'screener') loadDateData(state.selectedDate);
      else if (state.activeTab === 'portfolio') loadPortfolioTab();
      else if (state.activeTab === 'ai-radar') loadAiRadarTab();
      else if (state.activeTab === 'performance') loadPerformanceTab();
    });

    // Quick Presets
    document.querySelectorAll('.preset-btn').forEach((btn) => {
      btn.addEventListener('click', () => {
        applyPresetUi(btn.dataset.preset);
        syncUrl('push');
        applyFiltersAndRender();
      });
    });

    // Quick Sort Select
    $('quick-sort-select')?.addEventListener('change', (e) => {
      const [col, dir] = (e.target.value || '').split(':');
      if (col) {
        state.sortCol = col;
        state.sortDir = dir === 'asc' ? 'asc' : 'desc';
        applyFiltersAndRender();
      }
    });

    // Filters (debounced for text/number inputs, immediate for selects/checkboxes)
    const debouncedFilter = debounce(applyFiltersAndRender, 150);
    ['filter-search', 'filter-min-turnover', 'filter-rsi-min', 'filter-rsi-max',
      'filter-price-min', 'filter-price-max', 'filter-vol-surge-min', 'filter-days-cross-max', 'filter-min-vi']
      .forEach((id) => $(id)?.addEventListener('input', debouncedFilter));

    ['filter-sector', 'filter-hide-excluded', 'filter-equity-only', 'filter-trend',
      'filter-zone', 'filter-signal', 'filter-cross-type', 'filter-dual-macd', 'filter-above-ema20', 'filter-ema20-50', 'filter-ema50-200']
      .forEach((id) => $(id)?.addEventListener('change', applyFiltersAndRender));

    $('toggle-advanced-btn').addEventListener('click', () => {
      $('advanced-filters-panel').classList.toggle('hidden');
    });

    $('save-custom-preset-btn').addEventListener('click', saveCustomFilterPreset);
    $('load-custom-preset-btn').addEventListener('click', loadCustomFilterPreset);
    $('reset-filters-btn').addEventListener('click', resetAllFilters);
    $('export-csv-btn').addEventListener('click', exportCsv);

    // Table sorting
    document.querySelectorAll('.sort-th').forEach((th) => {
      th.addEventListener('click', () => {
        const col = th.dataset.sort;
        if (state.sortCol === col) {
          state.sortDir = state.sortDir === 'desc' ? 'asc' : 'desc';
        } else {
          state.sortCol = col;
          state.sortDir = col === 'symbol' ? 'asc' : 'desc';
        }
        applyFiltersAndRender();
      });
    });

    // Delegated clicks for Screener Table, Portfolio, AI Radar, and Top Movers Chips
    $('screener-tbody').addEventListener('click', (e) => {
      const starBtn = e.target.closest('[data-star-symbol]');
      if (starBtn) {
        e.stopPropagation();
        toggleWatchlist(starBtn.dataset.starSymbol);
        return;
      }
      const row = e.target.closest('tr[data-symbol]');
      if (row) openStockDrawer(row.dataset.symbol);
    });

    const delegateOpenSymbol = (containerId) => {
      $(containerId)?.addEventListener('click', (e) => {
        const el = e.target.closest('[data-symbol], [data-open-symbol]');
        if (!el) return;
        const sym = el.dataset.symbol || el.dataset.openSymbol;
        if (sym) openStockDrawer(sym);
      });
    };

    delegateOpenSymbol('top-vol-surge-chips');
    delegateOpenSymbol('top-macd-accel-chips');
    delegateOpenSymbol('portfolio-tbody');
    delegateOpenSymbol('autobuy-tbody');
    delegateOpenSymbol('ai-history-tbody');
    delegateOpenSymbol('perf-symbol-tbody');
    delegateOpenSymbol('perf-trades-tbody');
    delegateOpenSymbol('perf-orders-tbody');

    // Performance & History controls
    $('perf-days-select')?.addEventListener('change', () => {
      syncUrl('push');
      loadPerformanceTab();
    });
    document.querySelectorAll('.perf-period-btn').forEach((btn) => {
      btn.addEventListener('click', () => {
        applyPerfModeUi(btn.dataset.perfPeriod, state.perfHistorySubtab);
        syncUrl('replace');
        renderPeriodSummary();
      });
    });

    $('perf-sym-search')?.addEventListener('input', debounce(renderSymbolPnlTable, 150));
    $('perf-sym-sort')?.addEventListener('change', renderSymbolPnlTable);

    document.querySelectorAll('.perf-subtab-btn').forEach((btn) => {
      btn.addEventListener('click', () => {
        applyPerfModeUi(state.perfPeriodMode, btn.dataset.perfSubtab);
        syncUrl('replace');
      });
    });

    $('perf-trades-symbol')?.addEventListener('input', debounce(loadPerfTrades, 200));
    $('perf-trades-result')?.addEventListener('change', loadPerfTrades);
    $('perf-trades-csv-btn')?.addEventListener('click', () => {
      exportGenericCsv(
        `closed_trades_${new Date().toISOString().slice(0, 10)}.csv`,
        state.perfTrades,
        ['closed_date', 'symbol', 'entry_date', 'hold_days', 'volume', 'entry_price', 'closed_price', 'pnl_thb', 'pnl_pct', 'result', 'exit_reason', 'broker_order_no']
      );
    });

    $('perf-orders-symbol')?.addEventListener('input', debounce(loadPerfOrders, 200));
    $('perf-orders-side')?.addEventListener('change', loadPerfOrders);
    $('perf-orders-status')?.addEventListener('change', loadPerfOrders);
    $('perf-orders-csv-btn')?.addEventListener('click', () => {
      exportGenericCsv(
        `orders_log_${new Date().toISOString().slice(0, 10)}.csv`,
        state.perfOrders,
        ['created_at', 'executed_at', 'symbol', 'side', 'order_type', 'volume', 'target_price', 'executed_price', 'status', 'broker_order_no', 'error_message']
      );
    });

    // AI Radar filters
    $('ai-days-select').addEventListener('change', loadAiRadarTab);
    $('ai-decision-select').addEventListener('change', loadAiRadarTab);

    // Drawer controls
    $('drawer-close-btn').addEventListener('click', closeStockDrawer);
    $('stock-drawer-backdrop').addEventListener('click', closeStockDrawer);
    $('drawer-star-btn').addEventListener('click', () => toggleWatchlist(state.drawerSymbol));

    document.addEventListener('keydown', (e) => {
      if (e.key === 'Escape' && state.drawerSymbol) {
        closeStockDrawer();
      }
    });

    // Chart timeframe buttons
    document.querySelectorAll('.tf-btn').forEach((btn) => {
      btn.addEventListener('click', async () => {
        const tf = Number(btn.dataset.tf);
        state.chartTimeframe = tf;
        document.querySelectorAll('.tf-btn').forEach((b) => {
          const active = Number(b.dataset.tf) === tf;
          b.className = `tf-btn px-2.5 py-1 rounded text-xs font-mono-num ${active ? 'bg-emerald-500/20 text-emerald-400 font-semibold' : 'text-slate-400 hover:text-white'}`;
        });
        if (state.drawerSymbol) {
          try {
            const chartData = await fetchJson(`/api/stocks/${encodeURIComponent(state.drawerSymbol)}/chart?days=${tf}`);
            state.chartCandles = (chartData.candles || []).slice().sort((a, b) => a.date.localeCompare(b.date));
            renderCharts();
          } catch (err) {
            console.error('Timeframe fetch error:', err);
          }
        }
      });
    });

    // Chart overlay toggles
    ['toggle-ema20', 'toggle-ema50', 'toggle-ema200', 'toggle-bb'].forEach((id) => {
      $(id).addEventListener('change', renderCharts);
    });

    // Sub-chart toggle
    document.querySelectorAll('.subchart-btn').forEach((btn) => {
      btn.addEventListener('click', () => {
        state.subChartMode = btn.dataset.sub;
        document.querySelectorAll('.subchart-btn').forEach((b) => {
          const active = b.dataset.sub === state.subChartMode;
          b.className = `subchart-btn px-2.5 py-1 rounded text-xs font-medium ${active ? 'bg-emerald-500/20 text-emerald-400' : 'text-slate-400 hover:text-white'}`;
        });
        renderCharts();
      });
    });

    // Trade Plan Calculator inputs
    ['calc-budget', 'calc-risk-pct', 'calc-atr-mult', 'calc-entry'].forEach((id) => {
      $(id).addEventListener('input', recalculateTradePlan);
    });

    // Manual Buy Order Form handlers
    $('order-price')?.addEventListener('input', () => {
      syncOrderInputTickSteps();
      validateOrderPriceTickUI();
      if (orderSlMode === 'auto') {
        applyAutoSlToOrderForm();
      } else {
        updateOrderSlHint();
      }
      updateOrderEstimatedCost();
    });
    $('btn-order-snap-down')?.addEventListener('click', () => {
      const check = checkOrderPriceTick(Number($('order-price')?.value || 0));
      if (check.down > 0) applyPriceToOrderForm(check.down);
    });
    $('btn-order-snap-up')?.addEventListener('click', () => {
      const check = checkOrderPriceTick(Number($('order-price')?.value || 0));
      if (check.up > 0) applyPriceToOrderForm(check.up);
    });
    $('order-volume')?.addEventListener('input', updateOrderEstimatedCost);
    $('order-sl')?.addEventListener('input', () => {
      syncOrderInputTickSteps();
      const raw = $('order-sl')?.value?.trim();
      setOrderSlMode(raw ? 'custom' : 'auto', false);
      updateOrderSlHint();
    });
    $('btn-order-sl-auto')?.addEventListener('click', () => {
      const nextMode = orderSlMode === 'auto' ? 'custom' : 'auto';
      setOrderSlMode(nextMode, true);
      if (nextMode === 'custom') {
        $('order-sl')?.focus();
      }
    });
    $('btn-order-vol-minus')?.addEventListener('click', () => adjustOrderVolume(-100));
    $('btn-order-vol-plus')?.addEventListener('click', () => adjustOrderVolume(100));
    $('btn-order-use-plan')?.addEventListener('click', applyTradePlanToOrderForm);
    $('btn-order-refresh-quote')?.addEventListener('click', () => {
      if (state.drawerSymbol) loadLiveQuote(state.drawerSymbol, { applyToPrice: true });
    });
    $('btn-order-quote-last')?.addEventListener('click', () => applyQuotePriceToOrder('last'));
    $('btn-order-quote-bid')?.addEventListener('click', () => applyQuotePriceToOrder('bid'));
    $('btn-order-quote-offer')?.addEventListener('click', () => applyQuotePriceToOrder('offer'));
    $('btn-order-submit')?.addEventListener('click', openOrderConfirmStep);
    $('btn-order-confirm-no')?.addEventListener('click', resetOrderConfirmStep);
    $('btn-order-confirm-yes')?.addEventListener('click', submitManualBuyOrder);
  }

  // ==================== MANUAL BUY ORDER FORM ====================
  let orderContextCache = {
    fee_buffer_pct: 0.0025,
    mode: 'DRY_RUN',
    is_dry_run: true,
    tick_size_table: [],
    risk_config: { quote_type: 'EQUITY', atr_multiplier: 2.0, min_stop_pct: 4.0, max_stop_pct: 5.5 },
  };
  let orderSlMode = 'auto'; // 'auto' | 'custom'
  let orderLiveQuoteCache = null;

  function checkOrderPriceTick(price) {
    const p = Number(price || 0);
    if (!isNum(p) || p <= 0) {
      return { valid: false, tick: 0.01, down: 0, up: 0 };
    }
    const tick = getSetTickSize(p, 1);
    const pCents = Math.round(p * 10000);
    const tCents = Math.round(tick * 10000);
    if (tCents <= 0) return { valid: true, tick: 0.01, down: p, up: p };
    const rem = pCents % tCents;
    if (rem === 0) {
      return { valid: true, tick, down: p, up: p };
    }
    const down = Math.max(tick, Math.round((pCents - rem) / 100) / 100);
    const up = Math.round((pCents - rem + tCents) / 100) / 100;
    return { valid: false, tick, down, up };
  }

  function validateOrderPriceTickUI() {
    const priceEl = $('order-price');
    const hintEl = $('order-price-tick-hint');
    const msgEl = $('order-price-tick-msg');
    const downBtn = $('btn-order-snap-down');
    const upBtn = $('btn-order-snap-up');
    const submitBtn = $('btn-order-submit');
    if (!priceEl) return { valid: true };

    const p = Number(priceEl.value || 0);
    const hasTable = Array.isArray(orderContextCache.tick_size_table) && orderContextCache.tick_size_table.length > 0;
    if (p <= 0 || !hasTable) {
      hintEl?.classList.add('hidden');
      priceEl.classList.remove('border-amber-500');
      priceEl.classList.add('border-slate-800');
      if (submitBtn) submitBtn.disabled = false;
      return { valid: p > 0 };
    }

    const res = checkOrderPriceTick(p);
    if (res.valid) {
      hintEl?.classList.add('hidden');
      priceEl.classList.remove('border-amber-500');
      priceEl.classList.add('border-slate-800');
      if (submitBtn) {
        submitBtn.disabled = false;
        submitBtn.classList.remove('opacity-50', 'cursor-not-allowed');
      }
    } else {
      if (hintEl) hintEl.classList.remove('hidden');
      if (msgEl) msgEl.textContent = `ไม่ตรง Tick ${res.tick.toFixed(2)} บ. กรุณาเลือก:`;
      if (downBtn) downBtn.textContent = `ใช้ ${res.down.toFixed(2)}`;
      if (upBtn) upBtn.textContent = `ใช้ ${res.up.toFixed(2)}`;
      priceEl.classList.remove('border-slate-800');
      priceEl.classList.add('border-amber-500');
      if (submitBtn) {
        submitBtn.disabled = true;
        submitBtn.classList.add('opacity-50', 'cursor-not-allowed');
      }
      resetOrderConfirmStep();
    }
    return res;
  }

  function applyPriceToOrderForm(rawPrice) {
    const p = Number(rawPrice || 0);
    if (!isNum(p) || p <= 0 || !$('order-price')) return;
    $('order-price').value = p.toFixed(2);
    syncOrderInputTickSteps();
    validateOrderPriceTickUI();
    if (orderSlMode === 'auto') {
      applyAutoSlToOrderForm();
    } else {
      updateOrderSlHint();
    }
    updateOrderEstimatedCost();
  }

  function applyQuotePriceToOrder(field) {
    const val = Number(orderLiveQuoteCache?.[field] || 0);
    if (val > 0) {
      applyPriceToOrderForm(val);
    }
  }

  async function loadLiveQuote(symbol, { applyToPrice = true } = {}) {
    if (!symbol) return;
    const badge = $('order-quote-source-badge');
    const refreshBtn = $('btn-order-refresh-quote');
    const timeEl = $('order-quote-time');
    if (badge) {
      badge.textContent = 'กำลังดึงราคาสด...';
      badge.className = 'px-1.5 py-0.5 rounded text-[10px] font-semibold bg-slate-800 text-slate-300 border border-slate-700';
    }
    if (refreshBtn) {
      refreshBtn.disabled = true;
      refreshBtn.textContent = 'กำลังโหลด...';
    }

    try {
      const q = await fetchJson(`/api/orders/quote?symbol=${encodeURIComponent(symbol)}`);
      if (state.drawerSymbol !== symbol) return;
      orderLiveQuoteCache = q;

      if ($('order-quote-last')) $('order-quote-last').textContent = q.last > 0 ? `฿${fmtNum(q.last, 2)}` : '—';
      if ($('order-quote-bid')) $('order-quote-bid').textContent = q.bid > 0 ? `฿${fmtNum(q.bid, 2)}` : '—';
      if ($('order-quote-offer')) $('order-quote-offer').textContent = q.offer > 0 ? `฿${fmtNum(q.offer, 2)}` : '—';
      if (timeEl) timeEl.textContent = q.fetched_at ? `อัปเดต ${q.fetched_at}` : '';

      if (q.is_live) {
        if (badge) {
          badge.textContent = 'REALTIME (Settrade)';
          badge.className = 'px-1.5 py-0.5 rounded text-[10px] font-semibold bg-emerald-500/15 text-emerald-300 border border-emerald-500/40';
        }
        if (applyToPrice && q.suggested_buy_price > 0) {
          applyPriceToOrderForm(q.suggested_buy_price);
        }
      } else {
        if (badge) {
          badge.textContent = 'DB Close (ไม่พบราคาสด)';
          badge.className = 'px-1.5 py-0.5 rounded text-[10px] font-semibold bg-amber-500/15 text-amber-300 border border-amber-500/40';
        }
      }
    } catch (err) {
      if (state.drawerSymbol !== symbol) return;
      console.error('Live quote fetch error:', err);
      if (badge) {
        badge.textContent = 'DB Close (ดึงสดไม่สำเร็จ)';
        badge.className = 'px-1.5 py-0.5 rounded text-[10px] font-semibold bg-rose-500/15 text-rose-300 border border-rose-500/40';
      }
    } finally {
      if (refreshBtn) {
        refreshBtn.disabled = false;
        refreshBtn.textContent = '↻ รีเฟรชราคาสด';
      }
    }
  }

  function getSetTickSize(price, direction = 1) {
    const checkP = direction > 0 ? price : Math.round((price - 0.0001) * 10000) / 10000;
    const table = Array.isArray(orderContextCache.tick_size_table) ? orderContextCache.tick_size_table : [];
    for (const row of table) {
      if (row.max_price === null || row.max_price === undefined || checkP < Number(row.max_price)) {
        return Number(row.tick);
      }
    }
    return 0.01;
  }

  function syncOrderInputTickSteps() {
    const priceEl = $('order-price');
    if (priceEl) {
      const p = Number(priceEl.value || 0);
      priceEl.step = (p > 0 ? getSetTickSize(p, 1) : 0.01).toFixed(2);
    }
    const slEl = $('order-sl');
    if (slEl) {
      const sl = Number(slEl.value || 0);
      slEl.step = (sl > 0 ? getSetTickSize(sl, 1) : 0.01).toFixed(2);
    }
  }

  function roundDownToTick(price) {
    if (!isNum(price) || price <= 0) return 0;
    const tick = getSetTickSize(price, 1);
    const rounded = Math.floor((price + 1e-9) / tick) * tick;
    return Math.max(0.01, Math.round(rounded * 100) / 100);
  }

  function computeAutoStopLoss(buyPrice, atr14) {
    if (!isNum(buyPrice) || buyPrice <= 0) return null;
    const rc = orderContextCache.risk_config || {};
    const mult = Number(rc.atr_multiplier ?? 2.0);
    const minPct = Number(rc.min_stop_pct ?? 4.0);
    const maxPct = Number(rc.max_stop_pct ?? 5.5);

    let finalSl;
    if (isNum(atr14) && atr14 > 0) {
      const calcSl = buyPrice - atr14 * mult;
      const lossPct = ((buyPrice - calcSl) / buyPrice) * 100.0;
      if (lossPct < minPct) {
        finalSl = buyPrice * (1.0 - minPct / 100.0);
      } else if (lossPct > maxPct) {
        finalSl = buyPrice * (1.0 - maxPct / 100.0);
      } else {
        finalSl = calcSl;
      }
    } else {
      finalSl = buyPrice * 0.95;
    }
    return roundDownToTick(finalSl);
  }

  function setOrderSlMode(mode, recalc = false) {
    orderSlMode = mode === 'custom' ? 'custom' : 'auto';
    const btn = $('btn-order-sl-auto');
    if (btn) {
      if (orderSlMode === 'auto') {
        btn.textContent = 'Auto';
        btn.className = 'px-1.5 py-0.5 rounded text-[10px] font-semibold bg-emerald-500/20 text-emerald-300 border border-emerald-500/40 transition';
      } else {
        btn.textContent = 'Custom';
        btn.className = 'px-1.5 py-0.5 rounded text-[10px] font-semibold bg-amber-500/20 text-amber-300 border border-amber-500/40 transition';
      }
    }
    if (recalc && orderSlMode === 'auto') {
      applyAutoSlToOrderForm();
    } else {
      updateOrderSlHint();
    }
  }

  function applyAutoSlToOrderForm() {
    const price = Number($('order-price')?.value || 0);
    const atr14 = isNum(state.drawerDetail?.snapshot?.atr14) ? Number(state.drawerDetail.snapshot.atr14) : null;
    const autoSl = computeAutoStopLoss(price, atr14);
    if ($('order-sl')) {
      $('order-sl').value = autoSl && autoSl > 0 ? autoSl.toFixed(2) : '';
    }
    syncOrderInputTickSteps();
    updateOrderSlHint();
  }

  function updateOrderSlHint() {
    const el = $('order-sl-hint');
    if (!el) return;
    const price = Number($('order-price')?.value || 0);
    const sl = Number($('order-sl')?.value || 0);
    const rc = orderContextCache.risk_config || {};
    const minPct = Number(rc.min_stop_pct ?? 4.0);
    const maxPct = Number(rc.max_stop_pct ?? 5.5);
    if (price > 0 && sl > 0 && sl < price) {
      const pct = ((sl - price) / price) * 100.0;
      const suffix = orderSlMode === 'auto'
        ? `Auto (${minPct.toFixed(1)}–${maxPct.toFixed(1)}%)`
        : 'Custom';
      el.textContent = `${pct.toFixed(2)}% • ${suffix}`;
      el.className = orderSlMode === 'auto'
        ? 'block text-[10px] text-emerald-400/80 mt-0.5 truncate'
        : 'block text-[10px] text-amber-400/80 mt-0.5 truncate';
    } else {
      el.textContent = orderSlMode === 'auto'
        ? `Auto (${minPct.toFixed(1)}–${maxPct.toFixed(1)}%)`
        : 'กรอกราคา SL < ราคาซื้อ';
      el.className = 'block text-[10px] text-slate-500 mt-0.5 truncate';
    }
  }

  function updateOrderEstimatedCost() {
    const price = Number($('order-price')?.value || 0);
    const vol = Number($('order-volume')?.value || 0);
    const fee = Number(orderContextCache.fee_buffer_pct ?? 0.0025);
    const el = $('order-est-cost');
    if (!el) return;
    if (price > 0 && vol > 0) {
      const est = price * vol * (1 + fee);
      el.textContent = `฿${fmtNum(est, 2)}`;
    } else {
      el.textContent = '—';
    }
  }

  function adjustOrderVolume(delta) {
    const el = $('order-volume');
    if (!el) return;
    const cur = Number(el.value || 100);
    const next = Math.max(100, Math.round((cur + delta) / 100) * 100);
    el.value = next;
    updateOrderEstimatedCost();
  }

  function applyTradePlanToOrderForm() {
    const entry = Number($('calc-entry')?.value || 0);
    if (entry > 0 && $('order-price')) {
      $('order-price').value = entry.toFixed(2);
    }
    const sharesText = ($('calc-out-shares')?.textContent || '').replace(/[^\d]/g, '');
    const shares = parseInt(sharesText, 10);
    if (shares >= 100 && $('order-volume')) {
      $('order-volume').value = Math.floor(shares / 100) * 100;
    }
    const slText = ($('calc-out-sl')?.textContent || '').replace(/[^\d.]/g, '');
    const sl = parseFloat(slText);
    if (sl > 0 && $('order-sl')) {
      $('order-sl').value = sl.toFixed(2);
      setOrderSlMode('custom', false);
    }
    syncOrderInputTickSteps();
    resetOrderConfirmStep();
    updateOrderEstimatedCost();
  }

  function resetOrderConfirmStep() {
    $('order-action-default')?.classList.remove('hidden');
    $('order-action-confirm')?.classList.add('hidden');
  }

  function openOrderConfirmStep() {
    const sym = state.drawerSymbol;
    const price = Number($('order-price')?.value || 0);
    const vol = parseInt($('order-volume')?.value || '0', 10);
    const resEl = $('order-result-banner');
    if (!sym || price <= 0 || vol < 100 || vol % 100 !== 0) {
      if (resEl) {
        resEl.className = 'rounded-lg border border-rose-500/40 bg-rose-500/10 px-3 py-2 text-xs text-rose-200';
        resEl.textContent = 'กรุณากรอกราคาและจำนวนหุ้นให้ถูกต้อง (จำนวนต้องเป็นทวีคูณของ 100)';
      }
      return;
    }
    const tickRes = checkOrderPriceTick(price);
    if (Array.isArray(orderContextCache.tick_size_table) && orderContextCache.tick_size_table.length > 0 && !tickRes.valid) {
      if (resEl) {
        resEl.className = 'rounded-lg border border-amber-500/40 bg-amber-500/10 px-3 py-2 text-xs text-amber-200';
        resEl.textContent = `ราคา ${price.toFixed(2)} บาท ไม่ตรง Tick Size (${tickRes.tick.toFixed(2)} บาท) กรุณาเลือก ${tickRes.down.toFixed(2)} หรือ ${tickRes.up.toFixed(2)} บาท`;
      }
      validateOrderPriceTickUI();
      return;
    }
    if (resEl) resEl.className = 'hidden';
    const modeLabel = orderContextCache.mode || 'DRY_RUN';
    const labelEl = $('order-confirm-label');
    if (labelEl) {
      labelEl.textContent = `ยืนยันซื้อ [${modeLabel}] ${sym} ${fmtInt(vol)} หุ้น @ ฿${price.toFixed(2)}?`;
    }
    $('order-action-default')?.classList.add('hidden');
    $('order-action-confirm')?.classList.remove('hidden');
  }

  async function loadOrderContext(symbol) {
    if (!symbol) return;
    try {
      const ctx = await fetchJson(`/api/orders/context?symbol=${encodeURIComponent(symbol)}`);
      if (state.drawerSymbol !== symbol) return;
      orderContextCache = ctx;

      const modeBadge = $('order-mode-badge');
      if (modeBadge) {
        if (ctx.is_dry_run) {
          modeBadge.textContent = 'DRY_RUN';
          modeBadge.className = 'px-2 py-0.5 rounded-full text-[10px] font-semibold bg-amber-500/15 text-amber-300 border border-amber-500/40';
        } else {
          modeBadge.textContent = 'LIVE (เงินจริง)';
          modeBadge.className = 'px-2 py-0.5 rounded-full text-[10px] font-semibold bg-rose-500/15 text-rose-300 border border-rose-500/40';
        }
      }

      const mktBadge = $('order-market-badge');
      if (mktBadge) {
        mktBadge.textContent = ctx.is_market_open ? 'ตลาดเปิด' : (ctx.market_reason || 'ตลาดปิด');
        mktBadge.className = ctx.is_market_open
          ? 'px-2 py-0.5 rounded bg-emerald-500/10 border border-emerald-500/30 text-emerald-300'
          : 'px-2 py-0.5 rounded bg-slate-950 border border-slate-700 text-slate-400';
      }

      if ($('order-line-avail')) $('order-line-avail').textContent = `฿${fmtNum(ctx.line_available, 2)}`;
      if ($('order-quota-trades')) $('order-quota-trades').textContent = `${fmtInt(ctx.trade_count_today)} / ${fmtInt(ctx.max_trades_per_day)} ไม้`;
      if ($('order-quota-budget')) $('order-quota-budget').textContent = `฿${fmtNum(ctx.spent_today, 0)} / ฿${fmtNum(ctx.max_amount_per_day_thb, 0)}`;

      const warnEl = $('order-pending-warning');
      if (warnEl) {
        if (ctx.pending_orders && ctx.pending_orders.length > 0) {
          const lines = ctx.pending_orders.map((o) =>
            `#${escapeHtml(o.broker_order_no || o.order_id)} (${fmtInt(o.volume)} หุ้น @ ฿${fmtNum(o.target_price, 2)} [${escapeHtml(o.status)}])`
          ).join(' • ');
          warnEl.textContent = `⚠️ มีคำสั่งซื้อ ${symbol} ค้างรออยู่แล้ว: ${lines}`;
          warnEl.classList.remove('hidden');
        } else {
          warnEl.classList.add('hidden');
        }
      }
      if (orderSlMode === 'auto') {
        applyAutoSlToOrderForm();
      } else {
        syncOrderInputTickSteps();
        updateOrderSlHint();
      }
      validateOrderPriceTickUI();
      updateOrderEstimatedCost();
    } catch (err) {
      console.error('Order context fetch error:', err);
    }
  }

  function initManualOrderForm(snap) {
    resetOrderConfirmStep();
    orderLiveQuoteCache = null;
    const resEl = $('order-result-banner');
    if (resEl) resEl.className = 'hidden';

    if ($('order-quote-last')) $('order-quote-last').textContent = '—';
    if ($('order-quote-bid')) $('order-quote-bid').textContent = '—';
    if ($('order-quote-offer')) $('order-quote-offer').textContent = '—';
    if ($('order-quote-time')) $('order-quote-time').textContent = '';

    if ($('order-price') && isNum(snap.close)) {
      $('order-price').value = Number(snap.close).toFixed(2);
    }
    if ($('order-volume')) {
      $('order-volume').value = 100;
    }
    setOrderSlMode('auto', true);
    syncOrderInputTickSteps();
    updateOrderEstimatedCost();
    if (snap.symbol) {
      loadOrderContext(snap.symbol);
      loadLiveQuote(snap.symbol, { applyToPrice: true });
    }
  }

  async function submitManualBuyOrder() {
    const sym = state.drawerSymbol;
    const price = Number($('order-price')?.value || 0);
    const volume = parseInt($('order-volume')?.value || '0', 10);
    const slRaw = $('order-sl')?.value?.trim();
    const stop_loss = (orderSlMode === 'custom' && slRaw) ? Number(slRaw) : null;
    const atr14 = isNum(state.drawerDetail?.snapshot?.atr14) ? Number(state.drawerDetail.snapshot.atr14) : null;

    const yesBtn = $('btn-order-confirm-yes');
    const resEl = $('order-result-banner');
    if (yesBtn) {
      yesBtn.disabled = true;
      yesBtn.textContent = 'กำลังส่ง...';
    }

    try {
      const resp = await fetch('/api/orders/buy', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ symbol: sym, volume, price, stop_loss, atr14 }),
      });
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(data.detail || `HTTP ${resp.status}`);
      }

      if (data.success) {
        const tgNote = data.telegram_sent ? ' • แจ้งรายงานเข้า Telegram แล้ว ✓' : ' • (แจ้ง Telegram ไม่สำเร็จ)';
        if (resEl) {
          resEl.className = 'rounded-lg border border-emerald-500/40 bg-emerald-500/10 px-3 py-2 text-xs text-emerald-200';
          resEl.textContent = `✅ ส่งคำสั่งซื้อสำเร็จ [${data.mode}] ${data.symbol} ${fmtInt(data.volume)} หุ้น @ ฿${fmtNum(data.buy_price, 2)} | SL: ฿${fmtNum(data.stop_loss, 2)} | Order #${data.broker_order_no}${tgNote}`;
        }
      } else {
        const tgNote = data.telegram_sent ? ' • แจ้งเข้า Telegram แล้ว' : '';
        if (resEl) {
          resEl.className = 'rounded-lg border border-rose-500/40 bg-rose-500/10 px-3 py-2 text-xs text-rose-200';
          resEl.textContent = `❌ ส่งคำสั่งซื้อไม่สำเร็จ: ${data.error}${tgNote}`;
        }
      }
      resetOrderConfirmStep();
      loadOrderContext(sym);
    } catch (err) {
      if (resEl) {
        resEl.className = 'rounded-lg border border-rose-500/40 bg-rose-500/10 px-3 py-2 text-xs text-rose-200';
        resEl.textContent = `❌ เกิดข้อผิดพลาด: ${err.message}`;
      }
      resetOrderConfirmStep();
    } finally {
      if (yesBtn) {
        yesBtn.disabled = false;
        yesBtn.textContent = 'ยืนยันซื้อ';
      }
    }
  }

  // ==================== BOOT ====================
  document.addEventListener('DOMContentLoaded', init);
})();

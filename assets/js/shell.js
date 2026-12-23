/* MCX Revenue Monitor: page routes and the app shell (rail, top bar, section chips,
   "Go deeper" cards, phone bottom bar). Loaded after the page scripts, whose loaders the routes call. */
(function () {
  'use strict';

  // Six pages, one per section. Everything else is a "Go deeper" section: a route with a parent,
  // opened below that page. Its address is the one it had as a page of its own, so old links work.
  const SECTIONS = { today: 'Today', revenue: 'Revenue', commodities: 'Commodities', quarter: 'Quarter', value: 'Valuation', signals: 'Signals' };

  // pages: the .page elements shown for the route (with its parent's). legacy: the old tab id that links here.
  // tab: the page's own chip beside its sections. blurb: the section's line on its "Go deeper" card.
  const ROUTES = [
    { id: 'today', path: '/today', section: 'today', title: 'Today', pages: ['tabPredictor'], legacy: 'tabPredictor',
      mount: () => MCX.today.mount(), onRefresh: info => MCX.today.refresh(info) },     // the live snapshot arrives by the 'refresh' store

    { id: 'rev-trends', path: '/revenue/trends', section: 'revenue', title: 'Revenue', tab: 'Trends', pages: ['tabExchange'], legacy: 'tabExchange',
      mount: () => MCX.revenue.trends.mount() },
    { id: 'rev-drv', parent: 'rev-trends', path: '/revenue/drivers', section: 'revenue', title: 'Drivers', pages: ['pageRevDrivers'],
      blurb: 'Why revenue moved from one period to the next: volume, the price of options, futures',
      mount: () => MCX.revenue.drivers.mount() },
    { id: 'rev-season', parent: 'rev-trends', path: '/revenue/seasonality', section: 'revenue', title: 'Seasonality', pages: ['pageRevSeason'],
      blurb: 'Weekdays, the last 20 sessions and the pattern within the month',
      mount: () => MCX.revenue.season.mount() },

    { id: 'rev-cmd', path: '/revenue/commodities', section: 'commodities', title: 'Commodities', tab: 'By commodity', pages: ['tabCommodity'], legacy: 'tabCommodity',
      mount: () => MCX.revenue.cmd.mount() },
    { id: 'cmd-per', parent: 'rev-cmd', path: '/revenue/by-period', section: 'commodities', title: 'By quarter and month', pages: ['pageCmdPeriods'],
      blurb: 'Revenue and share by commodity, up to 8 quarters or 24 months',
      mount: () => MCX.revenue.periods.mount() },
    { id: 'cmd-bul', parent: 'rev-cmd', path: '/revenue/bullion', section: 'commodities', title: 'Gold and silver options', pages: ['pageCmdBullion'],
      blurb: 'Fees split into more metal traded and a higher premium per kilogram',
      mount: () => MCX.revenue.bullion.mount() },
    { id: 'cmd-act', parent: 'rev-cmd', path: '/revenue/activity', section: 'commodities', title: 'Activity', pages: ['pageCmdActivity'],
      blurb: 'How busy each commodity is against its own history, and the biggest changes',
      mount: () => MCX.revenue.activity.mount() },
    { id: 'cmd-sec', parent: 'rev-cmd', path: '/revenue/sectors', section: 'commodities', title: 'Sectors and iCOMDEX', pages: ['pageCmdSectors'],
      blurb: 'Bullion, energy and base metals’ share of turnover, and MCX’s index levels',
      mount: () => MCX.revenue.sectors.mount() },
    { id: 'rev-comp', parent: 'rev-cmd', path: '/revenue/competition', section: 'commodities', title: 'NSE competition', pages: ['pageRevCompetition'],
      blurb: 'NSE’s share by underlying and the MCX revenue at risk',
      mount: () => MCX.revenue.competition.mount() },
    { id: 'lab-pos', parent: 'rev-cmd', path: '/lab/positioning', section: 'commodities', title: 'Positioning', pages: ['tabOIP'], legacy: 'tabOIP',
      blurb: 'Participants in each contract and who holds the open interest',
      mount: () => MCX.lab.positioning.mount() },
    { id: 'lab-mar', parent: 'rev-cmd', path: '/lab/margins', section: 'commodities', title: 'Margins', pages: ['tabMargins'], legacy: 'tabMargins',
      blurb: 'Clearing margins by contract and every change to them',
      mount: () => MCX.lab.margins.mount() },

    { id: 'val-q', path: '/value/quarter', section: 'quarter', title: 'Quarter', pages: ['tabQuarterly'], legacy: 'tabQuarterly',
      mount: () => MCX.value.quarter.mount(), onRefresh: info => MCX.value.quarter.refresh(info) },

    { id: 'val-fv', path: '/value/fair-value', section: 'value', title: 'Valuation', tab: 'Price board', pages: ['tabValuation'], legacy: 'tabValuation',
      mount: () => MCX.value.fairValue.mount() },
    // Drawn by the page's own mount, which every visit runs first
    { id: 'val-house', parent: 'val-fv', path: '/value/house-model', section: 'value', title: 'House model', pages: ['pageValHouse'],
      blurb: 'The Tusk sheet line by line, with its inputs, and what moves the number',
      mount: () => {} },
    { id: 'val-dd', parent: 'val-fv', path: '/value/data-driven', section: 'value', title: 'Data-driven', pages: ['pageValData'],
      blurb: 'The stock’s own P/E history on run-rate earnings, and the price against that band',
      mount: () => {} },
    { id: 'val-tusk', parent: 'val-fv', path: '/value/tusk-model', section: 'value', title: 'Tusk model', pages: ['pageValTusk'],
      blurb: 'ExchangesDash’s blend of regression, ratio and ADR model, with its inputs',
      mount: () => {} },
    { id: 'val-scen', parent: 'val-fv', path: '/value/scenarios', section: 'value', title: 'Scenarios', pages: ['tabForecast'], legacy: 'tabForecast',
      blurb: 'Set revenue per day, margin and P/E, and see the price and earnings they support',
      mount: () => MCX.value.scenarios.mount(), onRefresh: info => MCX.value.scenarios.refresh(info) },
    { id: 'val-reg', parent: 'val-fv', path: '/value/regression', section: 'value', title: 'Regression', pages: ['pageValReg'],
      blurb: 'The share price against 45-day revenue: a cross-check',
      mount: () => {} },
    { id: 'val-brk', parent: 'val-fv', path: '/value/brokers', section: 'value', title: 'Brokers', pages: ['pageValBrokers'],
      blurb: 'Every broker target, its date and method: a cross-check',
      mount: () => {} },

    { id: 'sig', path: '/signals/overview', section: 'signals', title: 'Signals', tab: 'Overview', pages: ['pageSignals'],
      mount: () => MCX.signals.view.mount() },
    { id: 'sig-opt', parent: 'sig', path: '/signals/options', section: 'signals', title: 'Options book', pages: ['pageSigOptions'],
      blurb: 'The paper-trading book: trades, open positions and its record',
      mount: () => MCX.signals.options.mount() },
    { id: 'sig-bands', parent: 'sig', path: '/signals/bands', section: 'signals', title: 'ADR bands', pages: ['pageSigBands'],
      blurb: 'MCX, BSE, Angel One and Motilal Oswal against their revenue lines',
      mount: () => MCX.signals.bands.mount() },
    { id: 'sig-mom', parent: 'sig', path: '/signals/momentum', section: 'signals', title: '10-day momentum', pages: ['tabMomentum'], legacy: 'tabMomentum',
      blurb: 'Revenue’s 10-day average against its 45-day, day by day, with the share price',
      mount: () => MCX.signals.momentum.mount() },
    { id: 'sig-ens', parent: 'sig', path: '/signals/ensemble', section: 'signals', title: 'Activity score', pages: ['pageSigEnsemble'],
      blurb: 'Exchange activity and the price gap to fair value, blended into one score',
      mount: () => MCX.signals.ensemble.mount() },
    { id: 'lab-diag', parent: 'sig', path: '/lab/diagnostics', section: 'signals', title: 'Do the signals work?', pages: ['tabAnalytics'], legacy: 'tabAnalytics',
      blurb: 'The old Buy and Sell rules and their record, and how far to trust the live projection',
      mount: () => Promise.all([MCX.signals.records.mount(), MCX.lab.diagnostics.mount()]) },
  ];
  const LEGACY = {};
  ROUTES.forEach(r => { MCX.router.register(r); if (r.legacy) LEGACY[r.legacy] = r.path; });

  // Old inline handlers and bookmarks call switchTab('tabX')
  window.switchTab = tabId => MCX.router.go(LEGACY[tabId] || '/today');

  const $ = id => document.getElementById(id);
  const lastInSection = {};
  const MORE = ['commodities', 'quarter'];      // on phones these two are in the More sheet

  // ── Navigation state ─────────────────────────────────────────────────────
  MCX.router.onChange(r => {
    lastInSection[r.section] = r.path;
    $('presentBtn').hidden = r.id !== 'today';
    // "as of HH:MM IST" is the live snapshot's time: Today's. Other pages say "data to <date>" in their kicker.
    $('refreshMeta').hidden = r.id !== 'today';
    // The rail and the More sheet list the six pages: the page itself, or the one an open section belongs to
    document.querySelectorAll('.rail-link[data-section], .sheet-row[data-section]').forEach(a => {
      if (a.dataset.section === r.section) a.setAttribute('aria-current', r.parent ? 'true' : 'page'); else a.removeAttribute('aria-current');
    });
    // Bottom bar: the section's button is current, and returns to the page last seen there
    document.querySelectorAll('.bb-link[data-section]').forEach(a => {
      const on = a.dataset.section === r.section || (a.dataset.section === 'more' && MORE.includes(r.section));
      a.classList.toggle('is-active', on);
      if (a.tagName === 'A') {
        if (on) a.setAttribute('aria-current', 'page'); else a.removeAttribute('aria-current');
        if (lastInSection[a.dataset.section]) a.setAttribute('href', '#' + lastInSection[a.dataset.section]);
      }
    });
    // Breadcrumb and title
    const crumbs = $('crumbs');
    crumbs.textContent = '';
    if (r.parent) {
      const up = document.createElement('a');
      up.className = 'crumb-section'; up.href = '#' + MCX.router.get(r.parent).path; up.textContent = SECTIONS[r.section];
      crumbs.append(up, span('crumb-sep', '/', true));
    }
    const page = span('crumb-page', r.title);
    page.setAttribute('aria-current', 'page');
    crumbs.append(page);
    document.title = r.title + ' · MCX Revenue Monitor';
    // The page and its sections, as chips under the top bar and as cards at the page's end
    const home = r.parent ? MCX.router.get(r.parent) : r, sections = MCX.router.children(home.id);
    const sub = $('subnav');
    sub.textContent = '';
    if (sections.length) [home, ...sections].forEach(x => sub.appendChild(link(x, r, 'chip', x.tab || x.title)));
    sub.setAttribute('aria-label', SECTIONS[r.section] + ' sections');
    const cur = sub.querySelector('[aria-current]');
    if (cur) sub.scrollLeft = cur.offsetLeft - 16;      // not scrollIntoView: that would move the page too
    placeDeeper(home, sections, r);
  });

  function link(x, r, cls, text) {
    const a = document.createElement('a');
    a.className = cls;
    a.href = '#' + x.path;
    a.textContent = text;
    if (x.id === r.id) a.setAttribute('aria-current', 'page');
    return a;
  }

  // "Go deeper": the cards sit after the page, and the open section after the cards
  function placeDeeper(home, sections, r) {
    const box = $('deeper'), cards = $('dpCards'), close = $('dpClose');
    box.hidden = !sections.length;
    if (!sections.length) return;
    cards.textContent = '';
    sections.forEach(x => {
      const a = link(x, r, 'dp-card', '');
      a.append(span('dp-name', x.title), span('dp-blurb', x.blurb));
      cards.appendChild(a);
    });
    close.hidden = !r.parent;
    if (r.parent) { close.href = '#' + home.path; close.textContent = 'Close ' + r.title; }
    const last = $(home.pages[home.pages.length - 1]);
    if (last.nextElementSibling !== box) last.after(box);
    if (r.parent && box.nextElementSibling !== $(r.pages[0])) box.after($(r.pages[0]));
  }

  function span(cls, text, hidden) {
    const s = document.createElement('span');
    s.className = cls;
    s.textContent = text;
    if (hidden) s.setAttribute('aria-hidden', 'true');
    return s;
  }

  // ── Session status: header chip (set by the Today page) and the value beside Today ──
  MCX.store.on('session', v => {
    const pill = $('livePill');
    pill.textContent = v.label;
    pill.dataset.state = v.state === 'live' ? 'live' : 'final';
    if (v.state === 'pre') $('railLive').textContent = '';
  });
  MCX.store.on('liveRevenue', v => {
    const rail = $('railLive');
    rail.dataset.state = v.live ? 'live' : 'final';
    rail.textContent = '₹' + MCX.fmt.num(v.value, 2) + ' Cr' + (v.live ? ' proj.' : '');
    rail.title = (v.live ? 'Projected revenue for today: ₹' : 'Final revenue for today: ₹') + MCX.fmt.num(v.value, 2) + ' Cr';
  });

  // ── Theme button (rail foot and More sheet) ───────────────
  const THEME_NAMES = { light: 'Light', dark: 'Dark', system: 'System' };
  function syncThemeButtons() {
    const mode = MCX.theme.mode(), next = MCX.theme.next();
    document.querySelectorAll('[data-action="theme"]').forEach(b => {
      b.setAttribute('aria-label', `Theme: ${THEME_NAMES[mode]}. Switch to ${THEME_NAMES[next].toLowerCase()}`);
      b.title = `Theme: ${THEME_NAMES[mode]} (click for ${THEME_NAMES[next].toLowerCase()})`;
      const lbl = b.querySelector('small');
      if (lbl) lbl.textContent = THEME_NAMES[mode];
    });
  }
  document.addEventListener('click', e => {
    const b = e.target.closest && e.target.closest('[data-action]');
    if (!b) return;
    if (b.dataset.action === 'theme') { MCX.theme.cycle(); syncThemeButtons(); }
    if (b.dataset.action === 'more') openSheet();
  });
  MCX.theme.onChange(() => MCX.router.retheme());
  syncThemeButtons();

  // ── More sheet ───────────────────────────────────────────────────────────
  const sheet = $('moreSheet'), moreBtn = $('moreBtn');
  function openSheet() {
    if (!sheet.showModal) return;
    sheet.showModal();
    moreBtn.setAttribute('aria-expanded', 'true');
  }
  function closeSheet() {
    if (sheet.open) sheet.close();
    moreBtn.setAttribute('aria-expanded', 'false');
  }
  sheet.addEventListener('close', () => moreBtn.setAttribute('aria-expanded', 'false'));   // Esc
  sheet.addEventListener('click', e => {
    if (e.target === sheet || (e.target.closest && e.target.closest('a'))) closeSheet();   // backdrop, or a page link
  });

  // ── Live snapshot: the refresh button, a refresh every 2 minutes in trading hours, the header time ──
  const AUTO_REFRESH_MS = 2 * 60 * 1000;
  let refreshing = false, refreshPoll = null;
  function showSnapshotTime(d) {
    const meta = $('refreshMeta'), t = MCX.parseTs(d.timestamp);   // ISO from GET /api/refresh
    if (!t) { meta.textContent = '—'; return; }
    const tz = { timeZone: 'Asia/Kolkata' };
    const hhmm = t.toLocaleTimeString('en-GB', { ...tz, hour: '2-digit', minute: '2-digit' });
    const day = t.toLocaleDateString('en-GB', { ...tz, day: '2-digit', month: 'short' });
    const today = new Date().toLocaleDateString('en-GB', { ...tz, day: '2-digit', month: 'short' });
    meta.textContent = 'as of ' + hhmm + ' IST' + (day === today ? '' : ' · ' + day);
    meta.title = 'Data as of the last snapshot: ' + t.toLocaleString('en-GB', tz);
  }
  async function refresh(manual) {
    if (refreshing) return;
    refreshing = true;
    if (refreshPoll) refreshPoll.last = Date.now();   // a manual refresh resets the 2-minute clock
    const btn = $('refreshBtn');
    btn.classList.add('loading'); btn.disabled = true; btn.setAttribute('aria-busy', 'true');
    try {
      // The relay pushes a snapshot every 15 minutes; a manual refresh re-reads it.
      // (The old POST path asked Vercel to fetch MCX itself, which Akamai blocks.)
      const data = await MCX.getJSON('/api/refresh');
      if (data && data.mcx_holidays) MCX.fresh.setHolidays(data.mcx_holidays);
      MCX.store.set('refresh', data);
      let dropped = null;
      if (data.success) {
        dropped = clearRangedCache(manual ? undefined : { liveOnly: true });   // the button refetches everything
        MCX.store.set('liveRevenue', { value: data.proj_rev_cr, live: !data.session_closed });
        showSnapshotTime(data);
        if (manual) MCX.ui.toast('Data refreshed');
      } else if (manual) {
        // No snapshot today (weekend, holiday, before the open): the daily figures can still have
        // moved (the 07:00 check), so drop them all and read the open page's again.
        dropped = clearRangedCache();
        if (/^No (data|live snapshot) for today/.test(data.error || '')) MCX.ui.toast(MCX.market.noLiveText() + ' Daily figures reloaded.');
        else { console.warn('Refresh:', data.error); MCX.ui.toast('Refresh failed. ' + MCX.ui.plain(data.error), 'error'); }
      }
      // Redraw the page on screen from what the refresh dropped (the others re-read when shown)
      if (dropped) MCX.router.refreshed({ manual: !!manual, dropped });
    } catch (e) {
      console.warn('Refresh:', e);
      MCX.store.set('refresh', { success: false, error: e && e.message ? e.message : 'Network error' });
      if (manual) MCX.ui.toast('Refresh failed. ' + MCX.ui.plain(e), 'error');
    } finally {
      refreshing = false;
      btn.classList.remove('loading'); btn.disabled = false; btn.removeAttribute('aria-busy');
    }
  }
  $('refreshBtn').addEventListener('click', () => refresh(true));
  MCX.refresh = refresh;
  // Armed at load, whatever the first refresh does: it used to start only after a
  // successful refresh inside trading hours, so a tab opened before 08:55 IST or
  // after one failed fetch never auto-refreshed again that day.
  refreshPoll = MCX.poll.every('refresh', () => refresh(false), AUTO_REFRESH_MS,
    () => MCX.market.livePoll() && !document.hidden);

  // ── Share price: on Valuation and its sections, when one opens and then
  // every minute in NSE hours. Other pages never read it, so it no longer loads with every page.
  const pricePage = () => MCX.router.showing('val-fv');
  let priceAt = 0, pricePoll = null;
  function fetchPrice() {
    priceAt = Date.now();
    if (pricePoll) pricePoll.last = priceAt;      // the pages' mount() kick then skips: one request, not two
    return MCX.getJSON('/api/mcxprice')
      .then(d => { if (!d || d.error) throw new Error((d && d.error) || 'No price'); MCX.store.set('price', d); })
      .catch(e => { console.warn('Share price:', e.message); });
  }
  pricePoll = MCX.poll.every('cmp', fetchPrice, 60 * 1000, () => MCX.market.nseOpen() && !document.hidden && pricePage());
  MCX.router.onChange(() => { if (pricePage() && Date.now() - priceAt > 60 * 1000) fetchPrice(); });

  // ── Methodology drawer: opened from any [data-method] button, or ?m=<topic> in the URL ──
  const md = $('methodDrawer');
  let mdReturn = null;
  function openMethod(topic) {
    const sec = $('md-' + topic) || $('md-data');
    document.querySelectorAll('.md-topic').forEach(x => { x.hidden = x !== sec; });
    document.querySelectorAll('#mdNav [data-topic]').forEach(b => { if (b.dataset.topic === sec.id.slice(3)) b.setAttribute('aria-current', 'true'); else b.removeAttribute('aria-current'); });
    if (!md.open) { mdReturn = document.activeElement; closeSheet(); if (md.showModal) md.showModal(); else md.setAttribute('open', ''); }
    md.querySelector('.drawer-body').scrollTop = 0;
    const h = sec.querySelector('h3'); h.tabIndex = -1; h.focus();
  }
  document.addEventListener('click', e => {
    const b = e.target.closest && e.target.closest('[data-method]');
    if (b) { e.preventDefault(); openMethod(b.dataset.method); }
  });
  $('mdNav').addEventListener('click', e => { const b = e.target.closest('[data-topic]'); if (b) openMethod(b.dataset.topic); });
  $('mdClose').addEventListener('click', () => md.close());
  md.addEventListener('click', e => { if (e.target === md) md.close(); });        // the backdrop
  md.addEventListener('close', () => { if (mdReturn && mdReturn.focus) mdReturn.focus(); mdReturn = null; });
  MCX.method = { open: openMethod };
  const mParam = new URLSearchParams(location.search).get('m');

  MCX.router.start({ fallback: 'today', legacy: LEGACY });
  setTimeout(() => refresh(false), 300);     // the first snapshot (the price loads with its pages: router.onChange above)
  if (mParam) setTimeout(() => openMethod(mParam), 400);
})();

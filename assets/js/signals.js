/* MCX Revenue Monitor: the Signals page (is revenue rising, is it in the price?) and its sections.
   Data: /api/models?view=bands (lib/strategy_bands.py) for the page itself;
   /api/models?view=momentum (lib/cron_momentum.py: revenue regime + price overlay) and
   /api/models (lib/cron_models.py: price-gap ECM + multi-factor + their blend).
   Every rule and weight stated on the page is the one in those two jobs.
   Charts are SVG coloured by CSS variables, so they follow the theme without redrawing. */
(function () {
  'use strict';
  const fmt = MCX.fmt, num = fmt.num, V = MCX.svg, esc = V.esc;

  // ════════════════════════════════════════════════════════════════════════
  //  Model: pure functions (scripts/test_signals_js.js)
  // ════════════════════════════════════════════════════════════════════════
  // lib/cron_momentum.py
  const HOT = 1.05, COLD = 0.95;
  // lib/cron_models.py: ensemble = 0.30 × (−ECM z) + 0.70 × (3/7 revenue z + 4/7 turnover z)
  const W = { ecm: 0.30, rev: 0.70 * 3 / 7, turn: 0.70 * 4 / 7 };

  // [pill state, glyph, label]
  const COMPOSITE = { STRONG_BUY: ['strong-up', '▲▲', 'Strong buy'], BUY: ['up', '▲', 'Buy'], HOLD: ['', '■', 'Hold'],
                      WATCH: ['caution', '!', 'Watch'], SELL: ['down', '▼', 'Sell'], STRONG_SELL: ['strong-down', '▼▼', 'Strong sell'],
                      NEUTRAL: ['', '■', 'Neutral'] };
  // The activity score in words. Its Buy / Sell labels appear only with their record, in "Do the signals work?"
  const SCORE = { STRONG_BUY: ['strong-up', '▲▲', 'Very high'], BUY: ['up', '▲', 'High'], NEUTRAL: ['', '■', 'Normal'],
                  SELL: ['down', '▼', 'Low'], STRONG_SELL: ['strong-down', '▼▼', 'Very low'] };
  const REGIME = { HOT: ['up', '▲', 'Hot'], NEUTRAL: ['', '■', 'Neutral'], COLD: ['down', '▼', 'Cold'] };
  const OVERLAY = { BREAKOUT: ['up', '▲', 'Breakout'], BULL_CONT: ['up', '▲', 'Quiet rise'], OVERSOLD: ['caution', '!', 'Sharp fall'],
                    NEUTRAL: ['', '■', 'Neutral'] };
  // ECM: the gap's z-score against its own 60-day history; below its norm reads positive for the price
  const ECM = { STRONG_REVERT_UP: ['strong-up', '▲▲', 'Gap well below its norm'], MILD_REVERT_UP: ['up', '▲', 'Gap below its norm'],
                NEUTRAL: ['', '■', 'Gap near its norm'], MILD_EXTEND_DOWN: ['down', '▼', 'Gap above its norm'],
                STRONG_EXTEND_DOWN: ['strong-down', '▼▼', 'Gap well above its norm'] };
  // Multi-factor: described as activity, so the panel does not show a second "Buy" beside the ensemble's
  const ACTIVITY = { STRONG_BUY: ['strong-up', '▲▲', 'Activity well above its norm'], BUY: ['up', '▲', 'Activity above its norm'],
                     NEUTRAL: ['', '■', 'Activity near its norm'], SELL: ['down', '▼', 'Activity below its norm'],
                     STRONG_SELL: ['strong-down', '▼▼', 'Activity well below its norm'] };

  function pill(map, key) {
    const m = map[key] || ['none', '', 'No data'];
    return `<span class="pill${m[0] ? ' pill--' + m[0] : ''}">${m[1] ? `<span aria-hidden="true">${m[1]}</span>` : ''}${esc(m[2])}</span>`;
  }
  const label = (map, key) => (map[key] || [0, 0, 'No data'])[2];

  // The run of `key`'s current value at the end of rows. capped: the run reaches the first row
  function streak(rows, key) {
    if (!rows.length) return null;
    const v = rows[rows.length - 1][key];
    let i = rows.length - 1;
    while (i > 0 && rows[i - 1][key] === v) i--;
    return { value: v, n: rows.length - i, start: rows[i].date, startIdx: i, capped: i === 0 };
  }

  // How far the 10-day average can move before the regime changes, holding the 45-day fixed
  function cushion(s) {
    const ma10 = s.ma10_rev_cr, ma45 = s.ma45_rev_cr;
    if (!(ma10 > 0) || !(ma45 > 0)) return null;
    const hot = HOT * ma45, cold = COLD * ma45;
    if (s.regime === 'HOT') return { to: 'cool', level: hot, gap: ma10 - hot, pct: (ma10 - hot) / ma10 * 100 };
    if (s.regime === 'COLD') return { to: 'warm', level: cold, gap: cold - ma10, pct: (cold - ma10) / ma10 * 100 };
    const up = hot - ma10, dn = ma10 - cold;
    return up <= dn ? { to: 'hot', level: hot, gap: up, pct: up / ma10 * 100, other: cold }
                    : { to: 'cold', level: cold, gap: dn, pct: dn / ma10 * 100, other: hot };
  }

  // Days `key` changed, most recent first, with the close over each run (to the next change, or to now)
  function changes(rows, key) {
    const out = [];
    for (let i = 1; i < rows.length; i++) {
      if (rows[i][key] === rows[i - 1][key]) continue;
      out.push({ i, date: rows[i].date, from: rows[i - 1][key], to: rows[i][key], close: rows[i].close_price, regime: rows[i].regime });
    }
    out.forEach((c, k) => {
      const next = out[k + 1], end = next ? next.i : rows.length - 1;
      c.days = end - c.i + (next ? 0 : 1);
      c.ongoing = !next;
      c.runPct = rows[end].close_price && c.close ? (rows[end].close_price / c.close - 1) * 100 : null;
    });
    return out.reverse();
  }

  const signed = (v, dp = 1) => `${v >= 0 ? '+' : '−'}${num(Math.abs(v), dp)}`;
  const crs = v => `₹${num(v, 2)} Cr`;
  const dayWord = n => `${n} trading day${n === 1 ? '' : 's'}`;
  const longDate = iso => { const p = fmt.dateLong(iso).split(' '); return `${p[1]} ${p[2]}`; };   // "17 August"

  function momLede(s, st, rows) {
    const reg = (s.regime || '').toLowerCase();
    const run = st ? (st.capped ? `more than ${dayWord(st.n)}` : dayWord(st.n)) : null;
    const head = !run ? 'Revenue’s 10-day momentum.'
      : s.regime === 'NEUTRAL' ? `Revenue has been in the neutral zone for ${run}.`
      : `Revenue has run ${reg} for ${run}.`;
    const parts = [`The 10-day average of ${crs(s.ma10_rev_cr)} is ${num(s.ratio_10d_45d, 2)}× the 45-day average of ${crs(s.ma45_rev_cr)}.`];
    const c = cushion(s);
    if (c) {
      if (c.to === 'cool') parts.push(`At today’s 45-day average, it would have to fall below ${crs(c.level)}, a ${num(c.pct, 0)}% drop, for the regime to cool.`);
      else if (c.to === 'warm') parts.push(`At today’s 45-day average, it would have to rise above ${crs(c.level)}, ${num(c.pct, 0)}% higher, to leave the cold regime.`);
      else parts.push(`At today’s 45-day average, it turns hot above ${crs(Math.max(c.level, c.other))} and cold below ${crs(Math.min(c.level, c.other))}.`);
    }
    if (st && !st.capped && rows[st.startIdx].close_price && s.close_price && s.regime !== 'NEUTRAL') {
      const p = (s.close_price / rows[st.startIdx].close_price - 1) * 100;
      parts.push(`The share price is ${Math.abs(p) < 0.05 ? 'unchanged' : `${p > 0 ? 'up' : 'down'} ${num(Math.abs(p), 1)}%`} since the regime turned ${reg} on ${longDate(st.start)}.`);
    }
    return { head, deck: parts.join(' ') };
  }

  function overlayText(s) {
    if (s.adr_ratio === null || s.adr_ratio === undefined || s.price_mom_5d === null || s.price_mom_5d === undefined) return '';
    return `5-day average daily move is ${num(s.adr_ratio, 2)}× the 20-day; price ${signed(s.price_mom_5d * 100)}% over 5 days`;
  }

  // Share price change over h rows, grouped by each day's signal. A day's signal uses that day's
  // MCX revenue, known only after the evening session (23:30, or 23:55 in US winter), so it is first tradeable at the
  // next day's close: the change runs from row i + lag to row i + lag + h. Overlapping windows;
  // days without an outcome yet are left out. priceKey: 'close_price' (momentum) or 'price' (models).
  // keep(date), when given, limits the signal days counted; prices still come from all rows, so a
  // window that starts before a cutoff can end after it.
  function forward(rows, key, order, h = 10, priceKey = 'close_price', lag = 1, keep = null) {
    const g = {}, all = [];
    let first = null, last = null;
    for (let i = 0; i + lag + h < rows.length; i++) {
      if (keep && !keep(rows[i].date)) continue;
      const a = rows[i + lag][priceKey], b = rows[i + lag + h][priceKey], k = rows[i][key];
      if (!(a > 0) || !(b > 0) || !k || k === 'NO_DATA') continue;
      const r = (b / a - 1) * 100;
      (g[k] = g[k] || []).push(r); all.push(r);
      if (first === null) first = rows[i].date;
      last = rows[i].date;
    }
    const stat = xs => xs.length ? { n: xs.length, avg: xs.reduce((p, q) => p + q, 0) / xs.length, up: xs.filter(x => x > 0).length / xs.length * 100 } : null;
    if (!keep) { first = rows.length ? rows[0].date : null; last = rows.length > h + lag ? rows[rows.length - 1 - h - lag].date : null; }
    return { rows: order.filter(k => g[k]).map(k => ({ key: k, ...stat(g[k]) })), all: stat(all), first, last };
  }

  // Last day of data in the study that set the momentum rules ("MCX Momentum Strategy: 10D/45D F&O
  // Revenue Ratio, ADR Divergence Overlay, Entry & Exit Framework", data Sep 2024 – 11 Mar 2026).
  // Signal days after it are out of sample.
  const MOM_RULES_FIXED = '2026-03-11', MOM_RULES_FIXED_TEXT = '11 March 2026';
  const afterRules = d => d > MOM_RULES_FIXED, inStudy = d => d <= MOM_RULES_FIXED;

  // The study's trade rule, entering and exiting at the next row's close (a day's signal is known
  // only after MCX's evening session): buy after a Buy or Strong-buy day; sell after the first Sell
  // or Cold day, or once the position has been held maxHold rows. One position at a time. keep(date)
  // limits the entry days; exits follow the rule wherever they fall. A trade still open at the end
  // is left out. Before costs.
  function tradeBacktest(rows, lag = 1, keep = null, maxHold = 15) {
    const trades = [];
    let k0 = -1, k1 = -1;
    rows.forEach((r, i) => { if (!keep || keep(r.date)) { if (k0 < 0) k0 = i; k1 = i; } });
    let i = 0;
    while (i < rows.length) {
      const r = rows[i];
      if ((keep && !keep(r.date)) || (r.composite_signal !== 'BUY' && r.composite_signal !== 'STRONG_BUY')) { i++; continue; }
      const e = i + lag;
      if (e >= rows.length) break;
      let j = i + 1, why = null;
      for (; j < rows.length; j++) {
        if (rows[j].composite_signal === 'SELL' || rows[j].regime === 'COLD') { why = 'sell'; break; }
        if (j + lag - e >= maxHold) { why = 'time'; break; }
      }
      const x = j + lag;
      if (!why || x >= rows.length) break;
      const a = rows[e].close_price, b = rows[x].close_price;
      if (a > 0 && b > 0) trades.push({ entry: rows[e].date, exit: rows[x].date, signal: r.composite_signal, why, days: x - e, ret: (b / a - 1) * 100 });
      i = j + 1;
    }
    if (k0 < 0 || k0 + lag >= rows.length) return null;
    const s0 = k0 + lag, s1 = Math.min(k1 + lag, rows.length - 1);
    const rets = trades.map(t => t.ret), n = rets.length;
    const sorted = rets.slice().sort((p, q) => p - q);
    const bh = rows[s0].close_price > 0 && rows[s1].close_price > 0 ? (rows[s1].close_price / rows[s0].close_price - 1) * 100 : null;
    return {
      trades, n,
      win: n ? rets.filter(v => v > 0).length / n * 100 : null,
      avg: n ? rets.reduce((p, q) => p + q, 0) / n : null,
      med: n ? (n % 2 ? sorted[(n - 1) / 2] : (sorted[n / 2 - 1] + sorted[n / 2]) / 2) : null,
      compounded: n ? (rets.reduce((p, v) => p * (1 + v / 100), 1) - 1) * 100 : null,
      inMarket: s1 > s0 ? Math.min(100, trades.reduce((p, t) => p + t.days, 0) / (s1 - s0) * 100) : null,
      bh, from: rows[s0].date, to: rows[s1].date,
    };
  }

  // The out-of-sample line under the momentum headline: Strong-buy days after the rules were set
  // against all days. Calls a breakdown only when Strong buy has done no better than all days.
  function momCaveat(rows, h = 10) {
    if (!rows.length) return null;
    const fromStart = rows[0].date <= MOM_RULES_FIXED;
    const ev = forward(rows, 'composite_signal', ['STRONG_BUY'], h, 'close_price', 1, fromStart ? afterRules : null);
    const sb = ev.rows[0];
    if (!sb || !ev.all) return null;
    const since = fromStart ? `Since the rules were set on ${MOM_RULES_FIXED_TEXT}` : `Over the loaded history (from ${fmt.dateLong(ev.first)})`;
    const broken = sb.avg <= ev.all.avg;
    const body = `${since}, Strong-buy days have been followed by ${signed(sb.avg)}% over ${h} trading days (${num(sb.up, 0)}% of them up), against ${signed(ev.all.avg)}% for all days.`;
    const short = fromStart
      ? `Since ${fmt.dayMonth(MOM_RULES_FIXED)}, out of sample: strong-buy days ${signed(sb.avg)}% over ${h} days, all days ${signed(ev.all.avg)}%`
      : null;
    return { broken, sb, all: ev.all, short,
             text: broken ? `${body} The signal has not held up out of sample: read it as a description of revenue activity, not a trade.`
                          : `${body} ${num(sb.n)} Strong-buy days so far; the windows overlap, so this is thin evidence.` };
  }

  // Each part's contribution to the ensemble score
  function contributions(s) {
    const e = s.ecm || {}, m = s.multi_factor || {};
    if ([e.z_score, m.revenue_z, m.turnover_z].some(v => v === null || v === undefined)) return null;
    const parts = [
      { key: 'rev', label: 'Revenue', weight: W.rev, reading: m.revenue_z, value: W.rev * m.revenue_z },
      { key: 'turn', label: 'Turnover', weight: W.turn, reading: m.turnover_z, value: W.turn * m.turnover_z },
      { key: 'ecm', label: 'Price gap to fair value', weight: W.ecm, reading: -e.z_score, value: -W.ecm * e.z_score },
    ];
    return { parts, total: parts.reduce((a, p) => a + p.value, 0) };
  }

  const zWords = z => Math.abs(z) < 0.5 ? 'close to' : z >= 1 ? 'well above' : z > 0 ? 'above' : z <= -1 ? 'well below' : 'below';
  function ensLede(s) {
    const e = s.ensemble || {}, c = contributions(s);
    const sig = label(SCORE, e.signal).toLowerCase();
    if (!c || e.score === null || e.score === undefined) return { head: `The activity score is ${sig}.`, deck: '' };
    const lead = c.parts.reduce((a, b) => (Math.abs(b.value) > Math.abs(a.value) ? b : a));
    const what = lead.key === 'ecm'
      ? `the price’s gap to fair value sitting ${zWords(s.ecm.z_score)} its 60-day norm`
      : `exchange ${lead.key === 'rev' ? 'revenue' : 'turnover'} running ${zWords(lead.reading)} its 60-day norm`;
    const head = `The activity score is ${sig}, ${Math.abs(lead.value) < 0.15 ? 'with no part pulling hard either way' : `led by ${what}`}.`;
    const byName = { rev: 'revenue', turn: 'turnover', ecm: 'the price gap to fair value' };
    const list = c.parts.map(p => `${byName[p.key]} ${signed(p.value, 2)}`);
    const sc = e.score;
    const band = 'Between −0.5 and +0.5 is normal; beyond ±1.5 is very high or very low.';
    return { head, deck: `The score of ${signed(sc, 2)} adds three parts: ${list[0]}, ${list[1]} and ${list[2]}. ${band}` };
  }

  function ecmText(s, bandMean) {
    const e = s.ecm || {};
    if (e.spread_pct === null || e.spread_pct === undefined || e.z_score === null || e.z_score === undefined) return '';
    const where = e.spread_pct >= 0 ? `${num(e.spread_pct, 1)}% above` : `${num(-e.spread_pct, 1)}% below`;
    let t = `The price, ₹${num(s.price, 1)}, is ${where} the data-driven fair value of ₹${num(s.fair_value_base, 0)}.`;
    if (bandMean !== null && bandMean !== undefined) t += ` Over the last 60 days the gap has averaged ${signed(bandMean)}%,`;
    else t += ' Against its last 60 days,';
    const z = e.z_score;
    t += ` so today it is ${num(Math.abs(z), 2)} standard deviations ${z < 0 ? 'below' : 'above'} its norm.`;
    t += Math.abs(z) <= 0.5 ? ' That is close to its norm, so this part adds little to the score.'
      : z < 0 ? ' The score counts a gap below its norm in favour of the price. That assumes the gap closes; MCX’s price has not been shown to do so.'
      : ' The score counts a gap above its norm against the price. That assumes the gap closes; MCX’s price has not been shown to do so.';
    return t;
  }

  // ── Options feed (scripts/options_paper.py; rules in Docs/Options_Paper_Trading_Rules.md) ──
  const BOOK = { PCS: 'Put credit spread', CDS: 'Call debit spread', EVT_IFLY: 'Iron butterfly', EVT_STRADDLE: 'Long straddle' };
  const VARIANT = { v45_20: '45-day trend', v60_40: '60-day trend' };
  const TREND = { BULL: ['up', '▲', 'Bullish'], FLAT: ['', '■', 'Not bullish'] };
  const legsText = legs => (legs || []).map(l => `${l.qty > 0 ? 'Buy' : 'Sell'} ${num(l.strike)} ${l.type === 'CE' ? 'call' : 'put'}`).join(' · ');
  const isBull = s => !!s && s.signal > 0;

  // The two trend variants are separate ledger entries, but when both are bullish they open the same
  // strikes at the same fills. The page shows such a trade once, labelled with both signals.
  const legsKey = legs => (legs || []).map(l => `${l.qty}${l.type}${l.strike}@${l.fill == null ? '' : l.fill}`).join(',');
  const variantText = vs => {
    const known = Object.keys(VARIANT).filter(k => (vs || []).includes(k));
    if (known.length === 2 && vs.length === 2) return '45- and 60-day trend';
    return (vs || []).map(v => VARIANT[v] || v).join(', ');
  };
  function mergeVariants(rows, key) {
    const out = [], byKey = new Map();
    rows.forEach(r => {
      const k = key(r), hit = k == null ? null : byKey.get(k);
      if (hit && r.variant && !hit.variants.includes(r.variant)) { hit.variants.push(r.variant); return; }
      const m = { ...r, variants: r.variant ? [r.variant] : [] };
      if (k != null && !hit) byKey.set(k, m);
      out.push(m);
    });
    return out;
  }
  const recKey = t => `${t.book}|${t.shadow ? 1 : 0}|${t.net_entry}|${legsKey(t.legs)}`;
  const posKey = p => `${p.book}|${p.event ? 1 : 0}|${p.entry_date}|${p.mtm_per_lot}|${legsKey(p.legs)}`;

  // Headline and deck for the latest feed row
  function optLede(f) {
    const sig = f.signals || {}, rec = f.recommendation || {}, ph = rec.phase;
    const bulls = Object.keys(VARIANT).filter(k => isBull(sig[k])).length;
    const live = (rec.trades || []).filter(t => !t.shadow && t.status === 'open');
    const held = mergeVariants((f.positions || []).filter(p => !p.shadow), posKey).length;
    let head;
    // Full sentences, like every other page's headline.
    if (ph === 'before_entry') head = bulls ? `The revenue trend is bullish, so a paper trade is lined up for ${fmt.day(f.entry_date)}.` : 'No paper trade is lined up: the revenue trend is not rising.';
    else if (ph === 'entry_day') head = live.length ? 'Paper spreads opened today.' : 'No paper trade this series: the revenue trend is not rising.';
    else if (ph === 'in_trade') head = held ? `Holding ${held} paper spread${held === 1 ? '' : 's'} until ${fmt.day(f.exit_date)}.` : `No paper position this series; it ends ${fmt.day(f.exit_date)}.`;
    else if (ph === 'exit_day') head = 'Paper spreads closed today.';
    else head = rec.next_entry ? `No paper trade is open; the next entry date is ${fmt.day(rec.next_entry)}.` : 'No paper trade is open between series.';
    const trend = bulls === 2 ? 'Both revenue-trend signals are bullish'
      : bulls === 1 ? 'One of the two revenue-trend signals is bullish' : 'Neither revenue-trend signal is bullish';
    let deck = `${trend}, so the rule ${bulls ? 'takes' : 'skips'} the bullish spreads. Bearish readings are logged, never traded.`;
    const ev = f.event, r = ev && ev.reading;
    if (ev && ev.status === 'pending' && r)
      deck += ` Results on ${fmt.day(ev.results_date)}: the options price a ${num(r.implied_move * 100, 1)}% move, against a ${num(r.threshold_rich * 100, 2)}% threshold.`;
    return { head, deck, bulls };
  }

  // The feed keeps the last results event until a new date is set: once its exit day has gone, it is history
  const eventPast = f => { const ev = f && f.event; return !!ev && !!f.trading_date && f.trading_date > (ev.exit || ev.results_date); };
  const EVENT_ACT = { EVT_IFLY: 'iron butterfly', EVT_STRADDLE: 'long straddle' };
  function eventStat(f) {
    const ev = f.event, r = ev && ev.reading;
    if (!ev) return { label: 'Results day', value: '—', sub: 'no date set' };
    const value = r ? `${num(r.implied_move * 100, 1)}%` : '—';
    const line = r ? `${r.implied_move > r.threshold_rich ? 'above' : 'under'} the ${num(r.threshold_rich * 100, 2)}% rich line` : '';
    if (eventPast(f)) {
      const did = ev.trade ? (EVENT_ACT[ev.trade.book] || 'traded') : 'no trade';
      return { label: 'Last results: move priced', value, sub: [fmt.day(ev.results_date), line, did].filter(Boolean).join(' · ') };
    }
    return { label: 'Results-day move priced', value, sub: [fmt.day(ev.results_date), line || (ev.status || '').replace('_', ' ')].filter(Boolean).join(' · ') };
  }

  // Closed-trade summary rows next to the backtest's reference for the same structure
  // Rows of the two variants merge when they hold exactly the same closed trades (from the API's `trades`)
  function trackRows(track, backtest, trades) {
    const closedKeys = r => (trades || []).filter(t => t.status === 'closed' && !t.shadow && t.ret != null
        && t.variant === r.variant && t.book === r.book)
      .map(t => `${t.expiry}|${t.entry_date}|${t.ret}|${legsKey(t.legs)}`).sort().join(';');
    const key = r => { const k = trades ? closedKeys(r) : ''; return k ? `${r.book}|${k}` : null; };
    return mergeVariants((track || []).filter(t => !t.shadow), key)
      .map(t => ({ ...t, ref: (backtest || {})[t.book] || null }));
  }

  // ── ADR bands (lib/strategy_bands.py; verdict summary in its VERDICT block) ──
  // [pill state, glyph, label]. Turning up is the live signal (long only); the others are context.
  const BAND = { 'TURNING UP': ['strong-up', '▲', 'Turning up'], 'AT LOWER': ['up', '▲', 'At lower band'],
                 'IN BAND': ['', '■', 'In band'], 'AT UPPER': ['caution', '!', 'At upper band'],
                 'TURNING DOWN': ['caution', '▼', 'Turning down'], 'NO DATA': ['none', '', 'No data'],
                 'NO FIT': ['none', '–', 'No fit'] };

  const sdTxt = v => `${v >= 0 ? '+' : '−'}${num(Math.abs(v), 2)}`;
  const pctTxt = v => `${v >= 0 ? '+' : '−'}${num(Math.abs(v * 100), 1)}%`;
  const okStocks = stocks => (stocks || []).filter(s => s.available && s.today);
  const isBuy = st => st === 'TURNING UP' || st === 'AT LOWER';
  const isExit = st => st === 'TURNING DOWN' || st === 'AT UPPER';

  // Header: kicker, a one-line headline (the table carries the numbers), and the date + band-method line
  // Stocks shown for context, whose states are not counted as flags: Motilal Oswal joined on 1 Dec 2026, and
  // on its own 2024–26 history (unseen by the rules) no signal passed and turning down went the wrong way.
  const BAND_CONTEXT_ONLY = new Set(['Motilal Oswal']);
  // A stock whose line slopes down (fit_ok false from /api/models) gets a note instead of bands: never
  // charted, selected or counted.
  const fitOk = s => s.fit_ok !== false;
  const bandCounted = s => !BAND_CONTEXT_ONLY.has(s.name) && fitOk(s);

  function bandHead(stocks) {
    const ok = okStocks(stocks);
    if (!ok.length) return { kicker: 'ADR bands', head: 'No stock could be computed.', deck: '', dataTo: null };
    const counted = ok.filter(bandCounted), context = ok.filter(s => !bandCounted(s) && fitOk(s)).map(s => s.name);
    const noFit = ok.filter(s => !fitOk(s)).map(s => s.name);
    const flagged = counted.filter(s => isBuy(s.today.state)), exits = counted.filter(s => isExit(s.today.state));
    // Exit flags (trim longs, not shorts): the verdict found below-average returns follow these
    const exitTxt = exits.length ? ` Exit flag: ${exits.map(s => `${s.name} (${label(BAND, s.today.state).toLowerCase()})`).join(', ')}.` : '';
    const n = counted.length;                     // "in band" speaks only for the stocks whose flags count
    const all = n === 1 ? `${counted[0].name} is` : `${n === 2 ? 'both stocks' : n === 3 ? 'all three stocks' : `all ${n} stocks`} are`;
    const head = flagged.length
      ? `${flagged.map(s => s.name).join(' and ')} ${flagged.length === 1 ? 'is' : 'are'} flagged: ${flagged.map(s => label(BAND, s.today.state).toLowerCase()).join(', ')}.${exitTxt}`
      : exits.length ? `No buy flag today.${exitTxt}` : n ? `No buy or exit flag today: ${all} in band.` : 'No buy or exit flag today.';
    const ratio = ok.filter(fitOk).filter(s => (s.method || s.today.method) === 'ratio').map(s => s.name);
    const how = ratio.length ? `${ratio.join(' and ')} bands on actual ÷ line` : 'bands in ₹';
    const ctx = context.length ? `${context.join(' and ')}: shown for context, not counted as flags` : '';
    const nf = noFit.length ? `${noFit.join(' and ')}: revenue line doesn't fit, no bands` : '';
    // "data to" in the kicker: the latest date any stock shows
    const dataTo = ok.map(s => s.today.date).filter(Boolean).sort().slice(-1)[0] || null;
    return { kicker: 'ADR bands', head, deck: [bandThrough(stocks), how, ctx, nf].filter(Boolean).join(' · '), dataTo };
  }

  // What it would take to turn up: price below line − 1 SD, with the 10-day above the 45-day
  function turnUpText(t) {
    if (t.state === 'TURNING UP') return 'Turning up now.';
    const px = t.lo1, needPx = t.close > px, needTrend = !(t.ratio > 1);
    if (needPx && needTrend) return `Needs the price below ₹${num(px, 0)} and the 10-day revenue average back above the 45-day.`;
    if (needPx) return `Needs the price below ₹${num(px, 0)} (${num((1 - px / t.close) * 100, 1)}% lower).`;
    return 'Needs the 10-day revenue average back above the 45-day.';
  }

  // Band gauge: z clamped to −3…+3 SD, mapped across the gauge width
  const GAUGE_LIM = 3;
  const gaugeX = (z, w) => (Math.max(-GAUGE_LIM, Math.min(GAUGE_LIM, z)) + GAUGE_LIM) / (2 * GAUGE_LIM) * w;

  // Ribbon colour group for a day's state
  const RIBBON = { 'TURNING UP': 'up', 'AT LOWER': 'lower', 'IN BAND': 'band', 'AT UPPER': 'upper', 'TURNING DOWN': 'down' };
  // Consecutive days in the same ribbon group: [{key, from, to}] as row indexes
  function stateRuns(rows) {
    const out = [];
    rows.forEach((r, i) => {
      const k = RIBBON[r.state] || 'band', last = out[out.length - 1];
      if (last && last.key === k) last.to = i; else out.push({ key: k, from: i, to: i });
    });
    return out;
  }

  // Revenue in, price out: the latest line at a chosen 45-day ADR, with the ±1 and ±2 SD bands.
  // Rupee method: line ± k SD in ₹. Ratio method: centre = line × e^mu, band = centre × e^(±k sigma).
  function calcLine(t, adr) {
    const a = Number(adr);
    if (!(a > 0) || !isFinite(a)) return { error: 'Enter a 45-day revenue above ₹0 Cr.' };
    if (a > t.adr45 * 5) return { error: `Enter a figure within 5× today’s ₹${num(t.adr45, 2)} Cr.` };
    if (t.method === 'ratio') {
      const fit = t.a + t.b * a;
      if (!(fit > 0)) return { error: 'The line is below ₹0 at that revenue; enter a higher figure.' };
      const line = fit * Math.exp(t.mu);
      const at = k => line * Math.exp(k * t.sigma);
      return { line, buyWatch: at(-2), lo1: at(-1), hi1: at(1), trim: at(2) };
    }
    const line = t.a + t.b * a;
    return { line, buyWatch: line - 2 * t.sd, lo1: line - t.sd, hi1: line + t.sd, trim: line + 2 * t.sd };
  }

  // How the bands are measured, for the calculator note: ₹ SD, or ± % of the line
  function bandMethodText(t) {
    if (t.method !== 'ratio') return `bands at ±1 and ±2 SD of ₹${num(t.sd, 0)}`;
    const p = k => num((Math.exp(k * t.sigma) - 1) * 100, 0);
    return `bands on actual ÷ line: ±1 SD is −${num((1 - Math.exp(-t.sigma)) * 100, 0)}% / +${p(1)}%, ±2 SD −${num((1 - Math.exp(-2 * t.sigma)) * 100, 0)}% / +${p(2)}%`;
  }

  // The focus chart's two views: the revenue line (with states) or price ÷ 45-day revenue (descriptive)
  const BAND_VIEWS = {
    line: { line: 'line', lo1: 'lo1', lo2: 'lo2', hi1: 'hi1', hi2: 'hi2', z: 'z', states: true },
    ratio: { line: 'rv_line', lo1: 'rv_lo1', lo2: 'rv_lo2', hi1: 'rv_hi1', hi2: 'rv_hi2', z: 'rv_z', states: false },
  };
  // Rows a view can draw (the ratio view needs MIN_OBS days of its own history)
  const viewRows = (rows, view) => rows.filter(r => r[BAND_VIEWS[view].line] !== undefined && r[BAND_VIEWS[view].line] !== null);

  // "data through …" for the deck, only when the stocks' latest rows differ (Angel One's MTF revenue
  // lands a day after its other segments; NSE holidays): then it names each stock's date. When they
  // agree, the kicker's "data to" says it.
  const nbsp = s => s.replace(/ /g, ' ');     // keep "24 Nov" on one line on a phone
  function bandThrough(stocks) {
    const ok = okStocks(stocks);
    if (!ok.length) return '';
    const dates = ok.map(s => s.today.date);
    if (dates.every(d => d === dates[0])) return '';
    return 'data through ' + ok.map(s => nbsp(`${s.name} ${fmt.dayMonth(s.today.date)}`)).join(', ');
  }

  // A card's date; on an NSE holiday the close is the last one before it, so say which day it is from
  function bandDateText(t) {
    const d = nbsp(fmt.dayMonth(t.date));
    return t.close_date && t.close_date !== t.date ? `${d} (price ${nbsp(fmt.dayMonth(t.close_date))})` : d;
  }


  // Snapshot table row for one stock, formatted. A turn-up hint shows when the 10-day is above the
  // 45-day, or the price is within 0.5 SD of −1 SD (the turn-up trigger), and the stock is not already turning up.
  function snapRow(s) {
    if (!s.available || !s.today) return { name: s.name, available: false, state: 'NO DATA', reason: s.reason || 'Not available' };
    if (!fitOk(s)) return { name: s.name, available: false, state: 'NO FIT', reason: s.fit_note || "Revenue line doesn't fit, so no bands are shown" };
    const t = s.today, ratioBands = (s.method || t.method) === 'ratio';
    const near = t.ratio > 1 || Math.abs(t.z + 1) <= 0.5, tu = turnUpText(t);
    return { name: s.name, available: true, state: t.state, close: `₹${num(t.close, 0)}`, date: bandDateText(t), line: `₹${num(t.line, 0)}`,
             gap: pctTxt(t.close / t.line - 1), z: sdTxt(t.z), zWeek: sdTxt(t.z_week), zVal: t.z, zWeekVal: t.z_week,
             trend: `${t.ratio > 1 ? '↑' : '↓'} ${num(t.ratio, 2)}×`, buyWatch: `₹${num(t.lo2, 0)}`, trim: `₹${num(t.hi2, 0)}`,
             method: ratioBands ? 'ratio' : '₹', methodNote: bandMethodText(t),
             hint: t.state !== 'TURNING UP' && near ? `Turning up ${tu[0].toLowerCase()}${tu.slice(1)}` : '' };
  }

  // Sensitivity: the latest line and ±1 / ±2 SD bands at 0.8 / 1.0 / 1.2 / 1.4 × today's 45-day revenue
  // (the steps /api/models' line_at uses), each through calcLine, as the old calculator did
  const SENS_STEPS = [0.8, 1, 1.2, 1.4];
  const sensRows = t => SENS_STEPS.map(k => ({ k, adr: t.adr45 * k, ...calcLine(t, t.adr45 * k) }));

  // Signals table: one row per rule. Flags (lib/strategy_bands FLAG_TESTS) come from the API's
  // full-history `flags`; the revenue-trend row is read from the history in range.
  const RET_H = 20;
  const SIGNAL_RULES = [
    { key: 'turning_up', state: 'TURNING UP', name: 'Turning up', rule: 'ADR10 > ADR45 and z ≤ −1', action: 'Long, small size',
      verdict: 'Turning up', status: s => (s.name === 'MCX' || !bandCounted(s) ? 'Not proven' : 'Live') },
    { key: 'lower_band', state: 'AT LOWER', name: 'At lower band', rule: 'z ≤ −2', action: 'Buy-watch', verdict: 'Trade at ±2 SD', status: () => 'Not proven' },
    { key: 'upper_band', state: 'AT UPPER', name: 'At upper band', rule: 'z ≥ +2', action: 'Trim longs, not short',
      verdict: 'Turning down / top of the band', status: s => (bandCounted(s) ? 'Exit only' : 'Not proven') },
    { key: 'turning_down', state: 'TURNING DOWN', name: 'Turning down', rule: 'ADR10 < ADR45 and z ≥ +1', action: 'Trim longs, not short',
      verdict: 'Turning down / top of the band', status: s => (bandCounted(s) ? 'Exit only' : 'Not proven') },
    { key: 'trend', state: null, name: 'Revenue trend alone', rule: 'ADR10 > ADR45', action: 'Long',
      verdict: 'Revenue trend (10d > 45d), long only', status: () => 'Not proven' },
  ];
  const agoTxt = n => (n === 0 ? 'today' : `${num(n)} session${n === 1 ? '' : 's'} ago`);
  // A date, with the year when it is not the reference date's year
  const dateIn = (iso, ref) => nbsp(fmt.dayMonth(iso) + (String(iso).slice(0, 4) !== String(ref).slice(0, 4) ? ' ' + String(iso).slice(0, 4) : ''));
  // Close to close over the next RET_H rows from history (as lib/strategy_bands.episodes): null if the
  // date is outside the range, 'open' until RET_H rows have passed
  function retAfter(hist, date) {
    const i = hist.findIndex(r => r.date === date);
    if (i < 0) return null;
    const j = i + RET_H;
    return j < hist.length ? Math.round((hist[j].close / hist[i].close - 1) * 1e4) / 1e4 : 'open';
  }
  function signalRows(s, verdict) {
    const t = s.today, hist = s.history || [], flags = s.flags || {}, eps = s.episodes || [];
    const tested = name => {
      const v = ((verdict || {}).rules || []).find(r => r.rule === name);
      return v ? { verdict: v.verdict, detail: v.detail.split(';')[0] } : { verdict: '—', detail: '' };
    };
    return SIGNAL_RULES.map(R => {
      let active, last;
      if (R.key === 'trend') {
        const on = r => r.ratio !== null && r.ratio !== undefined && r.ratio > 1;
        let i = hist.length - 1;
        while (i >= 0 && !on(hist[i])) i--;            // the latest day it was on
        while (i > 0 && on(hist[i - 1])) i--;          // back to the start of that run
        active = hist.length ? on(hist[hist.length - 1]) : t.ratio > 1;
        if (i < 0) last = { when: 'Not in range', ago: '', ret: null };
        else if (i === 0 && on(hist[0])) last = { when: `Before ${dateIn(hist[0].date, t.date)}`, ago: 'on through the range', ret: null };
        else last = { when: dateIn(hist[i].date, t.date), ago: agoTxt(hist.length - 1 - i), ret: retAfter(hist, hist[i].date) };
      } else {
        const f = flags[R.key];
        active = !!(f && f.active);
        if (!f) last = { when: 'Never', ago: '', ret: null };
        else {
          const ep = eps.find(e => e.flag === R.key && e.date === f.date);
          last = { when: dateIn(f.date, t.date), ago: agoTxt(f.sessions_ago), ret: ep ? (ep.ret === null ? 'open' : ep.ret) : retAfter(hist, f.date) };
        }
      }
      const ret = last.ret === null ? '' : last.ret === 'open' ? `${RET_H}-day return open` : `${RET_H}-day return ${pctTxt(last.ret)}`;
      return { key: R.key, state: R.state, name: R.name, rule: R.rule, action: R.action, today: active ? 'Active' : '—',
               last: [last.when, last.ago].filter(Boolean).join(' · '), ret, retUp: typeof last.ret === 'number' ? last.ret >= 0 : null,
               tested: tested(R.verdict), status: R.status(s) };
    });
  }

  // ── The Signals page: is revenue rising, and is it already in the price? ──
  // Rows are one stock's ADR-band history. Both rules use thresholds that existed before the page: the options
  // book's 45-day trend (today against 20 sessions earlier) and the bands' own ±1 SD. Nothing here is fitted.
  // They were combined on 22 Dec 2026 after looking at the history, so only signal days from then on are a fair test.
  const VIEW_RULES_FIXED = '2026-12-22', VIEW_RULES_FIXED_TEXT = '22 December 2026';
  const TREND_LAG = 20, VIEW_H = 20, ADR_N = 45, STRETCH = 1;
  const trendUp = (rows, i) => (i < TREND_LAG || !(rows[i].adr45 > 0) || !(rows[i - TREND_LAG].adr45 > 0) ? null : rows[i].adr45 > rows[i - TREND_LAG].adr45);
  const VTREND = { RISING: ['up', '▲', 'Rising'], COOLING: ['', '▲', 'Rising, cooling'], FALLING: ['down', '▼', 'Falling'], RECOVERING: ['', '▼', 'Falling, picking up'] };
  const VPRICE = { STRETCHED: ['caution', '!', 'Stretched'], NEAR: ['', '■', 'Just short of stretched'], NORMAL: ['', '■', 'Not stretched'], LOW: ['', '■', 'Low for its revenue'] };

  function trendOf(rows) {
    const n = rows.length - 1, up = n < 0 ? null : trendUp(rows, n);
    if (up === null) return null;
    let i = n;
    while (trendUp(rows, i - 1) === up) i--;
    const t = rows[n], ratio = t.adr10 / t.adr45;
    return { up, chg: (t.adr45 / rows[n - TREND_LAG].adr45 - 1) * 100, ratio, days: n - i + 1, start: rows[i].date, capped: trendUp(rows, i - 1) === null,
             key: up ? (ratio < 1 ? 'COOLING' : 'RISING') : (ratio > 1 ? 'RECOVERING' : 'FALLING') };
  }
  // room: how far the price is below the stretched level (today's +1 SD), in % of the price
  function stretchOf(t) {
    if (!t || t.z === null || t.z === undefined) return null;
    const room = (t.hi1 / t.close - 1) * 100;
    return { room, level: t.hi1, gap: (t.close / t.line - 1) * 100, z: t.z,
             key: t.z >= STRETCH ? 'STRETCHED' : t.z <= -STRETCH ? 'LOW' : room <= 2 ? 'NEAR' : 'NORMAL' };
  }
  // Sessions until the trend changes sign if every coming session earned `pace`; null if not within `max`.
  // Arithmetic on known days, not a forecast: each new session replaces the one 45 back.
  function turnsIn(rows, pace, max = 60) {
    const up = trendUp(rows, rows.length - 1), rev = rows.map(r => r.rev_cr), adr = rows.map(r => r.adr45);
    if (up === null || rev.length < ADR_N || !(pace > 0) || rev.slice(-ADR_N).some(v => v === null || v === undefined)) return null;
    for (let k = 1; k <= max; k++) {
      rev.push(pace);
      adr.push(rev.slice(-ADR_N).reduce((a, b) => a + b, 0) / ADR_N);
      if ((adr[adr.length - 1] > adr[adr.length - 1 - TREND_LAG]) !== up) return k;
    }
    return null;
  }
  // What followed each combination: the share from the next close over 20 sessions (forward()), the next 20
  // sessions' revenue against that day's 45-day average, and how many separate spells the days come from.
  const CELLS = [['UP_N', 'Rising', 'Not stretched'], ['UP_S', 'Rising', 'Stretched'], ['DN_N', 'Falling', 'Not stretched'], ['DN_S', 'Falling', 'Stretched']];
  function likeToday(rows, keep = null) {
    const cells = rows.map((r, i) => { const up = trendUp(rows, i); return up === null || r.z === null || r.z === undefined ? null : `${up ? 'UP' : 'DN'}_${r.z >= STRETCH ? 'S' : 'N'}`; });
    const ev = forward(rows.map((r, i) => ({ date: r.date, close: r.close, cell: cells[i] })), 'cell', CELLS.map(c => c[0]), VIEW_H, 'close', 1, keep);
    const rev = {}, spells = {};
    rows.forEach((r, i) => {
      const c = cells[i];
      if (!c || (keep && !keep(r.date))) return;
      if (cells[i - 1] !== c || (keep && i && !keep(rows[i - 1].date))) spells[c] = (spells[c] || 0) + 1;
      if (i + VIEW_H < rows.length) (rev[c] = rev[c] || []).push(((rows.slice(i + 1, i + 1 + VIEW_H).reduce((a, x) => a + x.rev_cr, 0) / VIEW_H) / r.adr45 - 1) * 100);
    });
    return { today: cells[cells.length - 1] || null, all: ev.all, from: rows.length ? (rows[cells.findIndex(Boolean)] || rows[0]).date : null,
             rows: CELLS.map(([key, trend, price]) => {
               const e = ev.rows.find(r => r.key === key), v = rev[key];
               return { key, trend, price, n: e ? e.n : 0, spells: spells[key] || 0, avg: e ? e.avg : null, up: e ? e.up : null, rev: v ? v.reduce((a, b) => a + b, 0) / v.length : null };
             }) };
  }
  function viewLede(t, p) {
    if (!t) return { head: 'Not enough revenue history to read the trend.', deck: '' };
    const rev = { RISING: 'is rising', COOLING: 'is still rising but cooling', FALLING: 'is falling', RECOVERING: 'is still falling but picking up' }[t.key];
    const price = !p ? '' : { STRETCHED: ', and the price is stretched against it', NEAR: ', and the price is just short of stretched', NORMAL: ', and the price is not stretched', LOW: ', and the price is low for that revenue' }[p.key];
    return { head: `MCX’s revenue ${rev}${price}.`, deck: 'Two readings to weigh, not a Buy or Sell call. Neither has been proven on data it was not chosen on.' };
  }
  // The paper book in four figures; a trade both signals took counts once, at one lot each
  function bookOf(d) {
    if (!d || !d.success || !d.latest) return null;
    const f = d.latest, sig = f.signals || {}, held = mergeVariants((f.positions || []).filter(p => !p.shadow), posKey);
    const marks = held.map(p => p.mtm_per_lot).filter(v => v !== null && v !== undefined);
    const track = trackRows(d.track, d.backtest, d.trades), n = track.reduce((a, t) => a + t.n, 0);
    const bulls = Object.keys(VARIANT).filter(k => isBull(sig[k])).length;
    return { date: f.trading_date, held: held.length, mtm: marks.length ? marks.reduce((a, b) => a + b, 0) : null, exit: f.exit_date, bulls, closed: n,
             mean: n ? track.reduce((a, t) => a + t.n * t.mean_ret, 0) / n * 100 : null, wins: Math.round(track.reduce((a, t) => a + t.n * t.hit, 0)) };
  }

  MCX.signalsModel = { trendOf, stretchOf, turnsIn, likeToday, viewLede, bookOf, VIEW_RULES_FIXED, VTREND, VPRICE, SCORE, HOT, COLD, W, streak, cushion, changes, momLede, overlayText, forward, contributions, ensLede, ecmText, pill,
                       MOM_RULES_FIXED, afterRules, inStudy, tradeBacktest, momCaveat,
                       COMPOSITE, REGIME, OVERLAY, ECM, ACTIVITY, optLede, legsText, trackRows, mergeVariants, recKey, posKey, variantText, eventStat, BOOK, BAND, bandHead, snapRow, fitOk, turnUpText,
                       gaugeX, stateRuns, calcLine, bandMethodText, BAND_VIEWS, viewRows, bandThrough, bandDateText,
                       snapRow, sensRows, signalRows, SIGNAL_RULES };
  if (window.MCX_TEST) return;

  // ════════════════════════════════════════════════════════════════════════
  //  Shared page pieces
  // ════════════════════════════════════════════════════════════════════════
  const $ = id => document.getElementById(id);
  const INFO = '<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="M12 11v5"/><path d="M12 8h.01"/></svg>';
  const RANGES = ['30D', '60D', 'Q', '1Y', '2Y', 'Max'];
  const txt = V.text;
  const stat = (lab, body, sub, lead) => `<div class="stat${lead ? ' stat--lead' : ''}"><div class="stat-label">${lab}</div>${body}${sub ? `<div class="stat-sub">${sub}</div>` : ''}</div>`;
  const val = s => `<div class="stat-value">${s}</div>`;
  const pillRow = s => `<div class="stat-pill">${s}</div>`;
  const yearOf = iso => iso.slice(2, 4);
  const xLabel = (iso, long) => long ? `${fmt.dayMonth(iso)} ’${yearOf(iso)}` : fmt.dayMonth(iso);
  const pctCell = v => v === null || v === undefined ? '—' : `<span class="${Math.abs(v) < 0.05 ? '' : v > 0 ? 'up' : 'down'}">${signed(v)}%</span>`;

  // Five evenly spaced date ticks along the bottom
  function dateTicks(rows, X, y, long, compact) {
    const n = rows.length, k = compact ? 3 : 5, out = [];
    for (let j = 0; j < k; j++) {
      const i = Math.round(j * (n - 1) / (k - 1));
      out.push(txt(X(i), y, 'c-tick', xLabel(rows[i].date, long), j === 0 ? 'start' : j === k - 1 ? 'end' : 'middle'));
    }
    return out.join('');
  }
  const path = (rows, X, Y, key) => {
    let d = '', pen = false;
    rows.forEach((r, i) => {
      const v = r[key];
      if (v === null || v === undefined) { pen = false; return; }
      d += `${pen ? 'L' : 'M'}${X(i).toFixed(1)},${Y(v).toFixed(1)}`; pen = true;
    });
    return d;
  };
  // A band between two series (either may be missing on a row)
  function bandPath(rows, X, Y, lo, hi) {
    const pts = rows.map((r, i) => (lo(r) === null || hi(r) === null ? null : i)).filter(i => i !== null);
    if (pts.length < 2) return '';
    const up = pts.map(i => `${X(i).toFixed(1)},${Y(hi(rows[i])).toFixed(1)}`);
    const dn = pts.map(i => `${X(i).toFixed(1)},${Y(lo(rows[i])).toFixed(1)}`).reverse();
    return `M${up.join('L')}L${dn.join('L')}Z`;
  }
  function span(vals, padFrac) {
    const xs = vals.filter(v => v !== null && v !== undefined && isFinite(v));
    const lo = Math.min(...xs), hi = Math.max(...xs), p = (hi - lo || Math.abs(hi) || 1) * padFrac;
    return [lo - p, hi + p];
  }

  // What followed each signal (full history, loaded when the section comes into view)
  const SAME_HISTORY = 'The rules were chosen on this same history, which flatters them. Compare each row with all days: MCX’s shares rose over most of this period.';
  function evidenceHtml(ev, map, h, note = SAME_HISTORY) {
    if (!ev || !ev.all) return '<p class="note">Not enough history yet.</p>';
    const row = (lab, s, cls) => `<tr${cls ? ` class="${cls}"` : ''}><td>${lab}</td><td>${num(s.n)}</td><td>${pctCell(s.avg)}</td><td>${num(s.up, 0)}%</td></tr>`;
    return `<div class="table-scroll"><table class="v2-table sg-ev"><thead><tr><th scope="col">Signal that day</th><th scope="col">Days</th>`
      + `<th scope="col">Avg. change, ${h} days</th><th scope="col">Days up</th></tr></thead><tbody>`
      + ev.rows.map(r => row(pill(map, r.key), r)).join('')
      + `${row('All days', ev.all, 'total')}</tbody></table></div>`
      + `<p class="note">Signal days ${fmt.span(ev.first, ev.last)}. Each change runs from the next day’s close, the first chance to act, since a day’s signal needs MCX’s revenue from its evening session. It covers ${h} trading days, so the windows overlap and the counts overstate how much independent evidence there is. `
      + note + '</p>';
  }
  // One line for the study's trade rule against holding the shares over the same span
  function tradeHtml(bt) {
    if (!bt) return '';
    const rule = '<strong>The study’s trade rule</strong> (buy at the close after a Buy or Strong-buy day; sell at the close after the first Sell or Cold day, or after 15 trading days)';
    const hold = bt.bh === null ? '' : ` Holding the shares over the same span (${fmt.span(bt.from, bt.to)}): ${pctCell(bt.bh)}.`;
    if (!bt.n) return `<p class="note">${rule}: no completed trades yet.${hold}</p>`;
    return `<p class="note">${rule}: ${num(bt.n)} completed trade${bt.n === 1 ? '' : 's'}, ${num(bt.win, 0)}% won, average ${pctCell(bt.avg)} (median ${pctCell(bt.med)}), `
      + `${pctCell(bt.compounded)} compounded, in the market ${num(bt.inMarket, 0)}% of days.${hold} Before costs.</p>`;
  }
  function lazyEvidence(boxId, btnId, load) {
    const box = $(boxId);
    let started = false;
    const go = () => { if (started) return; started = true; box.innerHTML = '<span class="skel"></span>'; load(); };
    $(btnId).addEventListener('click', go);
    if (window.IntersectionObserver) {
      const io = new IntersectionObserver(es => { if (es.some(e => e.isIntersecting)) { io.disconnect(); go(); } }, { rootMargin: '200px' });
      io.observe(box);
    }
  }
  const fetchKey = r => (r === '2Y' || r === 'Max' ? r : '1Y');
  const n0 = r => RANGE_TRADING_DAYS[r];

  // ════════════════════════════════════════════════════════════════════════
  //  The Signals page
  // ════════════════════════════════════════════════════════════════════════
  // The bands' whole history (one request) gives every stock's two readings; the options feed loads beside it,
  // and either can fail without the other.
  const SV = { data: null, width: 0 };
  const SV_URL = '/api/models?view=bands&range=Max';
  const svMcx = () => { const m = SV.data && SV.data.stocks.find(x => x.name === 'MCX'); return m && m.available && m.today && (m.history || []).length ? m : null; };
  // Without the bands feed only the revenue block (with its error) and the options book stay on the page
  const svRest = off => ['svPrice', 'svPeers'].forEach(id => { $(id).closest('.sec').hidden = off; if (off) $('svLikeSec').hidden = true; });
  function loadView() {
    const book = fetchRanged('/api/models?view=options').then(renderBook).catch(e => MCX.ui.fail($('svBook'), 'the options book', e, loadView));
    const view = fetchRanged(SV_URL).then(d => {
      if (!d.success) throw new Error(d.error || 'No data');
      SV.data = d;
      if (!svMcx()) throw new Error('No MCX band history');
      renderView();
    }).catch(e => { svRest(true); MCX.ui.failPage('sv', { title: 'Signals', box: $('svRev'), what: 'the revenue trend', err: e.message || String(e), retry: loadView }); });
    return Promise.all([book, view]);
  }
  const pct0 = v => (v === null ? '—' : `<span class="${Math.abs(v) < 0.05 ? '' : v > 0 ? 'up' : 'down'}">${signed(v)}%</span>`);
// "at its 10-day pace the trend turns down in about 11 trading days; at its 45-day pace, about 23"
  function turnText(a, b, up) {
    const at = n => (n === null ? 'not within 60' : `about ${n}`), w = up ? 'down' : 'up';
    if (a === null && b === null) return `at its 10-day or 45-day pace, the trend does not turn ${w} within 60 trading days`;
    return a === null ? `at its 45-day pace the trend turns ${w} in about ${dayWord(b)}; at its 10-day pace, ${at(a)}`
      : `at its 10-day pace the trend turns ${w} in about ${dayWord(a)}; at its 45-day pace, ${at(b)}`;
  }

  function renderView() {
    const m = svMcx(), rows = m.history, today = m.today, t = trendOf(rows), p = fitOk(m) ? stretchOf(today) : null, l = viewLede(t, p);
    MCX.fresh.kicker($('svKicker'), 'Signals · end of day', 'share_price', today.date);
    $('svHead').textContent = l.head;
    $('svDeck').textContent = l.deck;
    svRest(!t);
    if (!t) { $('svRev').innerHTML = ''; return; }
    $('svRev').innerHTML = `<p class="sv-ans">${pill(VTREND, t.key)}<span>for ${t.capped ? 'more than ' : ''}${dayWord(t.days)}</span></p>`
      + `<p>The 45-day average is ${crs(today.adr45)} a day, <strong>${signed(t.chg)}%</strong> on 20 trading days ago. The last 10 days ran at ${crs(today.adr10)}, ${num(t.ratio, 2)}× the 45-day average.</p>`
      + `<p><strong>What would change it:</strong> if revenue stays ${turnText(turnsIn(rows, today.adr10), turnsIn(rows, today.adr45), t.up)}.</p>`;
    $('svPrice').innerHTML = !p ? `<p class="note">${esc(m.fit_note || 'No revenue line for MCX today.')}</p>`
      : `<p class="sv-ans">${pill(VPRICE, p.key)}<span>${sdTxt(p.z)} SD from its line</span></p>`
      + `<p>At ₹${num(today.close, 0)}, the share is <strong>${num(Math.abs(p.gap), 0)}% ${p.gap >= 0 ? 'above' : 'below'}</strong> the ₹${num(today.line, 0)} its 45-day revenue has usually gone with.</p>`
      + `<p><strong>What would change it:</strong> at today’s revenue, the price ${p.key === 'STRETCHED' ? 'stops being stretched below' : 'becomes stretched at'} ₹${num(p.level, 0)}, ${num(Math.abs(p.room), 1)}% ${p.room >= 0 ? 'higher' : 'lower'}.</p>`;
    const lk = p ? likeToday(rows) : null;
    $('svLikeSec').hidden = !lk;
    if (lk) renderLike(lk, likeToday(rows, d => d >= VIEW_RULES_FIXED));
    renderPeers();
    drawView();
  }

  function likeTable(lk, mark) {
    return `<div class="table-scroll"><table class="v2-table sv-like"><thead><tr><th scope="col">Revenue trend, price</th><th scope="col">Share, next 20 days</th><th scope="col">Days up</th>`
      + '<th scope="col">Revenue, next 20 days <small>against the 45-day average</small></th><th scope="col">Days</th><th scope="col">Separate spells</th></tr></thead><tbody>'
      + lk.rows.map(r => `<tr${mark && r.key === lk.today ? ' class="is-today"' : ''}><th scope="row">${r.trend}, ${r.price.toLowerCase()}${mark && r.key === lk.today ? ' <span class="pill">Today</span>' : ''}</th>`
        + `<td>${pct0(r.avg)}</td><td>${r.up === null ? '—' : `${num(r.up, 0)}%`}</td><td>${pct0(r.rev)}</td><td>${num(r.n)}</td><td>${num(r.spells)}</td></tr>`).join('')
      + (lk.all ? `<tr class="total"><th scope="row">All days</th><td>${pct0(lk.all.avg)}</td><td>${num(lk.all.up, 0)}%</td><td></td><td>${num(lk.all.n)}</td><td></td></tr>` : '') + '</tbody></table></div>';
  }
  function renderLike(lk, live) {
    $('svLikeSub').textContent = `Averages for MCX since ${longDate(lk.from)} ${lk.from.slice(0, 4)}. The share is measured from the next day’s close, the first chance to act`;
    $('svLike').innerHTML = likeTable(lk, true)
      + '<p class="note"><strong>Not proof.</strong> Each row is a handful of separate spells in a rising market, and the split was chosen after seeing this history. '
      + 'The revenue trend on its own narrowly failed a test set out in advance (t 1.80, 2 needed), and BSE and Angel One fit the pattern less well.'
      + (live.all ? `</p><h3 class="mo-ev-h">Since the rules were fixed (${VIEW_RULES_FIXED_TEXT}): the fair test</h3>${likeTable(live, false)}`
        : ` The rules are fixed from ${VIEW_RULES_FIXED_TEXT}; days from then on will be counted separately, as the fair test, once 21 trading days have passed.</p>`);
  }

  function renderPeers() {
    const list = SV.data.stocks.filter(x => x.name !== 'MCX');
    $('svPeers').innerHTML = '<div class="table-scroll"><table class="v2-table sv-peers"><thead><tr><th scope="col">Stock</th><th scope="col">Is revenue rising?</th><th scope="col">Is it in the price?</th><th scope="col">After days like its own today <small>share, next 20 days</small></th></tr></thead><tbody>'
      + list.map(x => {
        const name = `<th scope="row"><a href="#/signals/bands" data-stock="${esc(x.name)}">${esc(x.name)}</a>${x.today ? `<small>${esc(bandDateText(x.today))}</small>` : ''}</th>`;
        const t = x.available && x.today ? trendOf(x.history || []) : null;
        if (!t) return `<tr class="row-link">${name}<td colspan="3">${esc(x.reason || 'Not available')}</td></tr>`;
        const p = fitOk(x) ? stretchOf(x.today) : null, lk = p ? likeToday(x.history) : null, c = lk && lk.rows.find(r => r.key === lk.today);
        return `<tr class="row-link">${name}<td>${pill(VTREND, t.key)}<small>45-day average ${signed(t.chg)}% on 20 days ago</small></td>`
          + (p ? `<td>${pill(VPRICE, p.key)}<small>${num(Math.abs(p.gap), 0)}% ${p.gap >= 0 ? 'above' : 'below'} its line, ${sdTxt(p.z)} SD</small></td>`
               + `<td>${c && c.n ? `${pct0(c.avg)}<small>${num(c.n)} days in ${num(c.spells)} spells; all days ${signed(lk.all.avg)}%</small>` : '—'}</td>`
             : '<td colspan="2"><span class="pill">No reading</span><small>Its price has not followed its revenue, so it has no line</small></td>') + '</tr>';
      }).join('') + '</tbody></table></div>';
  }

  function renderBook(d) {
    const b = bookOf(d);
    if (!b) { $('svBook').innerHTML = '<p class="note">The paper trader has not published yet.</p>'; return; }
    $('svBook').innerHTML = '<div class="fv-stats sv-book">'
      + stat('Open paper spreads', val(num(b.held)), b.held ? `close ${fmt.day(b.exit)}` : 'none held')
      + stat('Marked now', val(b.mtm === null ? '—' : `${b.mtm < 0 ? '−' : ''}₹${num(Math.abs(b.mtm), 0)}`), 'one lot of each, against its entry price')
      + stat('Closed so far', val(num(b.closed)), b.closed ? `${num(b.wins)} won, ${signed(b.mean)}% on capital at risk on average` : 'no closed trades yet')
      + stat('Would it open a trade?', val(b.bulls === 2 ? 'Yes' : b.bulls ? 'Yes, one rule' : 'No'), `on entry day, at today’s readings: ${['neither revenue trend is', 'one of two revenue trends is', 'both revenue trends (45 and 60 days) are'][b.bulls]} rising`) + '</div>';
  }

  // The last year: 45- and 10-day average revenue with the falling spells shaded, and the price against its line
  function drawView() {
    const m = svMcx();
    if (!m || !$('svRevChart').clientWidth) return;
    SV.width = $('signalsView').clientWidth;
    const all = m.history, k0 = Math.max(0, all.length - 252), rows = all.slice(k0), box = $('svRevChart');
    const w = Math.round(box.clientWidth), pl = 40, pr = w < 420 ? 10 : 96, top = 10, ih = 170, h = top + ih + 26, iw = w - pl - pr;
    const [lo, hi] = span(rows.flatMap(r => [r.adr45, r.adr10]), 0.06), X = i => pl + iw * i / (rows.length - 1), Y = v => top + ih * (1 - (v - lo) / (hi - lo));
    const last = rows[rows.length - 1], sv = [V.open(w, h, `MCX revenue, 45-day and 10-day averages, ${fmt.span(rows[0].date, last.date)}`)];
    for (let i = 0; i < rows.length; i++) {
      if (trendUp(all, k0 + i) !== false) continue;
      let j = i;
      while (j + 1 < rows.length && trendUp(all, k0 + j + 1) === false) j++;
      sv.push(`<rect x="${X(i).toFixed(1)}" y="${top}" width="${Math.max(1.5, X(Math.min(j + 1, rows.length - 1)) - X(i)).toFixed(1)}" height="${ih}" class="c-band"/>`);
      i = j;
    }
    V.niceTicks(hi, 4, lo).forEach(v => sv.push(`<line x1="${pl}" x2="${w - pr}" y1="${Y(v).toFixed(1)}" y2="${Y(v).toFixed(1)}" class="c-grid"/>`, txt(pl - 8, Y(v) + 4, 'c-tick', `₹${num(v, 0)}`, 'end')));
    sv.push(`<path d="${path(rows, X, Y, 'adr10')}" class="c-typical"/>`, `<path d="${path(rows, X, Y, 'adr45')}" class="c-line"/>`);
    if (pr > 20) V.spread([{ y: Y(last.adr45) + 4, s: `45-day ₹${num(last.adr45, 1)}`, cls: 'c-label' }, { y: Y(last.adr10) + 4, s: `10-day ₹${num(last.adr10, 1)}`, cls: 'c-label2' }], 15, top, top + ih)
      .forEach(it => sv.push(txt(w - pr + 8, it.y, it.cls, it.s)));
    sv.push(dateTicks(rows, X, h - 6, rows.length > 200, true), '</svg>');
    box.innerHTML = sv.join('');
    V.hover(box, { pl, pt: top, iw, ih, h, pb: h - top - ih }, rows.map((_, i) => X(i)), i => {
      const r = rows[i], u = trendUp(all, k0 + i);
      return `<strong>${fmt.day(r.date)}</strong>${u === null ? '' : ` · trend ${u ? 'rising' : 'falling'}`}<br>45-day ${crs(r.adr45)} · 10-day ${crs(r.adr10)}`;
    });
    $('svPriceFig').hidden = !fitOk(m);
    if (fitOk(m)) bandChart($('svPriceChart'), m, viewRows(rows, 'line'), 'line', true);
  }
  // A stock's row opens the ADR bands on that stock
  $('svPeers').addEventListener('click', e => {
    const a = e.target.closest('a[data-stock]');
    if (!a) return;
    BD.sel = a.dataset.stock;
    MCX.storage.set('mcx.bands.stock', BD.sel);
  });

  // ════════════════════════════════════════════════════════════════════════
  //  Momentum
  // ════════════════════════════════════════════════════════════════════════
  const MO = { data: null, err: null, width: 0 };
  const moUrl = () => '/api/models?view=momentum&range=' + fetchKey(rangeState.momRegime || '60D');

  function loadMomentum() {
    return fetchRanged(moUrl()).then(d => {
      if (!d.success) throw new Error(d.error || 'No data');
      MO.data = d; MO.err = null; renderMomentum();
    }).catch(e => { MO.err = e.message || String(e); renderMomentum(); });
  }

  function renderMomentum() {
    const d = MO.data;
    if (!d) {
      if (MO.err) MCX.ui.failPage('mo', { title: '10-day momentum', box: $('moChart'), what: 'momentum', err: MO.err, retry: loadMomentum });
      return;
    }
    const s = d.snapshot, rows = d.history || [];
    const st = streak(rows, 'regime');
    const l = momLede(s, st, rows);
    MCX.fresh.kicker($('moKicker'), '10-day momentum · end of day', 'momentum', s.date);
    $('moHead').textContent = l.head;
    $('moDeck').textContent = l.deck;
    const c = cushion(s);
    const cz = !c ? stat('Room before the regime changes', val('—'))
      : c.to === 'cool' ? stat('Cushion before it cools', val(`₹${num(c.gap, 2)}<small>Cr/day</small>`), `10-day average must fall below ${crs(c.level)} (${num(c.pct, 0)}%), at today’s 45-day average`)
      : c.to === 'warm' ? stat('Gap before it warms', val(`₹${num(c.gap, 2)}<small>Cr/day</small>`), `10-day average must rise above ${crs(c.level)} (${num(c.pct, 0)}%), at today’s 45-day average`)
      : stat(`Room before it turns ${c.to}`, val(`₹${num(c.gap, 2)}<small>Cr/day</small>`), `turns ${c.to} ${c.to === 'hot' ? 'above' : 'below'} ${crs(c.level)} (${num(c.pct, 0)}%), at today’s 45-day average`);
    $('moStats').innerHTML = stat('Revenue regime', pillRow(pill(REGIME, s.regime)), `${st ? `${st.capped ? 'over ' : ''}${dayWord(st.n)} · ` : ''}10-day is ${num(s.ratio_10d_45d, 2)}× the 45-day`, true)
      + cz
      + stat('Price overlay', pillRow(pill(OVERLAY, s.adr_signal)), overlayText(s));
    renderMoChart();
    $('moRules').innerHTML = rulesHtml();
    $('moFoot').textContent = `Computed each morning, once the previous evening’s MCX revenue is in, from MCX’s daily revenue and the NSE share price; data through ${fmt.day(s.date)}.`;
    MO.width = $('momentum').clientWidth;
  }

  function renderMoChart() {
    const d = MO.data, box = $('moChart');
    const all = d.history || [], n = n0(rangeState.momRegime || '60D');
    const rows = n ? all.slice(-n) : all;
    if (rows.length < 2) { box.innerHTML = '<p class="note">Not enough history for a chart.</p>'; return; }
    const w = Math.round(box.clientWidth) || 800, compact = w < 520;
    const long = ['1Y', '2Y', 'Max'].includes(rangeState.momRegime) && rows.length > 200;
    const pl = compact ? 44 : 56, pr = compact ? 10 : 124;
    const stripY = 4, stripH = 10, aTop = 30, aH = compact ? 150 : 200, gap = 22, bH = compact ? 90 : 120;
    const bTop = aTop + aH + gap, h = bTop + bH + 26;
    const iw = w - pl - pr, X = i => pl + iw * i / (rows.length - 1);
    const [aLo, aHi] = span(rows.flatMap(r => [r.ma10_rev_cr, r.ma45_rev_cr * COLD, r.ma45_rev_cr * HOT]), 0.08);
    const YA = v => aTop + aH * (1 - (v - aLo) / (aHi - aLo));
    const [bLo, bHi] = span(rows.map(r => r.close_price), 0.1);
    const YB = v => bTop + bH * (1 - (v - bLo) / (bHi - bLo));
    const last = rows[rows.length - 1];
    const s = [V.open(w, h, `Revenue regime, 10-day and 45-day averages and share price, ${fmt.span(rows[0].date, last.date)}`)];
    // Regime strip
    const cw = iw / rows.length;
    rows.forEach((r, i) => s.push(`<rect x="${(pl + cw * i).toFixed(2)}" y="${stripY}" width="${(cw + 0.4).toFixed(2)}" height="${stripH}" class="rg rg-${esc(r.regime || 'NONE')}"/>`));
    // Panel A: neutral zone, averages
    V.niceTicks(aHi, compact ? 3 : 4, aLo).forEach(v => {
      s.push(`<line x1="${pl}" x2="${w - pr}" y1="${YA(v).toFixed(1)}" y2="${YA(v).toFixed(1)}" class="c-grid"/>`, txt(pl - 8, YA(v) + 4, 'c-tick', `₹${num(v, 0)}`, 'end'));
    });
    s.push(`<path d="${bandPath(rows, X, YA, r => r.ma45_rev_cr ? r.ma45_rev_cr * COLD : null, r => r.ma45_rev_cr ? r.ma45_rev_cr * HOT : null)}" class="c-band"/>`);
    s.push(`<path d="${path(rows, X, YA, 'ma45_rev_cr')}" class="c-typical"/>`, `<path d="${path(rows, X, YA, 'ma10_rev_cr')}" class="c-line"/>`);
    // Panel B: price
    V.niceTicks(bHi, compact ? 2 : 3, bLo).forEach(v => {
      s.push(`<line x1="${pl}" x2="${w - pr}" y1="${YB(v).toFixed(1)}" y2="${YB(v).toFixed(1)}" class="c-grid"/>`, txt(pl - 8, YB(v) + 4, 'c-tick', `₹${num(v, 0)}`, 'end'));
    });
    s.push(`<path d="${path(rows, X, YB, 'close_price')}" class="c-line c-line--price"/>`);
    // The current regime's start, when it is inside the range
    const st = streak(all, 'regime'), k0 = all.length - rows.length;
    if (st && !st.capped && st.startIdx >= k0 && last.regime !== 'NEUTRAL') {
      const xi = X(st.startIdx - k0), p = (last.close_price / all[st.startIdx].close_price - 1) * 100;
      s.push(`<line x1="${xi.toFixed(1)}" x2="${xi.toFixed(1)}" y1="${aTop - 4}" y2="${bTop + bH}" class="c-now"/>`);
      const t = `${label(REGIME, last.regime)} since ${fmt.dayMonth(st.start)} · price ${signed(p)}%`;
      const right = xi < w - pr - 190;
      s.push(txt(xi + (right ? 6 : -6), bTop - 6, 'c-label2', esc(t), right ? null : 'end', true));
    }
    // End labels
    if (!compact) {
      const xl = w - pr + 10, ma45 = last.ma45_rev_cr;
      const edge = last.regime === 'HOT' ? { v: ma45 * HOT, s: 'Cools' } : last.regime === 'COLD' ? { v: ma45 * COLD, s: 'Warms' } : null;
      const items = [{ y: YA(last.ma10_rev_cr) + 4, s: `10-day ${crs(last.ma10_rev_cr).replace(' Cr', '')}`, cls: 'c-label' },
                     { y: YA(ma45) + 4, s: `45-day ₹${num(ma45, 2)}`, cls: 'c-label2' }];
      if (edge) items.push({ y: YA(edge.v) + 4, s: `${edge.s} ₹${num(edge.v, 2)}`, cls: 'c-label2' });
      else items.push({ y: YA(ma45 * HOT) + 4, s: `Hot ₹${num(ma45 * HOT, 2)}`, cls: 'c-label2' }, { y: YA(ma45 * COLD) + 4, s: `Cold ₹${num(ma45 * COLD, 2)}`, cls: 'c-label2' });
      V.spread(items, 15, aTop, aTop + aH).forEach(it => s.push(txt(xl, it.y, it.cls, it.s)));
      s.push(txt(xl, YB(last.close_price) + 4, 'c-label', `Price ₹${num(last.close_price, 0)}`));
      s.push(txt(xl, stripY + 9, 'c-label3', 'Regime'));
    }
    s.push(dateTicks(rows, X, h - 6, long, compact), '</svg>');
    box.innerHTML = s.join('');
    const xs = rows.map((_, i) => X(i));
    V.hover(box, { pl, pt: stripY, iw, ih: bTop + bH - stripY, h, pb: h - bTop - bH }, xs, i => {
      const r = rows[i];
      return `<strong>${fmt.day(r.date)}</strong><br>`
        + `10-day ₹${num(r.ma10_rev_cr, 2)} · 45-day ₹${num(r.ma45_rev_cr, 2)} (${num(r.ratio_10d_45d, 2)}×, ${esc(label(REGIME, r.regime).toLowerCase())})<br>`
        + `<span class="c-tip-sub">Price ₹${num(r.close_price, 1)} · overlay ${esc(label(OVERLAY, r.adr_signal).toLowerCase())}</span>`;
    });
    $('moLegend').innerHTML = '<span><i class="sw sw--line"></i>10-day average revenue</span><span><i class="sw sw--typical"></i>45-day average</span>'
      + '<span><i class="sw sw--band"></i>Neutral zone, 0.95–1.05× the 45-day</span>'
      + '<span><i class="sw rg-HOT"></i>Hot</span><span><i class="sw rg-NEUTRAL"></i>Neutral</span><span><i class="sw rg-COLD"></i>Cold</span>'
      + '<span><i class="sw sw--line"></i>Share price (lower panel)</span>';
  }

  function renderMoLog() {
    const rows = RC.mom.history || [];
    const ch = changes(rows, 'composite_signal');
    const shown = RC.logAll ? ch : ch.slice(0, 10);
    const box = $('moLog');
    if (!ch.length) { box.innerHTML = `<p class="note">No change in the composite over the loaded history (${fmt.span(rows[0].date, rows[rows.length - 1].date)}).</p>`; return; }
    box.innerHTML = `<div class="table-scroll"><table class="v2-table sg-log"><thead><tr><th scope="col">Date</th><th scope="col">Composite</th><th scope="col">Regime</th>`
      + `<th scope="col">Close</th><th scope="col">Price over the run</th></tr></thead><tbody>`
      + shown.map(c => `<tr><td>${fmt.day(c.date)}</td><td><span class="sg-chg">${pill(COMPOSITE, c.from)}<span aria-label="to">→</span>${pill(COMPOSITE, c.to)}</span></td>`
        + `<td>${pill(REGIME, c.regime)}</td><td>₹${num(c.close, 1)}</td>`
        + `<td>${pctCell(c.runPct)}<small>${c.ongoing ? `${dayWord(c.days)} so far` : dayWord(c.days)}</small></td></tr>`).join('')
      + '</tbody></table></div>'
      + (ch.length > 10 ? `<button type="button" class="more-btn" id="moLogMore">${RC.logAll ? 'Show the latest 10' : `Show all ${ch.length} changes since ${fmt.dayMonth(rows[0].date)} ’${yearOf(rows[0].date)}`}</button>` : '');
    const b = $('moLogMore');
    if (b) b.addEventListener('click', () => { RC.logAll = !RC.logAll; renderMoLog(); });
  }

  function rulesHtml() {
    return `<div class="sg-regimes"><div>${pill(REGIME, 'HOT')}<span>10-day ÷ 45-day above ${HOT}</span></div>`
      + `<div>${pill(REGIME, 'NEUTRAL')}<span>Between ${COLD} and ${HOT}</span></div><div>${pill(REGIME, 'COLD')}<span>Below ${COLD}</span></div></div>`
      + '<p class="note">The price overlay compares the share price’s move over 5 days with its average daily move (close to close) over 5 days against 20 days, checked in this order:</p>'
      + '<ul class="sg-rules"><li><strong>Breakout</strong>: up more than 1.5%, with the 5-day average move above 1.5× the 20-day</li>'
      + '<li><strong>Quiet rise</strong>: up more than 1%, with the 5-day average move below 0.8× the 20-day</li>'
      + '<li><strong>Sharp fall</strong>: down more than 1%, with the 5-day average move above 1.3× the 20-day. The study reads this as a sell-off likely to bounce, so it softens the signal rather than deepening it</li>'
      + '<li><strong>Neutral</strong>: none of these</li></ul>';
  }

  // ── The Buy / Sell rules and their record: shown in "Do the signals work?" (/lab/diagnostics) ──
  const RC = { mom: null, oos: null, logAll: false };
  function matrixHtml() {
    const P = k => pill(COMPOSITE, k);
    const cell = (r, o) => {
      if (r === 'HOT') return P(o === 'OVERSOLD' ? 'BUY' : 'STRONG_BUY');
      if (r === 'NEUTRAL') return P(o === 'BREAKOUT' || o === 'BULL_CONT' ? 'BUY' : 'HOLD');
      return P(o === 'OVERSOLD' ? 'WATCH' : 'SELL');
    };
    const ov = ['BREAKOUT', 'BULL_CONT', 'NEUTRAL', 'OVERSOLD'];
    return `<div class="table-scroll"><table class="v2-table sg-matrix"><caption>The composite: price overlay × regime</caption><thead><tr><th scope="col">Overlay</th>${['HOT', 'NEUTRAL', 'COLD'].map(r => `<th scope="col">${esc(label(REGIME, r))}</th>`).join('')}</tr></thead><tbody>`
      + ov.map(o => `<tr><th scope="row">${esc(label(OVERLAY, o))}</th>${['HOT', 'NEUTRAL', 'COLD'].map(r => `<td>${cell(r, o)}</td>`).join('')}</tr>`).join('')
      + '</tbody></table></div>';
  }
  const MO_ALL = '/api/models?view=momentum&range=Max';
  function loadRecords() {
    // The out-of-sample line needs every signal day since the rules were set, so it comes from the full history
    const oos = fetchRanged(MO_ALL).then(d => {
      const cv = d.success ? momCaveat(d.history || []) : null, box = $('moCaveat');
      box.hidden = !cv;
      box.className = 'note mo-caveat' + (cv && cv.broken ? ' mo-caveat--warn' : '');
      box.textContent = cv ? cv.text : '';
    }).catch(e => { $('moCaveat').hidden = true; console.warn('Momentum record:', e); });
    const now = Promise.all([fetchRanged('/api/models?view=momentum&range=1Y'), fetchRanged('/api/models?range=60D')]).then(([m, e]) => {
      if (!m.success || !e.success) throw new Error(m.error || e.error || 'No data');
      RC.mom = m;
      const q = e.snapshot.position || {}, en = e.snapshot.ensemble || {};
      $('rcNow').innerHTML = `<p class="sv-ans">Momentum ${pill(COMPOSITE, m.snapshot.composite_signal)}<span>Activity score ${pill(COMPOSITE, en.signal)}</span></p>`
        + (q.score === null || q.score === undefined ? '' : `<p class="note">The score of ${signed(en.score, 2)} would imply a position ${num(Math.abs(q.score) * 100, 0)}% ${q.score >= 0 ? 'long' : 'short'} (the score ÷ 2, capped at 100%)${q.velocity_1d === null || q.velocity_1d === undefined ? '' : `; ${signed(q.velocity_1d * 100)} points on the day`}.</p>`);
      renderMoLog();
      $('rcMatrix').innerHTML = matrixHtml();
    }).catch(e => MCX.ui.fail($('rcNow'), 'the Buy and Sell rules', e, loadRecords));
    return Promise.all([oos, now]);
  }

  makeRangeToggle({ key: 'momRegime', containerId: 'moRange', ranges: RANGES, defaultRange: '60D', labelIds: ['moRangeLabel'],
                    onChange: () => loadMomentum() });
  lazyEvidence('moEvidence', 'moEvBtn', () => fetchRanged('/api/models?view=momentum&range=Max').then(d => {
    if (!d.success) throw new Error(d.error || 'No data');
    const h = d.history || [], order = ['STRONG_BUY', 'BUY', 'HOLD', 'WATCH', 'SELL'];
    const study = forward(h, 'composite_signal', order, 10, 'close_price', 1, inStudy);
    const live = forward(h, 'composite_signal', order, 10, 'close_price', 1, afterRules);
    $('moEvidence').innerHTML = `<h3 class="mo-ev-h">Since the rules were set (signal days after ${MOM_RULES_FIXED_TEXT})</h3>`
      + evidenceHtml(live, COMPOSITE, 10, 'These days come after the rules were fixed, so this is the out-of-sample record. Compare each row with all days.')
      + tradeHtml(tradeBacktest(h, 1, afterRules))
      + `<h3 class="mo-ev-h">Before the rules were set (signal days to ${MOM_RULES_FIXED_TEXT}; the study itself used September 2024 on)</h3>`
      + evidenceHtml(study, COMPOSITE, 10)
      + tradeHtml(tradeBacktest(h, 1, inStudy));
  }).catch(e => MCX.ui.fail($('moEvidence'), 'the full history', e)));

  // ════════════════════════════════════════════════════════════════════════
  //  Model ensemble
  // ════════════════════════════════════════════════════════════════════════
  const EN = { data: null, err: null, width: 0 };
  const enUrl = () => '/api/models?range=' + encodeURIComponent(rangeState.ecmChart || '60D');

  function loadModels() {
    return fetchRanged(enUrl()).then(d => {
      if (!d.success) throw new Error(d.error || 'No data');
      EN.data = d; EN.err = null; renderEnsemble();
    }).catch(e => { EN.err = e.message || String(e); renderEnsemble(); });
  }

  function renderEnsemble() {
    const d = EN.data;
    if (!d) {
      if (EN.err) MCX.ui.failPage('en', { title: 'Activity score', box: $('enBuild'), what: 'the models', err: EN.err, retry: loadModels });
      return;
    }
    const s = d.snapshot, rows = d.history || [], last = rows[rows.length - 1] || {};
    const l = ensLede(s);
    MCX.fresh.kicker($('enKicker'), 'Activity score · end of day', 'models', s.date);
    $('enHead').textContent = l.head;
    $('enDeck').textContent = l.deck;
    const e = s.ensemble || {}, ecm = s.ecm || {}, mf = s.multi_factor || {};
    const sc = e.score;
    $('enStats').innerHTML = stat('Activity score', val(sc === null || sc === undefined ? '—' : signed(sc, 2)) + pillRow(pill(SCORE, e.signal)),
        'Normal from −0.5 to +0.5; very high or low beyond ±1.5', true)
      + stat('Price gap to fair value', val(ecm.spread_pct === null || ecm.spread_pct === undefined ? '—' : `${signed(ecm.spread_pct)}%`),
        last.ecm_band_mean !== undefined && last.ecm_band_mean !== null ? `60-day average ${signed(last.ecm_band_mean)}%; z ${signed(ecm.z_score, 2)}` : '')
      + stat('Exchange activity', val(mf.composite_z === null || mf.composite_z === undefined ? '—' : signed(mf.composite_z, 2)),
        'z-score: revenue and turnover against their 60-day norm, blended 3 : 4');
    renderBuild(s);
    renderEnHist();
    $('enEcmPill').innerHTML = pill(ECM, ecm.signal);
    $('enEcm').innerHTML = `<p class="sg-para">${esc(ecmText(s, last.ecm_band_mean))}</p>`
      + '<p class="note">Fair value here is the data-driven base on Valuation. The gap’s z-score uses the last 60 trading days (at least 30).</p>';
    $('enMfPill').innerHTML = pill(ACTIVITY, mf.signal);
    $('enMf').innerHTML = factorsHtml(mf);
    $('enFoot').textContent = `Computed after each close by the model job, after the fair-value job; data through ${fmt.day(s.date)}.`;
    EN.width = $('ensemble').clientWidth;
  }

  // Waterfall of contributions on the −3…+3 scale, with the signal bands behind it
  function renderBuild(s) {
    const box = $('enBuild'), c = contributions(s);
    if (!c) { box.innerHTML = '<p class="note">Not enough data for today’s score.</p>'; $('enWeights').innerHTML = ''; return; }
    const w = Math.round(box.clientWidth) || 700, compact = w < 520;
    const lw = compact ? 104 : 176, rw = compact ? 44 : 64, top = 26, rowH = 42;
    const h = top + rowH * 4 + 24;
    const lim = Math.max(3, Math.ceil(Math.max(Math.abs(c.total), ...c.parts.map(p => Math.abs(p.value))) + 0.5));
    const X = v => lw + (w - lw - rw) * (v + lim) / (2 * lim);
    const sv = [V.open(w, h, `Activity score ${signed(c.total, 2)}: ` + c.parts.map(p => `${p.label} ${signed(p.value, 2)}`).join(', '))];
    // Bands
    [[-lim, -1.5, 'Very low'], [-1.5, -0.5, 'Low'], [-0.5, 0.5, 'Normal'], [0.5, 1.5, 'High'], [1.5, lim, 'Very high']].forEach(([a, b, t], k) => {
      if (k === 2) sv.push(`<rect x="${X(a).toFixed(1)}" y="${top - 4}" width="${(X(b) - X(a)).toFixed(1)}" height="${rowH * 4 + 4}" class="c-band"/>`);
      if (!compact || k !== 1 && k !== 3) sv.push(txt((X(a) + X(b)) / 2, top - 10, 'c-label3', t, 'middle'));
    });
    [-1.5, -0.5, 0.5, 1.5].forEach(v => sv.push(`<line x1="${X(v).toFixed(1)}" x2="${X(v).toFixed(1)}" y1="${top - 4}" y2="${top + rowH * 4}" class="c-grid"/>`));
    sv.push(`<line x1="${X(0).toFixed(1)}" x2="${X(0).toFixed(1)}" y1="${top - 4}" y2="${top + rowH * 4}" class="c-axis"/>`);
    let run = 0;
    c.parts.forEach((p, k) => {
      const y = top + rowH * k + rowH / 2, a = X(run), b = X(run + p.value);
      sv.push(`<rect x="${Math.min(a, b).toFixed(1)}" y="${(y - 7).toFixed(1)}" width="${Math.max(Math.abs(b - a), 1.5).toFixed(1)}" height="14" rx="2" class="c-bar"/>`);
      if (k) sv.push(`<line x1="${a.toFixed(1)}" x2="${a.toFixed(1)}" y1="${(y - rowH + 7).toFixed(1)}" y2="${(y - 7).toFixed(1)}" class="c-cross"/>`);
      // Name, then reading × weight underneath: the arithmetic behind the bar
      sv.push(txt(0, y - 3, 'c-label2', esc(compact ? p.label.replace('Price gap to fair value', 'Price gap') : p.label)));
      sv.push(txt(0, y + 13, 'c-label3', `${signed(p.reading, 2)} × ${num(p.weight * 100, 0)}%`));
      sv.push(txt(w, y + 4, 'c-label', signed(p.value, 2), 'end'));
      run += p.value;
    });
    const y = top + rowH * 3 + rowH / 2;
    sv.push(`<rect x="${Math.min(X(0), X(c.total)).toFixed(1)}" y="${(y - 8).toFixed(1)}" width="${Math.max(Math.abs(X(c.total) - X(0)), 2).toFixed(1)}" height="16" rx="2" class="c-ink"/>`);
    sv.push(txt(0, y + 4, 'c-label', 'Score'), txt(w, y + 4, 'c-label', signed(c.total, 2), 'end'));
    [-lim, -1.5, -0.5, 0, 0.5, 1.5, lim].forEach(v => { if (!compact || Number.isInteger(v)) sv.push(txt(X(v), h - 6, 'c-tick', v === 0 ? '0' : signed(v, Number.isInteger(v) ? 0 : 1), 'middle')); });
    sv.push('</svg>');
    box.innerHTML = sv.join('');
    $('enWeights').innerHTML = '<p class="note">Each reading is a z-score: today against its last 60 trading days. '
      + 'Revenue is the 5-day average of daily F&amp;O revenue; turnover is the 5-day average of futures notional plus option premium. The price gap’s sign is flipped, so a gap below its norm counts in favour.'
      + (Math.abs(c.total - s.ensemble.score) > 0.01 ? ` The job stores ${signed(s.ensemble.score, 2)}; the parts above are rounded.` : '') + '</p>';
  }

  function factorsHtml(mf) {
    const bar = z => {
      if (z === null || z === undefined) return '<span class="sg-zbar"></span>';
      const c = Math.max(-3, Math.min(3, z)), wd = Math.abs(c) / 3 * 50;
      return `<span class="sg-zbar" aria-hidden="true"><i style="left:${(c >= 0 ? 50 : 50 - wd).toFixed(1)}%;width:${wd.toFixed(1)}%"></i></span>`;
    };
    const zs = z => (z === null || z === undefined ? '—' : signed(z, 2));
    const row = (lab, sub, z, cls) => `<div class="sg-factor${cls ? ' ' + cls : ''}"><span class="sg-fname">${lab}${sub ? `<small>${sub}</small>` : ''}</span>${bar(z)}`
      + `<span class="sg-fval">${zs(z)}</span></div>`;
    return `<div class="sg-factors"><div class="sg-factor sg-factor--head" aria-hidden="true"><span></span><span class="sg-zscale"><span>−3</span><span>0</span><span>+3</span></span><span></span></div>`
      + row('Revenue', 'weight 3/7', mf.revenue_z)
      + row('Turnover', 'weight 4/7', mf.turnover_z)
      + row('Composite', '', mf.composite_z, 'sg-factor--total')
      + `</div><p class="note">Each factor is today’s value in standard deviations from its last 60 trading days. Share volume (${zs(mf.volume_z)}) and intraday calm (${zs(mf.volatility_z)}) are computed too, but were dropped from the score after a factor review found they added nothing.</p>`;
  }

  // Score (upper panel) and price gap (lower panel) on one time axis
  function renderEnHist() {
    const d = EN.data, box = $('enHist'), rows = d.history || [];
    if (rows.length < 2) { box.innerHTML = '<p class="note">Not enough history for a chart.</p>'; return; }
    const w = Math.round(box.clientWidth) || 900, compact = w < 520;
    const long = ['1Y', '2Y', 'Max'].includes(rangeState.ecmChart) && rows.length > 200;
    const pl = compact ? 40 : 52, pr = compact ? 10 : 118, aTop = 10, aH = compact ? 130 : 170, gap = 24, bH = compact ? 110 : 140;
    const bTop = aTop + aH + gap, h = bTop + bH + 26, iw = w - pl - pr, X = i => pl + iw * i / (rows.length - 1);
    const [aLo0, aHi0] = span(rows.map(r => r.ensemble_score), 0.1);
    const aLo = Math.min(aLo0, -1.8), aHi = Math.max(aHi0, 1.8);
    const YA = v => aTop + aH * (1 - (v - aLo) / (aHi - aLo));
    const [bLo, bHi] = span(rows.flatMap(r => [r.ecm_spread_pct, r.ecm_band_1dn, r.ecm_band_1up]), 0.08);
    const YB = v => bTop + bH * (1 - (v - bLo) / (bHi - bLo));
    const last = rows[rows.length - 1];
    const s = [V.open(w, h, `Activity score and price gap to fair value, ${fmt.span(rows[0].date, last.date)}`)];
    s.push(`<rect x="${pl}" y="${YA(0.5).toFixed(1)}" width="${iw}" height="${(YA(-0.5) - YA(0.5)).toFixed(1)}" class="c-band"/>`);
    [-1.5, 1.5].forEach(v => s.push(`<line x1="${pl}" x2="${w - pr}" y1="${YA(v).toFixed(1)}" y2="${YA(v).toFixed(1)}" class="c-typical"/>`));
    s.push(`<line x1="${pl}" x2="${w - pr}" y1="${YA(0).toFixed(1)}" y2="${YA(0).toFixed(1)}" class="c-axis"/>`);
    [-1.5, -0.5, 0, 0.5, 1.5].forEach(v => s.push(txt(pl - 8, YA(v) + 4, 'c-tick', v === 0 ? '0' : signed(v, 1), 'end')));
    s.push(`<path d="${path(rows, X, YA, 'ensemble_score')}" class="c-line"/>`);
    V.niceTicks(bHi, compact ? 3 : 4, bLo).forEach(v => s.push(`<line x1="${pl}" x2="${w - pr}" y1="${YB(v).toFixed(1)}" y2="${YB(v).toFixed(1)}" class="${Math.abs(v) < 1e-9 ? 'c-axis' : 'c-grid'}"/>`,
      txt(pl - 8, YB(v) + 4, 'c-tick', `${num(v, 0)}%`, 'end')));
    s.push(`<path d="${bandPath(rows, X, YB, r => r.ecm_band_1dn ?? null, r => r.ecm_band_1up ?? null)}" class="c-band"/>`);
    s.push(`<path d="${path(rows, X, YB, 'ecm_band_mean')}" class="c-typical"/>`, `<path d="${path(rows, X, YB, 'ecm_spread_pct')}" class="c-line"/>`);
    if (!compact) {
      const xl = w - pr + 10;
      const ia = [{ y: YA(last.ensemble_score) + 4, s: `Score ${signed(last.ensemble_score, 2)}`, cls: 'c-label' },
                  { y: YA(1.5) + 4, s: 'Very high', cls: 'c-label3' }, { y: YA(-1.5) + 4, s: 'Very low', cls: 'c-label3' }];
      V.spread(ia, 15, aTop, aTop + aH).forEach(it => s.push(txt(xl, it.y, it.cls, it.s)));
      const ib = [{ y: YB(last.ecm_spread_pct) + 4, s: `Gap ${signed(last.ecm_spread_pct)}%`, cls: 'c-label' }];
      if (last.ecm_band_mean !== null && last.ecm_band_mean !== undefined) ib.push({ y: YB(last.ecm_band_mean) + 4, s: `60-day avg ${signed(last.ecm_band_mean)}%`, cls: 'c-label2' });
      V.spread(ib, 15, bTop, bTop + bH).forEach(it => s.push(txt(xl, it.y, it.cls, it.s)));
    }
    s.push(txt(pl + 4, aTop + 12, 'c-label3', 'Activity score', null, true), txt(pl + 4, bTop + 12, 'c-label3', 'Price gap to fair value, %', null, true));
    s.push(dateTicks(rows, X, h - 6, long, compact), '</svg>');
    box.innerHTML = s.join('');
    V.hover(box, { pl, pt: aTop, iw, ih: bTop + bH - aTop, h, pb: h - bTop - bH }, rows.map((_, i) => X(i)), i => {
      const r = rows[i];
      return `<strong>${fmt.day(r.date)}</strong> · ${esc(label(SCORE, r.ensemble_signal))}<br>Score ${r.ensemble_score === null ? '—' : signed(r.ensemble_score, 2)}`
        + `<br><span class="c-tip-sub">Gap ${signed(r.ecm_spread_pct)}%${r.ecm_band_mean !== null && r.ecm_band_mean !== undefined ? ` · 60-day avg ${signed(r.ecm_band_mean)}%` : ''}</span>`;
    });
    $('enLegend').innerHTML = '<span><i class="sw sw--line"></i>Score (upper) and gap (lower)</span><span><i class="sw sw--band"></i>Normal band, ±0.5 (upper); 60-day average ±1 standard deviation (lower)</span>'
      + '<span><i class="sw sw--typical"></i>Very high / very low at ±1.5 (upper); 60-day average gap (lower)</span>';
  }

  makeRangeToggle({ key: 'ecmChart', containerId: 'enRange', ranges: RANGES, defaultRange: '60D', labelIds: ['enRangeLabel'],
                    onChange: () => loadModels() });
  lazyEvidence('enEvidence', 'enEvBtn', () => fetchRanged('/api/models?range=Max').then(d => {
    if (!d.success) throw new Error(d.error || 'No data');
    const ev = forward(d.history || [], 'ensemble_signal', ['STRONG_BUY', 'BUY', 'NEUTRAL', 'SELL', 'STRONG_SELL'], 10, 'price');
    $('enEvidence').innerHTML = evidenceHtml(ev, COMPOSITE, 10);
  }).catch(e => MCX.ui.fail($('enEvidence'), 'the full history', e)));

  // ── Resizing ─────────────────────────────────────────────────────────────
  if (window.ResizeObserver) {
    const watch = (id, st, redraw) => {
      let queued = false;
      new ResizeObserver(() => {
        if (queued) return;
        queued = true;
        requestAnimationFrame(() => { queued = false; const el = $(id); if (st.data && el.clientWidth && Math.abs(el.clientWidth - st.width) > 2) redraw(); });
      }).observe($(id));
    };
    watch('signalsView', SV, drawView);
    watch('momentum', MO, renderMomentum);
    watch('ensemble', EN, renderEnsemble);
  }

  // ════════════════════════════════════════════════════════════════════════
  //  Options (paper-trading feed)
  // ════════════════════════════════════════════════════════════════════════
  const OP = { data: null, err: null };
  const rs = (v, dp = 2) => (v === null || v === undefined ? '—' : `₹${num(v, dp)}`);
  const pctOf = v => (v === null || v === undefined ? '—' : `${signed(v * 100, 1)}%`);

  function loadOptions() {
    return fetchRanged('/api/models?view=options').then(d => {
      OP.data = d; OP.err = d.success || d.setup ? null : (d.error || 'No data'); renderOptions();
    }).catch(e => { OP.err = e.message || String(e); renderOptions(); });
  }

  function renderOptions() {
    const d = OP.data;
    if (OP.err || !d) {
      MCX.ui.failPage('op', { title: 'Options', head: 'The options feed could not be loaded.', box: $('opRec'), what: 'the options feed', err: OP.err || 'No data', retry: loadOptions });
      return;
    }
    const later = ['opPos', 'opEvent', 'opTrack', 'opNote'].map(id => $(id).closest('.sec'));
    later.forEach(s => { s.hidden = !d.success; });
    if (!d.success) {
      $('opKicker').textContent = 'Options';
      $('opHead').textContent = 'The options feed is not running yet';
      $('opDeck').textContent = '';
      $('opStats').innerHTML = '';
      if (d.error) console.warn('Options feed:', d.error);
      $('opRec').innerHTML = '<p class="note">The paper trader publishes here after its 15:10 run on NSE trading days. Nothing has been published yet.</p>';
      return;
    }
    const f = d.latest, sig = f.signals || {}, l = optLede(f);
    const runAt = (f.run_ts || '').slice(11, 16);
    MCX.fresh.kicker($('opKicker'), 'Options · paper trades', 'options', f.trading_date, { suffix: runAt ? `, ${runAt} IST` : '' });
    $('opHead').textContent = l.head;
    $('opDeck').textContent = l.deck;

    const trendStat = (k, lead) => {
      const s = sig[k];
      if (!s) return stat(VARIANT[k], val('—'));
      return stat(VARIANT[k], pillRow(pill(TREND, isBull(s) ? 'BULL' : 'FLAT')),
        `${signed(s.signal * 100, 1)}% vs ${k === 'v45_20' ? 20 : 40} days ago${s.z !== null && s.z !== undefined ? ` · z ${num(s.z, 2)}` : ''}`, lead);
    };
    const ev = f.event, r = ev && ev.reading;
    const es = eventStat(f);
    $('opStats').innerHTML = trendStat('v45_20', true) + trendStat('v60_40')
      + stat('This series', val(fmt.dayMonth(f.series_expiry)), `expiry · entry ${fmt.day(f.entry_date)}, exit ${fmt.day(f.exit_date)}`)
      + stat(es.label, val(es.value), es.sub);

    renderOpRec(f);
    renderOpPos(f);
    renderOpEvent(ev, f);
    renderOpTrack(d, f);
    $('opNote').innerHTML = `<p class="op-note">${esc(f.note || '')}</p>`;
    $('opFoot').textContent = `Paper trades only: no orders are placed. From the paper trader's run on ${fmt.day(f.trading_date)}${runAt ? ` at ${runAt} IST` : ''}; fills at the live bid and ask, costs included.`;
  }

  function tradeTable(rows, cols, cls) {
    return `<div class="table-scroll"><table class="v2-table${cls ? ' ' + cls : ''}"><thead><tr>${cols.map(c => `<th scope="col">${c}</th>`).join('')}</tr></thead><tbody>`
      + rows.join('') + '</tbody></table></div>';
  }

  function renderOpRec(f) {
    const rec = f.recommendation || {}, box = $('opRec');
    const trades = mergeVariants((rec.trades || []).filter(t => t.legs), recKey);
    $('opRecSub').textContent = rec.phase === 'entry_day' ? 'Opened today at the live bid and ask, one lot each'
      : rec.phase === 'before_entry' ? 'What the rule would open if today were the entry day, at the live bid and ask, one lot each'
      : 'New trades open on the entry day of each monthly series';
    if (!['before_entry', 'entry_day'].includes(rec.phase)) {
      box.innerHTML = `<p class="note">${rec.phase === 'in_trade' || rec.phase === 'exit_day' ? 'This series is under way: see the open positions.'
        : `No new trade until the next series${rec.next_entry ? `, entering ${esc(fmt.day(rec.next_entry))}` : ''}.`}</p>`;
      return;
    }
    if (!trades.length) { box.innerHTML = '<p class="note">No trade: neither revenue-trend signal is bullish.</p>'; return; }
    const rows = trades.map(t => `<tr${t.shadow ? ' class="muted"' : ''}><td>${esc(BOOK[t.book] || t.book)}<small>${esc(variantText(t.variants))}${t.shadow ? ' · shadow (bearish, not traded)' : ''}</small>`
      + `<small class="op-legs-phone">${esc(legsText(t.legs))}</small></td>`
      + `<td>${esc(legsText(t.legs))}<small>${t.legs.map(x => `${num(x.strike)} ${x.type === 'CE' ? 'call' : 'put'} ${num(x.bid, 2)}/${num(x.ask, 2)}`).join(' · ')}</small></td>`
      + `<td>${rs(Math.abs(t.net_entry))}<small>${t.net_entry < 0 ? 'credit' : 'debit'} per share</small></td>`
      + `<td>${rs(t.risk_per_lot, 0)}</td><td>${t.max_gain != null && t.lot ? rs(t.max_gain * t.lot, 0) : '—'}</td></tr>`);
    box.innerHTML = tradeTable(rows, ['Trade', 'Legs (bid/ask)', 'Net', 'At risk per lot', 'Most it can make per lot'], 'op-rec')
      + '<p class="note">When both signals are bullish they pick the same strikes, so the trade shows once. The ledger keeps one entry per signal so the paper record can tell them apart if they ever differ. Held to two trading days before expiry, no stops.</p>';
  }

  function renderOpPos(f) {
    const ps = mergeVariants((f.positions || []).filter(p => !p.shadow), posKey), box = $('opPos');
    if (!ps.length) { box.innerHTML = '<p class="note">No open paper positions.</p>'; return; }
    box.innerHTML = tradeTable(ps.map(p => `<tr><td>${esc(BOOK[p.book] || p.book)}<small>${esc(p.event ? 'Results day' : variantText(p.variants))} · ${esc(legsText(p.legs))}</small></td>`
      + `<td>${p.entry_date ? fmt.dayMonth(p.entry_date) : '—'}</td><td>${p.mtm_per_lot != null ? `${p.mtm_per_lot >= 0 ? '+' : '−'}₹${num(Math.abs(p.mtm_per_lot))}` : '—'}</td>`
      + `<td>${pctOf(p.mtm_pct)}</td></tr>`), ['Position', 'Opened', 'Marked per lot', 'Of capital at risk']);
  }

  function renderOpEvent(ev, f) {
    const box = $('opEvent');
    if (!ev) { box.innerHTML = '<p class="note">No results date set. Once MCX files its board-meeting notice, set it with <code>options_paper.py set-results-date</code>.</p>'; return; }
    const r = ev.reading, past = eventPast(f);
    let h = past
      ? `<p class="note">Last results: ${esc(fmt.day(ev.results_date))}. The trade was decided at 15:10 on ${esc(fmt.day(ev.entry))}${ev.trade ? ` and closed at 15:10 on ${esc(fmt.day(ev.exit))}` : ''}.</p>`
      : `<p class="note">Results ${esc(fmt.day(ev.results_date))}. The trade is decided at 15:10 on ${esc(fmt.day(ev.entry))} and closed at 15:10 on ${esc(fmt.day(ev.exit))}.</p>`;
    if (r) {
      const act = r.book === 'EVT_IFLY' ? 'an iron butterfly (sell the at-the-money call and put, buy wings about 7% away)'
        : r.book === 'EVT_STRADDLE' ? 'a long straddle' : 'no trade';
      h += `<p class="note">${ev.status === 'pending' ? 'Measured today' : 'Measured on the day'}: the options price a <strong>${num(r.implied_move * 100, 1)}%</strong> results-day move. `
        + `MCX's median move on results days since 2022 is 3.9%, so anything above ${num(r.threshold_rich * 100, 2)}% counts as rich. `
        + `The study gives no view on direction, so the rule ${ev.status === 'pending' ? 'would sell' : 'chose'} ${act}.</p>`;
    }
    if (ev.trade && ev.trade.legs) h += `<p class="note">${esc(legsText(ev.trade.legs))} · ${rs(Math.abs(ev.trade.net_entry))} ${ev.trade.net_entry < 0 ? 'credit' : 'debit'}, ${rs(ev.trade.risk_per_lot, 0)} at risk per lot.</p>`;
    if (ev.status && ev.status !== 'pending') h += `<p class="note">Status: ${esc(ev.status.replace('_', ' '))}.</p>`;
    if (past) h += '<p class="note">The next results date is not set yet; it is set once MCX files its board-meeting notice.</p>';
    box.innerHTML = h;
  }

  // The backtest is a reference, not a tested edge (ADR edge stress test, corrected 20 Nov 2026)
  const OPT_CAVEAT = 'The backtest is not a proven edge: on point-in-time revenue the revenue-trend signal failed its pre-registered test '
    + '(20-day IC t 1.80, t 2 needed), the bullish-only filter was chosen after the fact, and no mean above reaches t 2.';
  function renderOpTrack(d, f) {
    const rows = trackRows(d.track, d.backtest, d.trades), box = $('opTrack');
    const ref = Object.entries(d.backtest || {}).map(([k, b]) => `${esc(b.label)} ${signed(b.mean * 100, 0)}% per trade, ${num(b.hit * 100, 0)}% winners (${b.n} trades)`).join('; ');
    if (!rows.length) {
      box.innerHTML = `<p class="note">No closed paper trades yet. The first series closes ${esc(fmt.day(f.exit_date))}. Backtest for comparison (2022–2026, bullish signal only): ${ref}. The review comes after six series.</p>`
        + `<p class="note">${OPT_CAVEAT}</p>`;
      return;
    }
    box.innerHTML = tradeTable(rows.map(t => `<tr><td>${esc(BOOK[t.book] || t.book)}<small>${esc(variantText(t.variants))}</small></td>`
      + `<td>${num(t.n)}</td><td>${pctOf(t.mean_ret)}</td><td>${num(t.hit * 100, 0)}%</td><td>${t.pnl_per_lot >= 0 ? '+' : '−'}₹${num(Math.abs(t.pnl_per_lot))}</td>`
      + `<td>${t.ref ? `${signed(t.ref.mean * 100, 0)}%<small>${num(t.ref.hit * 100, 0)}% winners</small>` : '—'}</td></tr>`),
      ['Book', 'Trades', 'Mean return', 'Winners', 'P&amp;L, one lot', 'Backtest'])
      + (rows.some(t => t.variants.length > 1) ? '<p class="note">A row labelled with both signals is the same trades, counted once.</p>' : '')
      + '<p class="note">Too few trades to judge yet; the review after six series checks for a clear failure, not for proof.</p>'
      + `<p class="note">${OPT_CAVEAT}</p>`;
  }

  // ════════════════════════════════════════════════════════════════════════
  //  ADR bands (/api/models?view=bands; lib/strategy_bands.py)
  //  A snapshot table (one row per stock; a row selects the chart), one focus chart with a
  //  sensitivity strip under it, and the signals table for the selected stock.
  // ════════════════════════════════════════════════════════════════════════
  const BD = { data: null, err: null, width: 0, sel: null, view: null };
  const bdView = () => BD.view || (MCX.storage.get('mcx.bands.view') === 'ratio' ? 'ratio' : 'line');
  const BAND_RANGES = ['Q', '1Y', '2Y', 'Max'];
  const bdUrl = () => '/api/models?view=bands&range=' + (rangeState.bands || '1Y');
  const bdOk = () => (BD.data ? BD.data.stocks.filter(s => s.available && s.today && fitOk(s)) : []);

  function loadBands() {
    return fetchRanged(bdUrl()).then(d => {
      BD.data = d; BD.err = d.success ? null : (d.error || 'No data'); renderBands();
    }).catch(e => { BD.err = e.message || String(e); renderBands(); });
  }

  // The selected stock: last choice if still available, else the first stock with a flag, else the first
  function bdSelected() {
    const ok = bdOk();
    if (!ok.length) return null;
    const want = BD.sel || MCX.storage.get('mcx.bands.stock');
    const flagged = ok.find(s => s.today.state !== 'IN BAND');
    return ok.find(s => s.name === want) || flagged || ok[0];
  }
  function bdSelect(name) {
    if (!bdOk().some(s => s.name === name)) return;
    BD.sel = name;
    MCX.storage.set('mcx.bands.stock', name);
    renderBandSnap(BD.data);
    renderBandFocus();
  }

  function renderBands() {
    const d = BD.data;
    if (BD.err || !d) {
      MCX.ui.failPage('bd', { title: 'ADR bands', box: $('bdSnap'), what: 'the ADR bands', err: BD.err || 'No data', retry: loadBands });
      return;
    }
    const h = bandHead(d.stocks);
    MCX.fresh.kicker($('bdKicker'), h.kicker, 'share_price', h.dataTo);
    $('bdHead').textContent = h.head;
    $('bdDeck').textContent = h.deck;
    renderBandSnap(d);
    renderBandFocus();
    $('bdFoot').textContent = `Line refitted each day on the days before it (at least ${d.min_obs}); ${d.window}-day and ${d.fast}-day revenue averages; computed on request from the stored revenue and share price, ${d.as_of}.`;
    BD.width = $('bands').clientWidth;
  }

  // −3…+3 SD strip: buy-watch, turn zone, in band, caution, trim; dot = today, dashed tick = 5-day average
  // HTML, not SVG, so the dot stays round at any width (positions are % of the track)
  function gaugeHtml(z, zWeek) {
    const zones = [[-3, -2, 'buy'], [-2, -1, 'turn'], [-1, 1, 'band'], [1, 2, 'caution'], [2, 3, 'trim']];
    return `<span class="bd-gauge" role="img" aria-label="z ${sdTxt(z)} SD from the line; 5-day average ${sdTxt(zWeek)}">`
      + '<span class="bd-gauge-track">' + zones.map(([a, b, k]) => `<span class="bd-g-${k}" style="width:${(gaugeX(b, 100) - gaugeX(a, 100)).toFixed(2)}%"></span>`).join('') + '</span>'
      + `<span class="bd-g-avg" style="left:${gaugeX(zWeek, 100).toFixed(2)}%"></span>`
      + `<span class="bd-g-dot" style="left:${gaugeX(z, 100).toFixed(2)}%"></span></span>`;
  }

  // Snapshot: one row (tbody) per stock; clicking a row charts that stock
  function renderBandSnap(d) {
    const sel = bdSelected();
    const head = ['Stock', 'Close', 'Line', 'Gap', 'z <small>5-day avg</small>', 'ADR10/45', 'State',
                  'Buy-watch below <small>−2 SD</small>', 'Trim above <small>+2 SD</small>'];
    const body = d.stocks.map(s => {
      const r = snapRow(s);
      if (!r.available) {
        return `<tbody class="bd-stock bd-stock--na"><tr><th scope="row">${esc(r.name)}</th>`
          + `<td colspan="5" class="bd-na">${esc(r.reason)}</td><td>${pill(BAND, r.state)}</td><td colspan="2"></td></tr></tbody>`;
      }
      const on = sel && sel.name === s.name;
      return `<tbody class="bd-stock${on ? ' is-sel' : ''}" data-stock="${esc(r.name)}"><tr>`
        + `<th scope="row"><button type="button" class="bd-row-btn" data-stock="${esc(r.name)}" aria-pressed="${on}">${esc(r.name)}</button>`
        + `<small class="bd-method-tag" title="${esc(r.methodNote)}">${r.method === 'ratio' ? 'bands on ÷ line' : 'bands in ₹'}</small></th>`
        + `<td>${r.close}<small>${r.date}</small></td><td>${r.line}</td><td>${r.gap}</td>`
        + `<td><span class="bd-zcell">${gaugeHtml(r.zVal, r.zWeekVal)}<span>${r.z}<small>${r.zWeek}</small></span></span></td>`
        + `<td>${r.trend}</td><td>${pill(BAND, r.state)}</td><td>${r.buyWatch}</td><td>${r.trim}</td></tr>`
        + (r.hint ? `<tr class="bd-hint"><td colspan="9"><span>${esc(r.hint)}</span></td></tr>` : '') + '</tbody>';
    }).join('');
    $('bdSnap').innerHTML = `<div class="table-scroll bd-snap-scroll" tabindex="0" role="region" aria-label="Where each stock sits">`
      + `<table class="v2-table bd-snap"><thead><tr>${head.map(c => `<th scope="col">${c}</th>`).join('')}</tr></thead>${body}</table></div>`;
  }

  function renderBandFocus() {
    const s = bdSelected();
    if (!s) {
      $('bdViews').innerHTML = ''; $('bdChart').innerHTML = '<p class="note">No stock could be computed.</p>';
      $('bdLegend').innerHTML = ''; $('bdSens').innerHTML = ''; $('bdSignals').innerHTML = '';
      return;
    }
    const view = bdView();
    $('bdStockName').textContent = s.name;
    $('bdChartWhat').textContent = view === 'line' ? 'price against its revenue line' : 'price against 45-day revenue × its average multiple';
    $('bdViews').innerHTML = [['line', 'Line'], ['ratio', 'Ratio']].map(([k, t]) =>
      `<button type="button" class="bd-tab" data-view="${k}" aria-pressed="${k === view}">${t}</button>`).join('');
    drawBandChart(s);
    $('bdLegend').innerHTML = view === 'line'
      ? '<span><i class="sw sw--line"></i>Price</span><span><i class="sw sw--typical"></i>Line</span>'
        + `<span><i class="sw sw--band1"></i><i class="sw sw--band2"></i>±1 / ±2 SD${s.method === 'ratio' ? ' on actual ÷ line' : ' in ₹'}</span>`
        + '<span><i class="sw sw--tri"></i>Turning up</span><span><i class="sw sw--rib-up"></i><i class="sw sw--rib-down"></i>Strip: buy side / exit side (light: at a band)</span>'
      : '<span><i class="sw sw--line"></i>Price</span><span><i class="sw sw--typical"></i>45-day revenue × average multiple</span>'
        + '<span><i class="sw sw--band1"></i><i class="sw sw--band2"></i>±1 / ±2 SD of the multiple</span><span>Descriptive: no state is read from this view</span>';
    renderBandSens(s);
    renderBandSignals(s, BD.data.verdict);
  }

  function drawBandChart(s) {
    const rows = viewRows(s.history || [], bdView());
    if (rows.length > 1) bandChart($('bdChart'), s, rows, bdView());
    else $('bdChart').innerHTML = '<p class="note">Not enough history for a chart.</p>';
  }

  // plain: the price, line and bands without the band rules' own marks (the Signals page)
  function bandChart(box, s, rows, view, plain) {
    const K = BAND_VIEWS[view];
    const w = Math.round(box.clientWidth) || 900, compact = w < 520;
    const long = (plain || ['1Y', '2Y', 'Max'].includes(rangeState.bands || '1Y')) && rows.length > 200;
    const pl = compact ? 46 : 58, pr = compact ? 10 : 112, aTop = 10, aH = plain ? 170 : compact ? 200 : 280;
    const ribY = aTop + aH + 4, ribH = 4, h = ribY + ribH + 24, iw = w - pl - pr;
    const X = i => pl + iw * i / (rows.length - 1), step = iw / Math.max(1, rows.length - 1);
    const [aLo, aHi] = span(rows.flatMap(r => [r.close, r[K.lo2], r[K.hi2]]), 0.04);
    const YA = v => aTop + aH * (1 - (v - aLo) / (aHi - aLo));
    const last = rows[rows.length - 1], lineName = K.states ? 'Line' : 'Average';
    const sv = [V.open(w, h, K.states
      ? `${s.name}: price ₹${num(last.close, 0)} against the revenue line ₹${num(last[K.line], 0)}, z ${sdTxt(last[K.z])}, ${fmt.span(rows[0].date, last.date)}`
      : `${s.name}: price ₹${num(last.close, 0)} against 45-day revenue times its average multiple, ₹${num(last[K.line], 0)}, z ${sdTxt(last[K.z])}, ${fmt.span(rows[0].date, last.date)}`)];
    V.niceTicks(aHi, compact ? 3 : 5, aLo).forEach(v => sv.push(`<line x1="${pl}" x2="${w - pr}" y1="${YA(v).toFixed(1)}" y2="${YA(v).toFixed(1)}" class="c-grid"/>`,
      txt(pl - 8, YA(v) + 4, 'c-tick', `₹${num(v, 0)}`, 'end')));
    sv.push(`<path d="${bandPath(rows, X, YA, r => r[K.lo2], r => r[K.hi2])}" class="c-band-2"/>`,
            `<path d="${bandPath(rows, X, YA, r => r[K.lo1], r => r[K.hi1])}" class="c-band-1"/>`,
            `<path d="${path(rows, X, YA, K.line)}" class="c-typical"/>`, `<path d="${path(rows, X, YA, 'close')}" class="c-line"/>`);
    if (K.states && !plain) {
      // Turning-up starts as small up-triangles under the price
      rows.forEach((r, i) => {
        if (r.state === 'TURNING UP' && (i === 0 || rows[i - 1].state !== 'TURNING UP')) {
          const x = X(i), y = YA(r.close) + 10;
          sv.push(`<path d="M${(x - 5).toFixed(1)},${(y + 7).toFixed(1)}L${(x + 5).toFixed(1)},${(y + 7).toFixed(1)}L${x.toFixed(1)},${y.toFixed(1)}Z" class="c-turn-up"/>`);
        }
      });
      // State strip along the base: only the stretches outside IN BAND are coloured
      stateRuns(rows).filter(run => run.key !== 'band').forEach(run => {
        const x0 = Math.max(pl, X(run.from) - step / 2), x1 = Math.min(w - pr, X(run.to) + step / 2);
        sv.push(`<rect x="${x0.toFixed(1)}" y="${ribY}" width="${Math.max(1, x1 - x0).toFixed(1)}" height="${ribH}" class="bd-rib-${run.key}"/>`);
      });
    }
    if (!compact) {
      const xl = w - pr + 10;
      const ia = [{ y: YA(last.close) + 4, s: `₹${num(last.close, 0)}`, cls: 'c-label' }, { y: YA(last[K.line]) + 4, s: `${lineName} ₹${num(last[K.line], 0)}`, cls: 'c-label2' },
                  { y: YA(last[K.hi2]) + 4, s: `+2 SD ₹${num(last[K.hi2], 0)}`, cls: 'c-label3' }, { y: YA(last[K.lo2]) + 4, s: `−2 SD ₹${num(last[K.lo2], 0)}`, cls: 'c-label3' },
                  { y: YA(last[K.hi1]) + 4, s: `+1 SD ₹${num(last[K.hi1], 0)}`, cls: 'c-label3' }, { y: YA(last[K.lo1]) + 4, s: `−1 SD ₹${num(last[K.lo1], 0)}`, cls: 'c-label3' }];
      V.spread(ia, 15, aTop, aTop + aH).forEach(it => sv.push(txt(xl, it.y, it.cls, it.s)));
    }
    sv.push(dateTicks(rows, X, h - 6, long, compact || (plain && w < 700)), '</svg>');
    box.innerHTML = sv.join('');
    V.hover(box, { pl, pt: aTop, iw, ih: ribY + ribH - aTop, h, pb: h - ribY - ribH }, rows.map((_, i) => X(i)), i => {
      const r = rows[i];
      if (!K.states) {
        return `<strong>${fmt.day(r.date)}</strong><br>₹${num(r.close, 0)} vs ₹${num(r[K.line], 0)} · z ${sdTxt(r[K.z])}`
          + `<br><span class="c-tip-sub">Price ÷ 45-day revenue ${num(r.close / r.adr45, 0)}× against an average of ${num(r.rv_mult, 0)}×</span>`;
      }
      return `<strong>${fmt.day(r.date)}</strong>${plain ? '' : ` · ${esc(label(BAND, r.state))}`}<br>₹${num(r.close, 0)} vs line ₹${num(r.line, 0)} · z ${sdTxt(r.z)}`
        + `<br><span class="c-tip-sub">45-day revenue ₹${num(r.adr45, 2)} Cr · 10d/45d ${r.ratio === null ? '—' : num(r.ratio, 2)}</span>`;
    });
  }

  // Sensitivity: today's line and ±1 / ±2 SD bands at four 45-day revenues (calcLine, as the old calculator).
  // ±1 SD is where the turning rules fire (with the 10-day/45-day condition); ±2 SD is buy-watch / trim.
  function renderBandSens(s) {
    const t = s.today, rows = sensRows(t);
    const cell = (r, k) => (r.error ? '—' : `₹${num(r[k], 0)}`);
    $('bdSens').innerHTML = '<div class="table-scroll"><table class="v2-table bd-sens-table"><thead><tr><th scope="col">If ADR45 is<small>₹ Cr</small></th>'
      + rows.map(r => `<th scope="col"${r.k === 1 ? ' class="is-today"' : ''}>₹${num(r.adr, 2)}<small>${r.k === 1 ? 'today' : `${num(r.k, 1)}×`}</small></th>`).join('')
      + '</tr></thead><tbody>'
      + [['Buy-watch below', 'buyWatch', '−2 SD', 'is-outer'], ['Turning up below', 'lo1', '−1 SD · 10-day above 45-day', ''],
         ['Line', 'line', '', 'is-line'], ['Turning down above', 'hi1', '+1 SD · 10-day below 45-day', ''],
         ['Trim above', 'trim', '+2 SD', 'is-outer']].map(([lab, k, sub, cls]) =>
        `<tr${cls ? ` class="${cls}"` : ''}><th scope="row">${lab}${sub ? `<small>${sub}</small>` : ''}</th>${rows.map(r => `<td${r.k === 1 ? ' class="is-today"' : ''}>${cell(r, k)}</td>`).join('')}</tr>`).join('')
      + '</tbody></table></div>'
      + `<p class="note">${esc(s.name)}: price = ${num(t.a, 0)} + ${num(t.b, 1)} × ADR45${t.method === 'ratio' ? `, × ${num(Math.exp(t.mu), 3)} (the average of actual ÷ line)` : ''}, fitted on ${num(t.n)} days before today; ${esc(bandMethodText(t))}. Line values, not targets.</p>`;
  }

  // Signals table for the selected stock; the pre-registered verdict also fills the method drawer
  const STATUS_PILL = { 'Live': 'up', 'Not proven': '', 'Exit only': 'caution' };
  function renderBandSignals(s, verdict) {
    $('bdSigStock').textContent = s.name;
    const rows = signalRows(s, verdict);
    $('bdSignals').innerHTML = '<div class="table-scroll"><table class="v2-table bd-sig"><thead><tr>'
      + ['Rule', 'Action', 'Today', 'Last fired', 'Tested', 'Status'].map(c => `<th scope="col">${c}</th>`).join('') + '</tr></thead><tbody>'
      + rows.map(r => `<tr${r.today === 'Active' ? ' class="is-active"' : ''}>`
        + `<th scope="row">${r.state ? pill(BAND, r.state) : `<span class="pill"><span aria-hidden="true">↑</span>${esc(r.name)}</span>`}<small>${esc(r.rule)}</small></th>`
        + `<td>${esc(r.action)}</td><td>${r.today === 'Active' ? '<strong>Active</strong>' : '—'}</td>`
        + `<td>${esc(r.last)}${r.ret ? `<small${r.retUp === null ? '' : ` class="${r.retUp ? 'up' : 'down'}"`}>${esc(r.ret)}</small>` : ''}</td>`
        + `<td><strong>${esc(r.tested.verdict)}</strong>${r.tested.detail ? `<small>${esc(r.tested.detail)}</small>` : ''}</td>`
        + `<td><span class="pill${STATUS_PILL[r.status] ? ' pill--' + STATUS_PILL[r.status] : ''}">${esc(r.status)}</span></td></tr>`).join('')
      + '</tbody></table></div>';
    $('mdBandsVerdict').innerHTML = verdict ? tradeTable(verdict.rules.map(r => `<tr><td>${esc(r.rule)}</td><td><strong>${esc(r.verdict)}</strong></td><td>${esc(r.detail)}</td></tr>`),
      ['Rule', 'Verdict', 'Out of sample, after costs'])
      + `<p>Pre-registered test on MCX (2022–2026), BSE (2024–2026) and Angel One (2025–2026; its revenue is a model), ${esc(fmt.day(verdict.tested || verdict.as_of))}.${verdict.note ? ' ' + esc(verdict.note) : ''} Full memo: ${esc(verdict.doc)}.</p>`
      + '<p>Motilal Oswal was added on 1 Dec 2026; its revenue is a model of its broking business. On its own 2024–26 history, '
      + 'which the rules had not seen, no signal passed and turning down went the wrong way (right 2 times in 12), so its states are '
      + 'shown for context and are not counted as flags. While its revenue line slopes down (the price falls as revenue rises), '
      + 'the page shows no bands for it.</p>' : '';
  }

  // A click anywhere on a stock's rows selects it; the row's button carries the keyboard focus
  $('bdSnap').addEventListener('click', e => { const b = e.target.closest('[data-stock]'); if (b) bdSelect(b.dataset.stock); });
  $('bdViews').addEventListener('click', e => {
    const b = e.target.closest('button[data-view]');
    if (!b || !BAND_VIEWS[b.dataset.view]) return;
    BD.view = b.dataset.view;
    MCX.storage.set('mcx.bands.view', BD.view);
    renderBandFocus();
  });
  makeRangeToggle({ key: 'bands', containerId: 'bdRange', ranges: BAND_RANGES, defaultRange: '1Y', labelIds: ['bdRangeLabel'],
                    onChange: () => loadBands() });
  if (window.ResizeObserver) {
    let queued = false;
    new ResizeObserver(() => {
      if (queued) return;
      queued = true;
      requestAnimationFrame(() => {
        queued = false;
        const el = $('bands'), s = bdSelected();
        if (BD.data && s && el.clientWidth && Math.abs(el.clientWidth - BD.width) > 2) { BD.width = el.clientWidth; drawBandChart(s); }
      });
    }).observe($('bands'));
  }

  MCX.signals = { view: { mount: loadView }, records: { mount: loadRecords }, momentum: { mount: loadMomentum }, ensemble: { mount: loadModels }, options: { mount: loadOptions }, bands: { mount: loadBands } };
})();

/* MCX Revenue Monitor: Quarter, Valuation (price board), Scenarios.
   Data: /api/quarterly (reported quarters, the current quarter's projection, a finished quarter
   awaiting results, and backtests) and /api/valuation. Charts are SVG coloured by CSS variables. */
(function () {
  'use strict';
  const fmt = MCX.fmt, num = fmt.num, V = MCX.svg, esc = V.esc;

  // ════════════════════════════════════════════════════════════════════════
  //  Model: pure functions (scripts/test_value_js.js)
  // ════════════════════════════════════════════════════════════════════════
  const WORDS = ['no', 'one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight', 'nine', 'ten'];
  const words = n => (n >= 0 && n < WORDS.length ? WORDS[n] : String(n));
  const cr1 = v => `₹${num(v, 1)} Cr`;

  // How many past quarters the basis landed above / below reported profit
  function missStory(rows, key) {
    const n = rows.length, below = rows.filter(r => r[key] < 0).length, above = n - below;
    return { n, below, above };
  }
  // ── The Quarter page's four answers ──
  // d: /api/quarterly. A finished quarter leads until its results are entered (d.awaiting); running: the one trading now
  const QEND = { 1: '30 June', 2: '30 September', 3: '31 December', 4: '31 March' };
  const qn = q => String(q).split(' ')[0], cr0 = v => `₹${num(v, 0)} Cr`;
  const sessions = n => `${words(n)} session${n === 1 ? '' : 's'}`;
  function quarterView(d, running) {
    const waiting = !!d.awaiting && !running, v = waiting ? d.awaiting : d, cq = v.current_quarter, p = MCX.profit.of(d, running);
    const left = cq.trading_days_total - cq.trading_days_elapsed;
    return { cq, nf: v.non_fo, p, q: qn(cq.quarter), left, waiting, over: waiting || left <= 0, missing: (cq.missing_dates || []).length };
  }
  // How much of the projection is still open: the share of its F&O revenue already booked
  const CHANGE = { DONE: 'Nothing but the results', LITTLE: 'Very little', SOME: 'Some', LOT: 'A lot' };
  function changeOf(d, v) {
    const booked = v.cq.revenue_actual_cr, projected = v.cq.revenue_projected_cr, em = d.expense_model;
    if (!v.p || !(projected > 0) || !em) return null;
    const share = booked / projected;
    // Profit on each ₹1 Cr of F&O revenue: what is left after variable expenses, with the non-F&O revenue it brings
    const each = em.pat_slope * (1 - em.variable_pct / 100) * (1 + (v.nf ? v.nf.share : 0));
    return { key: v.over ? 'DONE' : share >= 0.85 ? 'LITTLE' : share >= 0.6 ? 'SOME' : 'LOT', booked, projected, share, each, left: v.left,
             floor: v.p.pat - each * (projected - booked), perDay: each * v.left, pace: v.left > 0 ? (projected - booked) / v.left : null,
             match: projected - (v.p.pat - v.p.prev.pat_cr) / each };        // F&O revenue at which profit equals the quarter before
  }
  // How far past projections landed from reported profit, by stage of the quarter, and at this one (read between stages)
  function modelOf(d, v) {
    if (!v.p || !v.nf) return null;
    const calls = Object.fromEntries(v.p.record.map(r => [r.point, r])), by = {};
    ((d.runrate_backtest || {}).rows || []).forEach(r => {
      if (typeof r.pat_projected_cr === 'number' && r.reported_pat_cr > 0) (by[r.point] = by[r.point] || []).push(Math.abs(r.pat_projected_cr / r.reported_pat_cr - 1) * 100);
    });
    const stages = Object.keys(by).map(Number).sort((a, b) => a - b)
      .map(point => ({ point, n: by[point].length, avg: by[point].reduce((a, b) => a + b, 0) / by[point].length, max: Math.max(...by[point]), ok: calls[point] ? calls[point].ok : 0, of: calls[point] ? calls[point].n : 0 }));
    if (!stages.length) return null;
    const done = v.over ? 1 : v.cq.completion_pct / 100, below = stages.filter(s => s.point <= done);
    const a = below[below.length - 1] || stages[0], b = stages.find(s => s.point >= done) || a;
    return { stages, done, a, b, miss: a === b ? a.avg : a.avg + (b.avg - a.avg) * (done - a.point) / (b.point - a.point) };
  }
  const missPct = m => (m < 0.5 ? 'under 1%' : `about ${num(m, 0)}%`);
  const stageName = p => (p === 0 ? 'at the start' : p === 1 ? 'at the end' : `at ${num(p * 100, 0)}% of the quarter`);
  // The year against each broker's estimate. pace: profit so far at this year's average quarter, a share. Arithmetic, not a forecast.
  function yearOf(d, analysts) {
    const fy = d && d.fy_projection, key = fy && 'eps' + String(fy.fy).slice(2);
    const est = ((fy && analysts) || []).filter(a => typeof a[key] === 'number' && a[key] > 0).map(a => ({ broker: a.broker, eps: a[key], date: a.report_date })).sort((a, b) => b.eps - a.eps);
    if (!est.length || !(fy.diluted_shares_cr > 0)) return null;
    const counted = fy.quarters_actual.map(q => ({ ...q, state: 'reported' }))
      .concat(fy.awaiting_quarter ? { ...fy.awaiting_quarter, state: 'estimated' } : [], fy.projected_quarter ? { ...fy.projected_quarter, state: 'projected' } : []);
    if (!counted.length) return null;
    const n = est.length, mid = n % 2 ? est[(n - 1) / 2].eps : (est[n / 2 - 1].eps + est[n / 2].eps) / 2, pace = fy.fy_pat_cr / counted.length * 4 / fy.diluted_shares_cr;
    // What the quarters still to come have to earn; with all four counted, what the open one has to
    const open = counted[counted.length - 1].state !== 'reported' ? counted[counted.length - 1] : null, names = counted.map(q => qn(q.quarter));
    const rest = ['Q1', 'Q2', 'Q3', 'Q4'].filter(q => !names.includes(q)), last = !rest.length && open;
    const toCome = last ? [qn(open.quarter)] : rest, have = fy.fy_pat_cr - (last ? open.pat_cr : 0);
    const need = eps => { const total = eps * fy.diluted_shares_cr - have; return { eps, total, per: total / toCome.length }; };
    const ago = toCome.length === 1 ? (d.actuals || []).find(a => a.quarter === `${toCome[0]} FY${+String(fy.fy).slice(2) - 1}`) : null;
    return { fy: fy.fy, complete: fy.is_complete, eps: fy.fy_eps, pat: fy.fy_pat_cr, counted, pace, est, n, ahead: est.filter(e => pace > e.eps).length, mid, top: est[0], have,
             toCome: fy.is_complete ? [] : toCome, needMid: need(mid), needTop: need(est[0].eps), heading: last ? open : null, ago: ago || null };
  }
  const yearAnswer = y => (y.ahead === y.n ? `Ahead of all ${words(y.n)}` : y.ahead ? `Ahead of ${y.ahead} of ${y.n}` : `Behind all ${words(y.n)}`);
  const listed = a => (a.length < 2 ? a.join('') : `${a.slice(0, -1).join(', ')} and ${a[a.length - 1]}`);

  function quarterHead(v, c) {
    const p = v.p;
    if (!p) return null;
    const k = Math.round(Math.abs(p.onPrev)), pq = qn(p.prev.quarter), at = k ? `${k}% ${p.onPrev > 0 ? 'above' : 'below'} ${pq}` : `level with ${pq}`;
    const change = c && { LITTLE: ', and little can change it now', SOME: ', and some of it can still change', LOT: ', but a lot can still change' }[c.key];
    const head = v.over ? `${v.q} trading is complete: profit is estimated at about ${cr0(p.pat)}, ${at}${p.key === 'CLOSE' ? ', but the likely range is too wide to call it' : ''}.`
      : `${v.q} profit is heading for about ${cr0(p.pat)}, ${at}${p.key === 'CLOSE' ? ', but the likely range is too wide to call it' : change || ''}.`;
    const deck = [`The likely range is ₹${num(p.lo, 0)} to ${num(p.hi, 0)} Cr.`];
    if (c && !v.over) deck.push(`${cr0(c.booked)} of F&O revenue is booked, ${num(c.share * 100, 0)}% of the projection, with ${sessions(v.left)} to go${v.cq.today_in_remaining ? ', including today' : ''}.`);
    if (!v.nf) deck.push('This leaves out non-F&O revenue, which could not be estimated.');
    if (v.missing) deck.push(`${sessions(v.missing).replace(/^./, x => x.toUpperCase())} ${v.missing === 1 ? 'has' : 'have'} no revenue recorded yet and ${v.missing === 1 ? 'is' : 'are'} estimated.`);
    if (v.cq.results_due) deck.push(`Results are due by ${fmt.dayMonth(v.cq.results_due)}.`);
    return { head, deck: deck.join(' ') };
  }
  function quarterLevels(v, c, y) {
    const out = [], p = v.p;
    if (p && c && !v.over) {
      const gap = c.match - c.booked;
      out.push({ what: `${v.q} profit matches ${qn(p.prev.quarter)}’s ${cr0(p.prev.pat_cr)}`, now: `${cr0(c.booked)} of F&O revenue booked`,
                 level: `${cr0(c.match)}, ${gap <= 0 ? 'already passed' : `₹${num(gap / v.left, 2)} Cr a day from here`}` },
               { what: `${v.q} trading ends`, now: `${v.left} session${v.left === 1 ? '' : 's'} left`, level: `${QEND[v.cq.q_num]} ${String(v.cq.label).slice(-4)}` });
    }
    if (v.cq.results_due) out.push({ what: `${v.q} results`, now: v.over ? 'Trading complete' : 'Still trading', level: `Due by ${fmt.dayMonth(v.cq.results_due)} ${v.cq.results_due.slice(0, 4)}` });
    if (y && y.toCome.length) {
      const each = y.toCome.length > 1 ? ' each' : '', now = y.heading ? `${qn(y.heading.quarter)} heading for ${cr0(y.heading.pat_cr)}` : `₹${num(y.eps, 2)} a share after ${words(y.counted.length)} quarter${y.counted.length === 1 ? '' : 's'}`;
      const add = (what, x) => out.push({ what: `${y.fy} reaches the ${what} estimate, ₹${num(x.eps, 2)} a share`, now, level: x.total <= 0 ? 'Already reached' : `${cr0(x.per)} from ${listed(y.toCome)}${each}` });
      if (y.n > 1) add('middle', y.needMid);
      add(y.n > 1 ? 'highest' : 'only', y.needTop);
    }
    return out;
  }
  function adjusted(d) {
    const bt = d.backtest, nf = d.non_fo;
    if (!bt || !nf || bt.miss_fo_avg_cr === null) return null;
    const a = d.current_quarter.pat_projected_cr - bt.miss_fo_avg_cr, b = nf.pat_projected_cr - bt.miss_all_avg_cr;
    return { fo: a, all: b, close: Math.abs(a - b) / ((a + b) / 2) < 0.05 };
  }

  // Data-driven signal from a price and the P/E band (same rules as api/valuation.py)
  function ddSignal(price, fv) {
    if (!price || !fv || !fv.base) return 'NO_DATA';
    if (price < fv.bear) return 'DEEP_VALUE';
    if (price < fv.base * 0.95) return 'UNDERVALUED';
    if (price <= fv.base * 1.05) return 'FAIR';
    if (price <= fv.bull) return 'OVERVALUED';
    return 'STRETCHED';
  }
  // The Tusk sheet, line by line (mirrors house_calc in lib/house_model.py).
  // inp: adr_fy28, days_fy28, non_fo_fy26, other_income_fy26, growth_fy27, growth_fy28, margin,
  // pe {bear, base, bull}, disc_fy28, disc_today, method ('fixed' | 'prorata'). todayIso: the valuation date.
  function houseCalc(inp, shares, todayIso, fy27End = '2027-03-31') {
    const grow = (1 + inp.growth_fy27) * (1 + inp.growth_fy28);
    const op = inp.adr_fy28 * inp.days_fy28, nonFo = inp.non_fo_fy26 * grow, other = inp.other_income_fy26 * grow;
    const total = op + nonFo + other, pat = total * inp.margin, eps = pat / shares;
    const daysLeft = Math.max(Math.round((Date.parse(fy27End) - Date.parse(todayIso)) / 86400000), 0);
    const prorata = inp.disc_fy28 * daysLeft / 365;
    const step2 = inp.method === 'prorata' ? prorata : inp.disc_today;
    const map = f => ({ bear: f(inp.pe.bear), base: f(inp.pe.base), bull: f(inp.pe.bull) });
    const fy28 = map(pe => pe * eps), fy27 = map(pe => pe * eps / (1 + inp.disc_fy28));
    const today = map(pe => pe * eps / (1 + inp.disc_fy28) / (1 + step2));
    return { op, nonFo, other, total, pat, eps, fy28, fy27, today, step2, daysLeft, prorata };
  }
  // Daily revenue the price implies at the data-driven multiple
  function revenuePricedIn(price, pe, c) {
    return ((price / pe) * c.diluted_shares_cr / c.pat_margin - c.non_fo_rev_cr) / c.trading_days;
  }
  // FY28 revenue per day at which the base case equals today's price
  function breakevenAdr(price, inp, shares, c) {
    const eps = price * (1 + inp.disc_fy28) * (1 + c.step2) / inp.pe.base;
    return (eps * shares / inp.margin - c.nonFo - c.other) / inp.days_fy28;
  }
  // Where the price sits against the house cases: within 5% of the base counts as near it
  function houseState(price, t) {
    if (Math.abs(price / t.base - 1) <= 0.05) return 'near';
    if (price < t.bear) return 'deep';
    if (price < t.base) return 'under';
    return price <= t.bull ? 'over' : 'stretched';
  }
  const HOUSE_STATE = { near: ['', 'Near the base case'], deep: ['strong-up', 'Below the bear case'], under: ['up', 'Below the base case'],
                        over: ['down', 'Above the base case'], stretched: ['strong-down', 'Above the bull case'] };
  function fvLede(price, t, inp, v) {
    const fv = v.snapshot.fair_value, pe = v.pe_bands.mean, ma45 = v.snapshot.eps_chain.ma45_rev_cr;
    const st = houseState(price, t);
    const gap = (t.base / price - 1) * 100, prem = (price / fv.base - 1) * 100;
    const r = x => `₹${num(x, 0)}`;
    // Both views read the same way: their value against the price (not one as a gap, one as "overvalued").
    const dgap = (fv.base / price - 1) * 100;
    // Two gaps under a point apart that round to different whole numbers (8% and 9%) look like a
    // real difference, so both get one decimal then.
    const dp = Math.abs(gap - dgap) < 1 && Math.round(Math.abs(gap)) !== Math.round(Math.abs(dgap)) ? 1 : 0;
    const pc = x => `${num(Math.abs(x), dp)}%`;
    const house = st === 'near' ? `values MCX at ${r(t.base)} a share, close to the price`
      : `values MCX at ${r(t.base)} a share, ${pc(gap)} ${gap > 0 ? 'above' : 'below'} the price`;
    const dd = Math.abs(dgap) < 5 ? `the data-driven view puts it at ${r(fv.base)}, close to the price`
      : `the data-driven view puts it at ${r(fv.base)}, ${pc(dgap)} ${dgap > 0 ? 'above' : 'below'}`;
    const cs = k => `${k} case (${r(t[k])} at ${inp.pe[k]}×)`;
    const where = { near: `close to the house ${cs('base')}`, deep: `below even the house ${cs('bear')}`,
                    under: `between the house ${cs('bear')} and ${cs('base')}`, over: `between the house ${cs('base')} and ${cs('bull')}`,
                    stretched: `above even the house ${cs('bull')}` }[st];
    const deck = `At ${r(price)}, the price sits ${where}, and ${Math.abs(prem).toFixed(0)}% ${prem >= 0 ? 'above' : 'below'} the data-driven base of ${r(fv.base)}. `
      + `The house case rests on ₹${num(inp.adr_fy28, 2)} Cr a day in FY28${ma45 ? `, against ₹${num(ma45, 2)} Cr over the last 45 days,` : ''} and on ${inp.pe.bear}–${inp.pe.bull}× FY28 earnings, against the stock’s own median of ${num(pe, 1)}× run-rate earnings.`;
    return { head: `The Tusk house model ${house}; ${dd}.`, deck, state: st, prem };
  }

  // Trailing twelve months: the last four reported quarters' profit over diluted shares
  function ttm(actuals, shares) {
    if (!actuals || actuals.length < 4 || !shares) return null;
    const last = actuals.slice(-4);
    return { eps: last.reduce((a, q) => a + q.pat_cr, 0) / shares, from: last[0].quarter, to: last[3].quarter };
  }

  // The regression cross-check as bear / base / bull (/api/valuation's house.regression): the line at
  // today's 45-day ADR, and one SD of its percent miss below and above it. Each case's distance from the
  // line and from the price, in %. null when the payload has no regression or predates the cases.
  function regressionCases(reg, price) {
    if (!reg || !['bear', 'base', 'bull'].every(k => typeof reg[k] === 'number' && reg[k] > 0)) return null;
    return ['bear', 'base', 'bull'].map(k => ({
      k, value: reg[k], fromLine: (reg[k] / reg.base - 1) * 100, vsPrice: price > 0 ? (reg[k] / price - 1) * 100 : null,
    }));
  }

  // ── Scenarios (moved from legacy.js, same arithmetic) ────────────────────
  // One year at a revenue per day: revenue − costs = EBITDA, + other income = PBT, − tax = PAT,
  // ÷ shares = EPS, × P/E = price. a: { days, opex, other, tax (%), shares }
  function yearModel(dailyRev, pe, a) {
    const annualRev = dailyRev * a.days, ebitda = annualRev - a.opex, pbt = ebitda + a.other;
    const tax = pbt > 0 ? pbt * a.tax / 100 : 0, pat = pbt > 0 ? pbt - tax : 0;
    const eps = a.shares > 0 ? pat / a.shares : 0, price = eps * pe;
    return { annualRev, ebitda, pbt, tax, pat, eps, price, mcap: price * a.shares };
  }
  // What the price implies: the revenue per day at your P/E, and the P/E at your revenue per day
  function impliedBy(price, dailyRev, pe, a) {
    const eps = pe > 0 ? price / pe : 0, pat = eps * a.shares, pbt = a.tax < 100 ? pat / (1 - a.tax / 100) : 0;
    const annualRev = pbt - a.other + a.opex, m = yearModel(dailyRev, pe, a);
    return { eps, pat, pbt, annualRev, rev: a.days > 0 ? annualRev / a.days : 0, pe: m.eps > 0 ? price / m.eps : null };
  }
  // A year in the FY table: revenue per day × sessions + other revenue, × margin = PAT, ÷ shares, × P/E
  function trendRow(r, shares) {
    const op = r.adr * r.days, tot = op + r.other, pat = tot * r.margin / 100, eps = shares > 0 ? pat / shares : 0;
    return { op, tot, pat, eps, px: eps * r.pe };
  }
  // An FY27 case: revenue per day grown by `growth`, × FY27 sessions + other income, × margin → EPS → price,
  // and that price discounted by `disc` %
  function caseRow(c, days, shares, disc, cmp) {
    const tot = c.adr * (1 + c.growth / 100) * days + c.other, pat = tot * c.margin / 100, eps = shares > 0 ? pat / shares : 0, px = eps * c.pe;
    return { tot, pat, eps, px, upside: cmp > 0 ? (px / cmp - 1) * 100 : null, target: px / (1 + disc / 100) };
  }

  // ── The price board: every model's bear / base / bull on one scale ────────
  // A row: { id, group, name, sub, to (its section's address), lo, base, hi, wlo, whi (outer range), dma }.
  // group 'model' is a valuation; 'check' a cross-check, left out of the headline's count.
  // dma: it starts from the 45-day revenue average.
  function boardScale(rows, price) {
    const vals = rows.flatMap(r => [r.lo, r.base, r.hi, r.wlo, r.whi]).concat(price).filter(v => typeof v === 'number' && isFinite(v));
    const step = 1000, lo = Math.floor(Math.min(...vals) * 0.97 / step) * step, hi = Math.ceil(Math.max(...vals) * 1.01 / step) * step;
    const ticks = [];
    for (let v = lo; v <= hi; v += step) ticks.push(v);
    return { lo, hi, ticks, pos: v => (v - lo) / (hi - lo) * 100 };
  }
  function boardLede(rows, price, ma45) {
    const m = rows.filter(r => r.group === 'model').slice().sort((a, b) => a.base - b.base);
    if (!m.length || !(price > 0)) return { head: '', deck: '' };
    const r0 = x => `₹${num(x, 0)}`, below = m.filter(r => r.base < price).length, n = m.length;
    const lo = m[0], hi = m[n - 1], cap = t => t[0].toUpperCase() + t.slice(1);
    const many = below === n ? `All ${words(n)} valuations put MCX below` : below === 0 ? `All ${words(n)} valuations put MCX at or above`
      : `${cap(words(below))} of ${words(n)} valuations put${below === 1 ? 's' : ''} MCX below`;
    const same = rows.filter(r => r.dma).map(r => r.name);
    return {
      head: `${many} its price of ${r0(price)}; their base cases run from ${r0(lo.base)} to ${r0(hi.base)}.`,
      deck: `Lowest: ${lo.name}. Highest: ${hi.name}. `
        + (same.length > 1 ? `${cap(words(same.length))} rows start from the same 45-day average revenue${ma45 ? ` (₹${num(ma45, 2)} Cr a day)` : ''}, so their agreement is not independent confirmation: ${same.join(', ')}.` : ''),
    };
  }
  // A section's headline: what this model says against the price
  function valueHead(subject, value, price) {
    const g = (value / price - 1) * 100, r = Math.round(Math.abs(g));
    return `${subject} at ₹${num(value, 0)} a share, ` + (r === 0 ? 'level with the price.' : `${r}% ${g > 0 ? 'above' : 'below'} the price.`);
  }
  // The Scenarios page's three cases at its current inputs
  function scenarioCases(rev, pe, adj, a) {
    return [['Bear', adj.bearRev, adj.bearPe], ['Base', 0, 0], ['Bull', adj.bullRev, adj.bullPe]].map(([n, dr, dp]) => {
      const rv = rev * (1 + dr / 100), p = pe * (1 + dp / 100);
      return { n, rv, p, m: yearModel(rv, p, a) };
    });
  }

  MCX.valueModel = { boardScale, boardLede, valueHead, scenarioCases, yearModel, impliedBy, trendRow, caseRow, quarterView, changeOf, modelOf, yearOf, yearAnswer, quarterHead, quarterLevels, adjusted, missStory, words, ddSignal, houseCalc, breakevenAdr, houseState, HOUSE_STATE, revenuePricedIn, fvLede, ttm, regressionCases };
  if (window.MCX_TEST) return;

  // ════════════════════════════════════════════════════════════════════════
  //  Shared
  // ════════════════════════════════════════════════════════════════════════
  const $ = id => document.getElementById(id);
  const INFO = '<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="M12 11v5"/><path d="M12 8h.01"/></svg>';
  const sgn = (v, dp = 0) => (v === null || v === undefined ? '—' : `${v > 0 ? '+' : v < 0 ? '−' : ''}₹${num(Math.abs(v), dp)}`);
  function stat(label, value, sub, lead) {
    return `<div class="stat${lead ? ' stat--lead' : ''}"><div class="stat-label">${label}</div><div class="stat-value">${value}</div>${sub ? `<div class="stat-sub">${sub}</div>` : ''}</div>`;
  }
  function table(head, rows, cls) {
    return `<div class="table-scroll"><table class="v2-table${cls ? ' ' + cls : ''}"><thead><tr>${head.map(h => `<th scope="col">${h}</th>`).join('')}</tr></thead><tbody>`
      + rows.map(r => `<tr${r.cls ? ` class="${r.cls}"` : ''}>${(r.cells || r).map(c => `<td>${c}</td>`).join('')}</tr>`).join('') + '</tbody></table></div>';
  }
  function onResize(el, fn) {
    if (!window.ResizeObserver) return;
    let w = 0, queued = false;
    new ResizeObserver(() => {
      if (queued) return; queued = true;
      requestAnimationFrame(() => { queued = false; if (Math.abs(el.clientWidth - w) > 2) { w = el.clientWidth; fn(); } });
    }).observe(el);
  }

  // ════════════════════════════════════════════════════════════════════════
  //  Quarter P&L
  // ════════════════════════════════════════════════════════════════════════
  // Four question cards, the evidence for one, and the levels to watch. Figures include estimated non-F&O
  // revenue, the basis the expense model is fitted on; F&O alone is in the table of past misses.
  const QS = { data: null, at: 0, val: null, err: {}, sel: 'profit', running: false, r: {} };

  // Cumulative revenue this quarter, the projection to the end, and (all basis) the non-F&O block
  function buildupSvg(w, d, all) {
    const cq = d.current_quarter, nf = d.non_fo, ds = cq.daily_series || [];
    const nt = Math.max(cq.trading_days_total, ds.length, 1);
    const compact = w < 470, h = compact ? 240 : w < 640 ? 280 : 320;
    const hiRev = all && nf ? nf.revenue_high_cr : cq.revenue_high_cr;
    const vmax = hiRev * 1.08;
    const f = V.frame(w, h, vmax, [compact ? 40 : 48, compact ? 8 : 132, 16, 30]);
    const X = i => f.pl + f.iw * (nt === 1 ? 0 : i / (nt - 1));
    const s = [V.open(w, h, `Cumulative ${cq.quarter} revenue: ₹${num(cq.revenue_actual_cr, 1)} crore booked, ₹${num(cq.revenue_projected_cr, 1)} crore F&O projected`
      + (all && nf ? `, ₹${num(nf.revenue_projected_cr, 1)} crore including non-F&O` : '')), `<defs>${V.hatch('qh')}</defs>`];
    s.push(V.grid(f, V.niceTicks(vmax, compact ? 3 : 4), v => `₹${num(v, 0)}`));
    const endX = X(nt - 1);
    // Range of the projection at the quarter's end (grey band = range)
    const lo = all && nf ? nf.revenue_low_cr : cq.revenue_low_cr, hi = hiRev;
    s.push(`<rect x="${(endX - 7).toFixed(1)}" y="${f.y(hi).toFixed(1)}" width="14" height="${(f.y(lo) - f.y(hi)).toFixed(1)}" rx="3" class="c-band"/>`);
    if (ds.length) {
      const i0 = ds.length - 1, last = ds[i0].cumul_cr;
      s.push(`<line x1="${X(i0).toFixed(1)}" y1="${f.y(last).toFixed(1)}" x2="${endX.toFixed(1)}" y2="${f.y(cq.revenue_projected_cr).toFixed(1)}" class="c-line" style="stroke-dasharray:2 4;stroke-linecap:round"/>`);
      s.push(`<path d="M${ds.map((p, i) => `${X(i).toFixed(1)},${f.y(p.cumul_cr).toFixed(1)}`).join('L')}" class="c-line" style="stroke-width:2.5px"/>`);
      s.push(`<circle cx="${X(i0).toFixed(1)}" cy="${f.y(last).toFixed(1)}" r="4.5" class="c-dot c-dot--now"/>`);
      if (!compact) s.push(V.text(X(i0) - 8, f.y(last) - 10, 'c-label', `Booked ₹${num(last, 1)}`, 'end', true));
    }
    if (all && nf) {
      const yb = f.y(cq.revenue_projected_cr), yt = f.y(nf.revenue_projected_cr);
      s.push(`<rect x="${(endX - 7).toFixed(1)}" y="${yt.toFixed(1)}" width="14" height="${(yb - yt).toFixed(1)}" fill="url(#qh)" class="c-proj"/>`);
    }
    if (!compact) {
      const xe = f.w - f.pr + 16, items = [];
      if (all && nf) {
        items.push({ y: f.y(nf.revenue_projected_cr) + 4, s: `Total ₹${num(nf.revenue_projected_cr, 0)}`, cls: 'c-label' });
        items.push({ y: f.y(nf.revenue_projected_cr) + 19, s: `incl. non-F&O ₹${num(nf.estimate_cr, 0)}`, cls: 'c-label2' });
        items.push({ y: f.y(cq.revenue_projected_cr) + 18, s: `F&O ₹${num(cq.revenue_projected_cr, 0)}`, cls: 'c-label2' });
      } else {
        items.push({ y: f.y(cq.revenue_projected_cr) + 4, s: `F&O ₹${num(cq.revenue_projected_cr, 0)}`, cls: 'c-label' });
        items.push({ y: f.y(cq.revenue_projected_cr) + 19, s: 'projected', cls: 'c-label2' });
      }
      V.spread(items, 14, f.pt + 4, f.y(0)).forEach(it => s.push(V.text(xe, it.y, it.cls, it.s)));
    }
    // Month starts along the bottom, and the quarter's end
    let lastM = '';
    ds.forEach((p, i) => { const m = p.date.slice(0, 7); if (m !== lastM) { lastM = m; s.push(V.text(X(i), h - 8, 'c-tick', fmt.dayMonth(p.date), i === 0 ? 'start' : 'middle')); } });
    s.push(V.text(endX, h - 8, 'c-tick', 'Quarter end', 'end'));
    s.push('</svg>');
    return s.join('');
  }

  // Revenue and profit for the last seven reported quarters, then this quarter's model (hatched)
  // range: { lo, hi } draws the last bar's likely range as a whisker; open: how many bars at the end are the model's
  function panelSvg(w, labels, vals, uid, title, range, open = 1) {
    const h = 170, n = vals.length;
    const vmax = Math.max(...vals.concat(range ? range.hi : 0).filter(v => v !== null && v !== undefined)) * 1.2;
    const f = V.frame(w, h, vmax, [4, 4, 22, 24]);
    const bw = f.iw / n, wid = Math.min(bw * 0.55, 40);
    const s = [V.open(w, h, `${title} by quarter: ` + labels.map((l, i) => `${l} ${vals[i] === null ? 'n/a' : '₹' + num(vals[i], 0) + ' crore'}`).join(', ')), `<defs>${V.hatch(uid)}</defs>`];
    s.push(`<line x1="${f.pl}" x2="${f.w - f.pr}" y1="${f.y(0).toFixed(1)}" y2="${f.y(0).toFixed(1)}" class="c-axis"/>`);
    vals.forEach((v, i) => {
      const cx = f.pl + bw * i + bw / 2, x0 = cx - wid / 2, proj = i >= n - open;
      if (v !== null && v !== undefined) {
        s.push(`<path d="${V.barPath(x0, f.y(v), f.y(0), wid, 3)}" ${proj ? `fill="url(#${uid})" class="c-proj"` : 'class="c-bar"'}><title>${esc(labels[i])}: ₹${num(v, 1)} Cr${proj ? ' (model)' : ''}</title></path>`);
        if (i === n - 1 && range) {
          const a = f.y(range.lo).toFixed(1), b = f.y(range.hi).toFixed(1), x = cx.toFixed(1), l = (cx - 6).toFixed(1), r = (cx + 6).toFixed(1);
          s.push(`<path d="M${x},${a}V${b}M${l},${a}H${r}M${l},${b}H${r}" class="c-whisk"><title>Likely range ₹${num(range.lo, 0)} to ${num(range.hi, 0)} Cr</title></path>`);
        }
        s.push(V.text(cx, (i === n - 1 && range ? f.y(range.hi) : f.y(v)) - 6, proj ? 'c-label' : 'c-label2', num(v, 0), 'middle'));
      } else {
        s.push(V.text(cx, f.y(0) - 6, 'c-label3', 'n/a', 'middle'));
      }
      s.push(V.text(cx, h - 6, 'c-tick', esc(labels[i]), 'middle'));
    });
    s.push('</svg>');
    return s.join('');
  }

  const QCARDS = {
    profit: { name: 'Profit', q: 'Will profit beat last quarter?', feed: 'data' },
    change: { name: 'Still to come', q: 'How much can still change?', feed: 'data' },
    model: { name: 'Model', q: 'How close has the model been?', feed: 'data' },
    year: { name: 'Year', q: 'Is the year ahead of brokers?', feed: 'val' },
  };
  const qpCards = MCX.ui.tabCards({ list: 'qpCards', panel: 'qpPanel', flow: 'qpFlow', prefix: 'qpTab-', ids: Object.keys(QCARDS), pick: id => { QS.sel = id; renderQCards(); renderQPanel(); } });
  const prevText = p => `${qn(p.prev.quarter)} ${p.prev.estimated ? `about ${cr0(p.prev.pat_cr)}, estimated` : cr0(p.prev.pat_cr)}`;
  const QCARD = {
    profit: p => [MCX.profit.ANSWER[p.key], `${cr0(p.pat)}, likely ₹${num(p.lo, 0)}–${num(p.hi, 0)} Cr`, prevText(p) + (p.ago ? `; a year ago ${cr0(p.ago.pat_cr)}` : '')],
    change: c => [CHANGE[c.key], c.key === 'DONE' ? `${cr0(c.booked)} F&amp;O revenue booked` : `₹${num(c.booked, 0)} of ₹${num(c.projected, 0)} Cr F&amp;O revenue booked`,
      c.key === 'DONE' ? 'Non-F&amp;O revenue and expenses are still estimates' : c.floor > 0 ? `${cr0(c.floor)} profit if nothing more came in` : `The projection needs ₹${num(c.pace, 2)} Cr a day`],
    model: m => [missPct(m.miss).replace(/^./, x => x.toUpperCase()) + ' off', `Average miss at this stage, ${m.a.n} quarters`, `Direction right ${m.a.ok} of ${m.a.of} ${stageName(m.a.point)}`],
    year: y => [yearAnswer(y), `₹${num(y.eps, 2)} a share in ${words(y.counted.length)} quarter${y.counted.length === 1 ? '' : 's'}`, `₹${num(y.mid, 2)} middle estimate for ${esc(y.fy)}`],
  };
  const renderQCards = () => qpCards.draw(QS.sel, id => {
    const Q = QCARDS[id], r = QS.r[id];
    return MCX.ui.card(Q, r && QCARD[id](r), QS.err.data || QS.err[Q.feed], QS.data && QS[Q.feed]);
  });

  // Every reported quarter
  function actualsHtml(d) {
    const allActs = (d.actuals || []).slice().reverse();
    return table(['Quarter', 'Revenue', 'Expenses', 'Profit after tax', 'Margin', 'F&amp;O revenue', 'Revenue vs a year before'],
      allActs.map((a, i) => {
        const ly = allActs[i + 4];
        const yoy = ly ? (a.revenue_cr / ly.revenue_cr - 1) * 100 : null;
        return [esc(a.quarter) + ` <span class="muted">${esc(a.label)}</span>`, num(a.revenue_cr, 0), num(a.expenses_cr, 0), `<strong>${num(a.pat_cr, 0)}</strong>`,
                `${num(a.pat_margin_pct, 1)}%`, a.fo_revenue_cr ? num(a.fo_revenue_cr, 0) : '—',
                yoy === null ? '<span class="muted">—</span>' : `<span class="${yoy >= 0 ? 'up' : 'down'}">${yoy >= 0 ? '▲' : '▼'} ${Math.abs(yoy).toFixed(0)}%</span>`];
      }));
  }
  // How each revenue basis has tracked reported profit
  function backtestHtml(bt) {
    const rows = bt.rows.map(r => [esc(r.quarter), num(r.fo_revenue_cr, 0), num(r.reported_revenue_cr, 0),
      `${num(r.non_fo_cr, 0)} <span class="muted">(${num(r.non_fo_cr / r.fo_revenue_cr * 100, 1)}%)</span>`, num(r.reported_pat_cr, 0),
      `${num(r.pat_fo_cr, 0)} <span class="muted">${sgn(r.miss_fo_cr, 0)}</span>`, `${num(r.pat_all_cr, 0)} <span class="muted">${sgn(r.miss_all_cr, 0)}</span>`]);
    rows.push({ cls: 'total', cells: ['Average miss', '', '', '', '', sgn(bt.miss_fo_avg_cr, 0), sgn(bt.miss_all_avg_cr, 0)] });
    const tbl = table(['Quarter', 'F&amp;O revenue', 'Reported revenue', 'Non-F&amp;O (share)', 'Reported PAT', 'F&amp;O-only model (miss)', 'Incl. non-F&amp;O model (miss)'], rows);
    const fo = missStory(bt.rows, 'miss_fo_cr'), al = missStory(bt.rows, 'miss_all_cr'), adj = adjusted({ backtest: bt, current_quarter: QS.r.v.cq, non_fo: QS.r.v.nf });
    let p = `F&amp;O-only came in below reported profit in ${fo.below === fo.n ? 'every quarter' : `${words(fo.below)} of ${words(fo.n)} quarters`}; including non-F&amp;O came in above it in ${words(al.above)} of ${words(al.n)}, `
      + `with an average miss of ₹${num(bt.abs_miss_all_avg_cr, 0)} Cr against ₹${num(bt.abs_miss_fo_avg_cr, 0)} Cr.`;
    if (adj) p += adj.close ? ` Adjusted for their average past misses, both point to about <strong>₹${num((adj.fo + adj.all) / 2, 0)} Cr</strong> for ${esc(QS.r.v.cq.quarter)} (₹${num(adj.fo, 0)} Cr and ₹${num(adj.all, 0)} Cr).`
                            : ` Adjusted for their average past misses they point to ₹${num(adj.fo, 0)} Cr and ₹${num(adj.all, 0)} Cr for ${esc(QS.r.v.cq.quarter)}.`;
    const ex = (bt.excluded || []).map(e => `${esc(e.quarter)} (${esc(e.reason)})`);
    return tbl + `<p class="note">${p}</p><div class="basis">${INFO}<span>Walk-forward: for each quarter, the expense model, profit model and non-F&amp;O share come only from earlier quarters. `
      + `Non-F&amp;O revenue is the gap between reported revenue and the sum of daily F&amp;O revenue.${ex.length ? ' Left out: ' + ex.join('; ') + '.' : ''}</span></div>`;
  }
  const pctOff = (v, base) => `${num(Math.abs(v), 0)}% ${v >= 0 ? 'above' : 'below'} ${base}`;
  // Evidence for one card: the whole panel as HTML; charts are drawn into it by drawQEv
  const QEV = {
    profit(p) {
      const { v } = QS.r;
      return `<h2>${QCARDS.profit.q}</h2><p class="sv-text">The model puts ${esc(p.quarter)} profit at <strong>₹${num(p.pat, 1)} Cr</strong>, most likely between ₹${num(p.lo, 0)} and ${num(p.hi, 0)} Cr. `
        + `That is ${pctOff(p.onPrev, p.prev.estimated ? `the ₹${num(p.prev.pat_cr, 0)} Cr estimated for ${esc(p.prev.quarter)}` : `${esc(p.prev.quarter)}’s ₹${num(p.prev.pat_cr, 0)} Cr`)}`
        + `${p.ago ? ` and ${pctOff(p.onAgo, `${esc(p.ago.quarter)}’s ₹${num(p.ago.pat_cr, 0)} Cr`)}` : ''}. The answer is yes or no only when the whole likely range is on one side of the quarter before.</p>`
        + `<div class="panels" id="qpPanels"></div><p class="note">${v.nf ? 'Reported figures' : 'F&amp;O revenue and reported profit'} for past quarters. Hatched: the model${v.waiting ? ', until the results are in' : ''}.</p>`
        + `<section class="sec" aria-labelledby="qpActTitle"><div class="sec-head"><div><h3 id="qpActTitle">Every reported quarter</h3><div class="sec-sub">₹ crore, consolidated, from MCX’s results</div></div></div>${actualsHtml(QS.data)}</section>`;
    },
    change(c) {
      const { v } = QS.r, { cq, nf, p } = v, em = QS.data.expense_model, pq = qn(p.prev.quarter), side = c.floor > p.prev.pat_cr ? 'still above' : 'short of';
      const text = c.key === 'DONE'
        ? `Trading is complete: F&amp;O revenue came to <strong>₹${num(c.booked, 1)} Cr</strong>. ${v.missing ? `${sessions(v.missing)} without a record ${v.missing === 1 ? 'is' : 'are'} estimated. `.replace(/^./, x => x.toUpperCase()) : ''}What is left to learn is non-F&amp;O revenue and expenses, which only the results will show.`
        : `₹${num(c.booked, 0)} Cr of F&amp;O revenue is booked, <strong>${num(c.share * 100, 0)}%</strong> of the ₹${num(c.projected, 0)} Cr projected.${c.floor > 0 ? ` If nothing more came in, profit would be about ₹${num(c.floor, 0)} Cr, ${side} ${pq}’s ₹${num(p.prev.pat_cr, 0)} Cr.` : ''}`;
      const m = (label, x, sub) => ({ cells: [label + (sub ? `<small>${sub}</small>` : ''), num(x, 1)] });
      const rows = [m('F&amp;O revenue booked', c.booked, `${cq.trading_days_elapsed} of ${cq.trading_days_total} sessions`)];
      if (c.key !== 'DONE' || v.missing) rows.push(m('F&amp;O revenue, projected', c.projected, `Likely ₹${num(cq.revenue_low_cr, 0)}–${num(cq.revenue_high_cr, 0)} Cr`));
      if (nf) rows.push(m('Non-F&amp;O revenue, estimated', nf.estimate_cr, `${num(nf.share * 100, 1)}% of F&amp;O${nf.fallback ? ', median of recent quarters' : ` as in ${esc(nf.share_from)}`}`), m('Total revenue', nf.revenue_projected_cr, `Likely ₹${num(nf.revenue_low_cr, 0)}–${num(nf.revenue_high_cr, 0)} Cr`));
      const src = nf || cq, seasonal = cq.seasonal_adj_cr;
      rows.push(m('Expenses', src.expenses_projected_cr, `₹${num(em.fixed_cr, 1)} Cr fixed + ${num(em.variable_pct, 1)}% of revenue${seasonal ? ` + ₹${seasonal} Cr (Q4)` : ''}`),
        { cls: 'total', cells: [`Profit after tax<small>Margin ${num(src.pat_margin_pct, 1)}%</small>`, num(src.pat_projected_cr, 1)] });
      return `<div class="sv-ev"><div><h2>${QCARDS.change.q}</h2><p class="sv-text">${text}</p><div class="chart-box" id="qpChart"></div>`
        + `<p class="note"><strong>Revenue build-up.</strong> Cumulative F&amp;O revenue, ₹ crore${nf ? ', with estimated non-F&amp;O revenue added at the end' : ''}. The grey bar is the likely range for the quarter, from past quarters’ misses at the same point.</p></div>`
        + `<div><h3>From revenue to profit</h3><p class="sec-sub">${esc(cq.quarter)}, ₹ crore</p>${MCX.ui.evTable(['', '₹ crore'], rows)}`
        + (c.key === 'DONE' ? '' : `<p class="note"><strong>What a different finish is worth.</strong> The projection needs about ₹${num(c.pace, 2)} Cr a day over the ${sessions(c.left)} left. Each ₹1 Cr a day more or less would move profit by about ₹${num(c.perDay, 1)} Cr.</p>`) + '</div></div>';
    },
    model(m) {
      const { v } = QS.r, bt = QS.data.backtest, cap = t => t.replace(/^./, x => x.toUpperCase()), ns = [Math.min, Math.max].map(f => f(...m.stages.map(s => s.n)));
      const read = m.a === m.b ? '' : ` That is read between its average misses ${stageName(m.a.point)} (${num(m.a.avg, 1)}%) and ${stageName(m.b.point)} (${num(m.b.avg, 1)}%).`;
      return `<div class="sv-ev"><div><h2>${QCARDS.model.q}</h2><p class="sv-text">At this stage of past quarters, the model’s profit was <strong>${missPct(m.miss)}</strong> away from what MCX reported, on average. ${v.q} is ${v.over ? 'complete' : `${num(v.cq.completion_pct, 0)}% through`}.${read}</p>`
        + `<p class="note"><strong>Small sample.</strong> ${ns[0] === ns[1] ? cap(words(ns[0])) : `${cap(words(ns[0]))} ${ns[1] - ns[0] === 1 ? 'or' : 'to'} ${words(ns[1])}`} quarters at each stage, all while volumes were rising. Each projection used only what was known on the day. Some quarters missed by more than the average: see the largest.</p></div>`
        + `<div><h3>By stage of the quarter</h3><p class="sec-sub">Projected against reported profit</p>`
        + MCX.ui.evTable(['Projection made', 'Average miss', 'Largest', 'Direction right'], m.stages.map(s => ({ cells: [cap(stageName(s.point)), `${num(s.avg, 1)}%`, `${num(s.max, 1)}%`, `${s.ok} of ${s.of}`] })))
        + '<p class="note">Direction: profit up or down on the quarter before.</p></div></div>'
        + (bt && bt.rows.length ? `<section class="sec" aria-labelledby="qpBtTitle"><div class="sec-head"><div><h3 id="qpBtTitle">How each basis has tracked reported profit <button type="button" class="info-btn" data-method="quarter" aria-label="How the quarter is projected" title="How the quarter is projected">${INFO}</button></h3>`
          + `<div class="sec-sub">₹ crore, at the end of each quarter, with all of its F&amp;O revenue known</div></div></div>${backtestHtml(bt)}</section>` : '');
    },
    year(y) {
      const x = (a, dp = 0) => `₹${num(a, dp)}`, full = y.counted.length === 4, q = y.toCome, each = q.length > 1 ? ' each' : '';
      const parts = y.counted.map(c => `${esc(c.quarter)} ${c.state} ${x(c.pat_cr, c.state === 'reported' ? 0 : 1)} Cr${c.basis === 'fo' ? ' (F&amp;O only)' : ''}`);
      const text = y.complete ? `${esc(y.fy)} is complete: <strong>${x(y.eps, 2)}</strong> a share.`
        : full ? `With ${listed(y.counted.filter(c => c.state !== 'reported').map(c => `${qn(c.quarter)} ${c.state}`))}, ${esc(y.fy)} profit comes to <strong>${x(y.eps, 2)}</strong> a share, against a middle estimate of ${x(y.mid, 2)}.`
        : `${cap1(words(y.counted.length))} quarter${y.counted.length === 1 ? '' : 's'} into ${esc(y.fy)}, profit comes to <strong>${x(y.eps, 2)}</strong> a share. At that average the year would reach ${x(y.pace, 1)}, against a middle estimate of ${x(y.mid, 2)}.`;
      const need = n => (n.total <= 0 ? 'Already reached' : `${x(n.per)} Cr${each}`), dates = y.est.map(e => e.date).filter(Boolean).sort();
      const after = (QS.data.actuals || []).filter(a => a.fy === y.fy && a.reported && dates.length && a.reported > dates[dates.length - 1]).map(a => qn(a.quarter));
      const rows = q.length ? [{ cells: [`To reach the middle estimate<small>${x(y.mid, 2)} a share</small>`, need(y.needMid)] }, { cells: [`To reach the highest<small>${x(y.top.eps, 2)}, ${esc(y.top.broker)}</small>`, need(y.needTop)] }] : [];
      if (rows.length && y.ago) rows.push({ cells: [`For comparison<small>${esc(y.ago.quarter)}, reported</small>`, `${x(y.ago.pat_cr)} Cr`] });
      const open = y.heading || y.counted.filter(c => c.state !== 'reported').pop();
      if (rows.length && open) rows.push({ cells: [`${y.heading ? 'Heading for' : 'For comparison'}<small>${esc(open.quarter)}, ${open.state}</small>`, `${x(open.pat_cr)} Cr`] });
      return `<div class="sv-ev"><div><h2>${QCARDS.year.q}</h2><p class="sv-text">${text}</p>`
        + `<div class="qtr-line"><span><strong>${x(y.pat, 1)} Cr</strong> <span class="muted">profit after tax in ${esc(y.fy)}${y.complete ? '' : ` so far, ${y.counted.length} of 4 quarters`}</span></span></div><p class="note">${parts.join(' · ')}. ${num(QS.data.fy_projection.diluted_shares_cr, 3)} Cr shares.</p>`
        + (rows.length ? `<h3>What ${listed(q)} ${q.length > 1 ? 'need' : 'needs'} to earn</h3>${MCX.ui.evTable(['', 'Profit after tax'], rows)}` : '')
        + (full ? '' : '<p class="note"><strong>Arithmetic, not a forecast.</strong> It spreads this year’s average quarter over four, without allowing for season or trend.</p>') + '</div>'
        + `<div><h3>Broker estimates for ${esc(y.fy)}</h3><p class="sec-sub">Profit a share, highest first</p>${MCX.ui.evTable(['Broker', 'Estimate', y.complete ? 'Result against it' : full ? 'This total against it' : 'This pace against it'], y.est.map(e => { const g = Math.round((y.pace / e.eps - 1) * 100);
          return { cells: [`${esc(e.broker)}${e.date ? `<small>${fmt.dayMonth(e.date)} ${e.date.slice(0, 4)}</small>` : ''}`, x(e.eps, 1), `${g > 0 ? '+' : g < 0 ? '−' : ''}${Math.abs(g)}%`] }; }))}`
        + (dates.length ? `<p class="note"><strong>Dated estimates.</strong> Published ${fmt.dayMonth(dates[0])} to ${fmt.dayMonth(dates[dates.length - 1])} ${dates[dates.length - 1].slice(0, 4)}${after.length ? `, before the ${listed(after)} results` : ''}, so brokers may have raised or cut them since. <a href="#/value/brokers">Broker targets</a></p>` : '') + '</div></div>';
    },
  };
  const cap1 = t => t[0].toUpperCase() + t.slice(1);
  function renderQPanel() {
    const id = QS.sel, Q = QCARDS[id], r = QS.r[id], ev = $('qpEv');
    $('qpPanel').setAttribute('aria-labelledby', 'qpTab-' + id);
    if (r) { ev.innerHTML = QEV[id](r); drawQEv(); return; }
    ev.innerHTML = `<h2>${Q.q}</h2><div id="qpEvFail"></div>`;
    const err = QS.err.data || QS.err[Q.feed];
    if (err) MCX.ui.fail($('qpEvFail'), QS.err.data ? 'the quarter' : 'the broker estimates', err, mountQuarter);
    else $('qpEvFail').innerHTML = `<p class="note">${QS.data && QS[Q.feed] ? 'There is not enough data for this yet.' : 'Loading…'}</p>`;
  }
  function drawQEv() {
    const { v } = QS.r, { cq, nf } = v, d = QS.data;
    if (QS.sel === 'change') { const box = $('qpChart'); box.innerHTML = buildupSvg(Math.round(box.clientWidth) || 800, { current_quarter: cq, non_fo: nf }, !!nf); }
    if (QS.sel !== 'profit') return;
    // Quarter by quarter: reported, then the model's (two of them while a finished quarter awaits results)
    const box = $('qpPanels'), acts = (d.actuals || []).slice(-7), model = [v].concat(d.awaiting && !v.waiting ? quarterView(d, false) : []).reverse(), src = m => m.nf || m.cq;
    const labels = acts.map(a => a.quarter).concat(model.map(m => m.cq.quarter)), all = !!nf;
    const rev = acts.map(a => (all ? a.revenue_cr : a.fo_revenue_cr)).concat(model.map(m => src(m).revenue_projected_cr)), pat = acts.map(a => a.pat_cr).concat(model.map(m => src(m).pat_projected_cr));
    const w = box.clientWidth < 700 ? box.clientWidth : Math.round((box.clientWidth - 48) / 2) || 500;
    box.innerHTML = `<div><div class="panel-title">${all ? 'Revenue' : 'F&amp;O transaction revenue'} <span class="muted">₹ crore</span></div>${panelSvg(w, labels, rev, 'qpr', all ? 'Revenue' : 'F&O revenue', null, model.length)}</div>`
      + `<div><div class="panel-title">Profit after tax <span class="muted">₹ crore</span></div>${panelSvg(w, labels, pat, 'qpp', 'Profit after tax', null, model.length)}</div>`;
  }
  function renderQuarter() {
    const d = QS.data, aw = d && d.awaiting;
    if (!aw) QS.running = false;
    const v = d && quarterView(d, QS.running), change = v && changeOf(d, v);
    QS.r = v ? { v, profit: v.p, change, model: modelOf(d, v), year: yearOf(d, ((QS.val && QS.val.house) || {}).analysts) } : {};
    $('qpWhich').hidden = !aw;
    if (aw) $('qpWhich').innerHTML = [[false, `${qn(aw.current_quarter.quarter)} · results due`], [true, `${qn(d.current_quarter.quarter)} · trading now`]]
      .map(([k, t]) => `<button type="button" data-running="${k}" aria-pressed="${k === QS.running}">${t}</button>`).join('');
    if (v) MCX.fresh.kicker($('qpKicker'), `${v.cq.quarter} · ${v.waiting ? 'trading complete' : `${v.cq.trading_days_elapsed} of ${v.cq.trading_days_total} sessions`}`, 'revenue', d.current_quarter.rows_through || v.cq.rows_through);
    else $('qpKicker').textContent = 'Quarter';
    const h = v && quarterHead(v, change);
    $('qpHead').textContent = h ? h.head : QS.err.data ? 'The quarter could not be loaded.' : d ? 'There is no projection for this quarter yet.' : 'Loading…';
    $('qpDeck').textContent = h ? h.deck : '';
    renderQCards(); renderQPanel();
    const lv = v ? quarterLevels(v, change, QS.r.year) : [];
    $('qpLevelsSec').hidden = !lv.length;
    $('qpLevels').innerHTML = MCX.ui.levels(lv);
  }

  // Two feeds: the quarter fills the page, the valuation's broker estimates one card
  function mountQuarter() {
    const part = (k, pr) => pr.then(d => { if (!d.success) throw new Error(d.error || 'No data'); QS[k] = d; }).catch(e => { QS[k] = null; QS.err[k] = e.message || String(e); }).then(renderQuarter);
    const fresh = QS.data && Date.now() - QS.at < 5 * 60 * 1000;
    QS.err = {};
    renderQuarter();          // what is known now; after Retry, “Loading…” at once
    return Promise.all([part('data', fresh ? Promise.resolve(QS.data) : MCX.getJSON('/api/quarterly').then(d => { QS.at = Date.now(); return d; })), part('val', fetchRanged(valUrl()))]);
  }
  // After a refresh: the button re-reads the quarter; the 2-minute poll only once this copy is older
  // than the daily views' 30 minutes (the quarter's figures move once a day, at the close).
  const quarterDue = info => !!QS.data && (info.manual || Date.now() - QS.at >= MCX.range.DAILY_TTL);
  function refreshQuarter(info) { if (quarterDue(info)) { QS.at = 0; mountQuarter(); } }

  $('qpWhich').addEventListener('click', e => {
    const b = e.target.closest('button[data-running]'), to = b && b.dataset.running === 'true';
    if (!b || to === QS.running) return;
    QS.running = to;
    renderQuarter();
    $('qpWhich').querySelector('[aria-pressed="true"]').focus();
  });
  onResize($('quarter'), () => QS.data && renderQuarter());

  // ════════════════════════════════════════════════════════════════════════
  //  Fair value
  // ════════════════════════════════════════════════════════════════════════
  const FV = { data: null, price: null, inp: null, calc: null };
  const valUrl = () => '/api/valuation?range=' + encodeURIComponent(rangeState.valChart || '60D');
  const SIGNALS = { DEEP_VALUE: ['strong-up', '▲▲', 'Deep value'], UNDERVALUED: ['up', '▲', 'Undervalued'], FAIR: ['', '', 'Fair'],
                    OVERVALUED: ['down', '▼', 'Overvalued'], STRETCHED: ['strong-down', '▼▼', 'Stretched'] };
  const sigPill = sig => { const m = SIGNALS[sig] || ['none', '', 'No data']; return `<span class="pill${m[0] ? ' pill--' + m[0] : ''}">${m[1] ? `<span aria-hidden="true">${m[1]}</span>` : ''}${m[2]}</span>`; };
  const pct = v => `${v >= 0 ? '+' : '−'}${num(Math.abs(v), 1)}%`;
  const rs = v => `₹${num(v, 0)}`;

  function currentPrice() {
    const live = MCX.store.get('price');
    const snap = FV.data && FV.data.snapshot;
    if (live && live.price) { const label = MCX.market.priceLabel(live); return { price: live.price, change: live.change_pct, label, live: /^live/.test(label) }; }
    return snap && snap.latest_price ? { price: snap.latest_price, change: null, label: `close ${fmt.dayMonth(snap.latest_price_date)}` } : null;
  }

  // The price board: a row per model, its range drawn on one scale. Bars run bear to bull, the tick is the
  // base, thin lines an outer range, the dashed line the price. Positions are percentages: no redraw on resize.
  function boardHtml(rows, price) {
    const k = boardScale(rows, price), at = v => `left:${k.pos(v).toFixed(2)}%`;
    const span = (a, b) => `left:${k.pos(a).toFixed(2)}%;width:${(k.pos(b) - k.pos(a)).toFixed(2)}%`;
    const grid = k.ticks.map(v => `<i class="pb-grid" style="${at(v)}"></i>`).join('');
    const axis = k.ticks.map(v => `<span style="${at(v)}">${num(v, 0)}</span>`).join('');
    const row = r => {
      const g = (r.base / price - 1) * 100;
      return `<tr class="pb-row pb-row--${r.group}"><th scope="row"><a href="#${r.to}">${esc(r.name)}</a>${r.edited ? ' <span class="pill pill--caution">your inputs</span>' : ''}<small>${r.sub}</small></th>`
        + `<td class="pb-track" aria-hidden="true"><div>${grid}${r.wlo ? `<i class="pb-whisk" style="${span(r.wlo, r.whi)}"></i>` : ''}<i class="pb-bar" style="${span(r.lo, r.hi)}"></i>`
        + `<i class="pb-base" style="${at(r.base)}"></i><i class="pb-price" style="${at(price)}"></i></div></td>`
        + `<td class="pb-lo" data-k="${r.ends ? 'Lowest' : 'Bear'}">${rs(r.lo)}</td><td class="pb-mid">${rs(r.base)}</td><td class="pb-hi" data-k="${r.ends ? 'Highest' : 'Bull'}">${rs(r.hi)}</td>`
        + `<td class="pb-gap"><span class="${g >= 0 ? 'up' : 'down'}">${pct(g)}</span></td></tr>`;
    };
    const group = (g, t) => {
      const list = rows.filter(r => r.group === g);
      return list.length ? `<tr class="pb-group"><th scope="rowgroup" colspan="6">${t}</th></tr>` + list.map(row).join('') : '';
    };
    return `<table class="v2-table pb"><thead><tr><th scope="col">Model</th><th class="pb-axis" aria-hidden="true"><div>${axis}<b style="${at(price)}">Price ${rs(price)}</b></div></th>`
      + '<th scope="col">Bear</th><th scope="col">Base</th><th scope="col">Bull</th><th scope="col">Base vs price</th></tr></thead><tbody>'
      + group('model', 'Valuations') + group('check', 'Cross-checks, not part of any model') + '</tbody></table>';
  }

  // The rows, from what each model last worked out (an edit in any section moves its row)
  function boardRows() {
    const v = FV.data, h = v.house, inp = FV.inp, t = FV.calc.today, pb = v.pe_bands, fv = v.snapshot.fair_value, reg = h.regression;
    const rows = [
      { group: 'model', to: '/value/house-model', name: 'House model', sub: `₹${num(inp.adr_fy28, 2)} Cr a day, ${inp.pe.bear} / ${inp.pe.base} / ${inp.pe.bull}× FY28 EPS, discounted to today`,
        lo: t.bear, base: t.base, hi: t.bull, edited: edited(h) },
      { group: 'model', to: '/value/data-driven', name: 'Data-driven', sub: `${num(pb.bear_pe, 1)} / ${num(pb.mean, 1)} / ${num(pb.bull_pe, 1)}×, its own P/E history, on run-rate EPS`,
        lo: fv.bear, base: fv.base, hi: fv.bull, dma: true },
      ...(MCX.tuskView ? MCX.tuskView.boardRows() : []),
    ];
    if (SC.built && SC.rev && SC.pe && SC.shares && SC.days) {
      const [a, b, c] = scenarioCases(SC.rev, SC.pe, SC.adj, scA());
      rows.push({ group: 'model', to: '/value/scenarios', name: 'Scenario', sub: `₹${num(SC.rev, 2)} Cr a day for a year at ${num(SC.pe, 1)}×; bear and bull move both`,
        lo: a.m.price, base: b.m.price, hi: c.m.price, edited: SC.edited });
      const f = ['bear', 'base', 'bull'].map(k => caseRow(SC.cases[k], SC.trend[27].days, SC.shares, SC.disc, SC.cmp).target), cs = SC.cases;
      rows.push({ group: 'model', to: '/value/scenarios', name: 'FY27 earnings cases', sub: `₹${num(cs.base.adr, 2)} Cr a day, ${cs.bear.pe} / ${cs.base.pe} / ${cs.bull.pe}× FY27 EPS, discounted ${num(SC.disc, 0)}%`,
        lo: f[0], base: f[1], hi: f[2], edited: SC.edited });
    }
    if (regressionCases(reg)) rows.push({ group: 'check', to: '/value/regression', name: 'Regression', sub: 'Price on 45-day revenue; bar ±1 SD, thin line 95%',
      lo: reg.bear, base: reg.base, hi: reg.bull, wlo: reg.low, whi: reg.high, dma: true });
    const b = FV.bands;
    if (b) rows.push({ group: 'check', to: '/signals/bands', name: 'ADR bands', sub: `As the band signals fit it, ${fmt.dayMonth(b.date)}; bar ±1 SD, thin line ±2`,
      lo: b.lo1, base: b.line, hi: b.hi1, wlo: b.lo2, whi: b.hi2, dma: true });
    const pvs = h.analysts.map(a => a.present_value);
    if (pvs.length) rows.push({ group: 'check', to: '/value/brokers', name: 'Broker targets', sub: `${pvs.length} brokers: lowest, average, highest; discounted ${Math.round(h.assumptions.hurdle * 100)}% a year`,
      lo: Math.min(...pvs), base: h.analyst_leg, hi: Math.max(...pvs), ends: true });
    return rows.filter(r => [r.lo, r.base, r.hi].every(x => typeof x === 'number' && isFinite(x)));
  }
  function renderBoard() {
    const cp = currentPrice();
    if (!cp || !FV.calc || !FV.data || !FV.data.house) return;
    const rows = boardRows(), l = boardLede(rows, cp.price, FV.data.snapshot.eps_chain.ma45_rev_cr);
    $('fvHead').textContent = l.head;
    $('fvDeck').textContent = l.deck;
    const box = $('fvBoard'), had = box.contains(document.activeElement) ? document.activeElement.getAttribute('href') : null;
    box.innerHTML = boardHtml(rows, cp.price);
    const again = had && box.querySelector(`a[href="${had}"]`);     // a redraw keeps the keyboard focus
    if (again) again.focus({ preventScroll: true });
  }

  // Price against the data-driven band over the chosen range
  function bandSvg(w, hist) {
    const pts = hist.filter(x => x.fair_base);
    if (pts.length < 2) return { svg: '' };
    const compact = w < 520, h = compact ? 220 : 280;
    const all = pts.flatMap(x => [x.fair_bear, x.fair_bull, x.price].filter(Boolean));
    const vmin = Math.floor(Math.min(...all) * 0.95 / 100) * 100, vmax = Math.ceil(Math.max(...all) * 1.03 / 100) * 100;
    const f = V.frame(w, h, vmax, [compact ? 44 : 56, compact ? 8 : 140, 12, 30], vmin);
    const X = i => f.pl + f.iw * i / (pts.length - 1);
    const s = [V.open(w, h, `Share price against the data-driven fair value band, ${pts.length} sessions`)];
    s.push(V.grid(f, V.niceTicks(vmax, compact ? 3 : 4, vmin), v => `₹${num(v, 0)}`));
    const up = pts.map((p, i) => `${X(i).toFixed(1)},${f.y(p.fair_bull).toFixed(1)}`), dn = pts.map((p, i) => `${X(i).toFixed(1)},${f.y(p.fair_bear).toFixed(1)}`).reverse();
    s.push(`<path d="M${up.join('L')}L${dn.join('L')}Z" class="c-band"/>`);
    s.push(`<path d="M${pts.map((p, i) => `${X(i).toFixed(1)},${f.y(p.fair_base).toFixed(1)}`).join('L')}" class="c-typical"/>`);
    const pp = pts.map((p, i) => (p.price ? `${X(i).toFixed(1)},${f.y(p.price).toFixed(1)}` : null)).filter(Boolean);
    if (pp.length > 1) s.push(`<path d="M${pp.join('L')}" class="c-line"/>`);
    if (!compact) {
      const L = pts[pts.length - 1];
      V.spread([L.price ? { y: f.y(L.price) + 4, s: `Price ₹${num(L.price, 0)}`, cls: 'c-label' } : null,
                { y: f.y(L.fair_base) + 4, s: `Base ₹${num(L.fair_base, 0)}`, cls: 'c-label2' },
                { y: f.y(L.fair_bull) + 4, s: `Bull ₹${num(L.fair_bull, 0)}`, cls: 'c-label3' },
                { y: f.y(L.fair_bear) + 4, s: `Bear ₹${num(L.fair_bear, 0)}`, cls: 'c-label3' }].filter(Boolean), 14, f.pt + 4, f.h - f.pb)
        .forEach(it => s.push(V.text(f.w - f.pr + 12, it.y, it.cls, it.s)));
    }
    s.push(V.text(f.pl, h - 8, 'c-tick', fmt.dayMonth(pts[0].date)) + V.text(f.w - f.pr, h - 8, 'c-tick', fmt.dayMonth(pts[pts.length - 1].date), 'end'));
    s.push('</svg>');
    const xs = pts.map((_, i) => X(i));
    const tip = i => `<strong>${fmt.day(pts[i].date)}</strong><br>Price ${pts[i].price ? '₹' + num(pts[i].price, 0) : '—'}<br><span class="c-tip-sub">Base ₹${num(pts[i].fair_base, 0)} · bear ₹${num(pts[i].fair_bear, 0)} · bull ₹${num(pts[i].fair_bull, 0)}</span>`;
    return { svg: s.join(''), f, xs, tip };
  }

  function chain(steps) {
    return '<ol class="chain">' + steps.map(([k, v, note], i) => `<li${i === steps.length - 1 ? ' class="last"' : ''}><span><span class="chain-k">${k}</span>${note ? `<span class="chain-n">${note}</span>` : ''}</span><span class="chain-v">${v}</span></li>`).join('') + '</ol>';
  }

  // ── House inputs: start from the backend's house values; edits stay in this browser ──
  const HI_KEY = 'mcx.house.inputs';
  const clone = o => JSON.parse(JSON.stringify(o));
  function houseInputs(h) {
    const base = h.inputs;
    try {
      const saved = JSON.parse(MCX.storage.get(HI_KEY, 'null'));
      // Edits made against older house values are dropped, so a house update is never masked
      if (saved && JSON.stringify(saved.base) === JSON.stringify(base)) return saved.edits;
    } catch (e) { /* unreadable: start from the house values */ }
    return clone(base);
  }
  const edited = h => JSON.stringify(FV.inp) !== JSON.stringify(h.inputs);
  function saveInputs(h) {
    MCX.storage.set(HI_KEY, edited(h) ? JSON.stringify({ base: h.inputs, edits: FV.inp }) : 'null');
  }
  // [key, label, unit, scale (shown = stored × scale), step, decimals]
  const FIELDS = [
    ['adr_fy28', 'Revenue per day, FY28', '₹ Cr', 1, 0.25, 2],
    ['days_fy28', 'Trading days, FY28', 'days', 1, 1, 0],
    ['non_fo_fy26', 'Non-F&amp;O revenue, FY26', '₹ Cr', 1, 1, 2],
    ['other_income_fy26', 'Other income, FY26', '₹ Cr', 1, 1, 2],
    ['growth_fy27', 'Growth into FY27', '%', 100, 1, 1],
    ['growth_fy28', 'Growth into FY28', '%', 100, 1, 1],
    ['margin', 'PAT margin, of total revenue', '%', 100, 0.5, 1],
    ['pe.bear', 'P/E, bear', '×', 1, 1, 1], ['pe.base', 'P/E, base', '×', 1, 1, 1], ['pe.bull', 'P/E, bull', '×', 1, 1, 1],
    ['disc_fy28', 'Discount, FY28 to FY27', '%', 100, 0.5, 1],
    ['disc_today', 'Discount, FY27 to today', '%', 100, 0.5, 2],
  ];
  const getK = (o, k) => k.split('.').reduce((a, p) => a[p], o);
  const setK = (o, k, v) => { const ps = k.split('.'); ps.slice(0, -1).reduce((a, p) => a[p], o)[ps[ps.length - 1]] = v; };
  const fieldVal = (k, sc, dp) => +(getK(FV.inp, k) * sc).toFixed(dp);

  function renderInputs(h) {
    const form = $('fvInputs');
    const row = ([k, lab, unit, sc, step, dp]) => `<label class="hin"><span>${lab}</span><span class="hin-box">`
      + `<input type="number" inputmode="decimal" step="${step}" min="0" data-k="${k}" data-sc="${sc}" data-dp="${dp}" value="${fieldVal(k, sc, dp)}">`
      + `<small>${unit}</small></span></label>`;
    form.innerHTML = `<fieldset><legend>FY28 earnings</legend>${FIELDS.slice(0, 7).map(row).join('')}</fieldset>`
      + `<fieldset><legend>Multiples</legend>${FIELDS.slice(7, 10).map(row).join('')}</fieldset>`
      + `<fieldset><legend>Discounting</legend>${row(FIELDS[10])}`
      + '<div class="hin hin--method"><span id="fvMethodLab">Second step</span><span class="seg" role="group" aria-labelledby="fvMethodLab">'
      + '<button type="button" data-method="fixed">Fixed</button><button type="button" data-method="prorata">Pro-rata to 31 Mar</button></span></div>'
      + `${row(FIELDS[11])}<p class="hin-note" id="fvMethodNote"></p></fieldset>`
      + '<div class="hin-foot"><button type="button" class="more-btn" id="fvReset">Reset to house inputs</button><span id="fvEditNote"></span></div>';
    syncInputs(h);
  }
  function syncInputs(h) {
    const c = FV.calc, pro = FV.inp.method === 'prorata';
    document.querySelectorAll('#fvInputs [data-method]').forEach(b => b.setAttribute('aria-pressed', String(b.dataset.method === FV.inp.method)));
    const d2 = document.querySelector('#fvInputs input[data-k="disc_today"]');
    d2.disabled = pro;
    if (pro) d2.value = +(c.prorata * 100).toFixed(2);
    $('fvMethodNote').textContent = pro
      ? `${num(FV.inp.disc_fy28 * 100, 1)}% × ${c.daysLeft} days left to 31 Mar 2027 ÷ 365 = ${num(c.prorata * 100, 2)}%. It falls to zero by 31 March.`
      : `A fixed step, as in the Tusk sheet. Pro-rata would be ${num(c.prorata * 100, 2)}% today (${c.daysLeft} days to 31 Mar 2027).`;
    const ed = edited(h);
    $('fvEditNote').textContent = ed ? 'Your edits, kept in this browser only.' : 'The house inputs.';
    $('fvReset').disabled = !ed;
    $('fvHouseEdited').innerHTML = ed ? '<span class="pill pill--caution"><span aria-hidden="true">!</span>Edited inputs</span>' : '';
  }
  function onInput(e) {
    const el = e.target.closest('input[data-k]');
    if (!el) return;
    const v = parseFloat(el.value), sc = +el.dataset.sc;
    const ok = isFinite(v) && v >= 0 && !(el.dataset.k === 'days_fy28' && v < 1) && !(el.dataset.k.startsWith('pe.') && v <= 0);
    el.setAttribute('aria-invalid', String(!ok));
    if (!ok) return;
    setK(FV.inp, el.dataset.k, v / sc);
    saveInputs(FV.data.house);
    renderHouse();
  }

  function renderFairValue() {
    const v = FV.data;
    if (!v) return;
    const c0 = v.snapshot && v.snapshot.eps_chain, md = $('mdRunRate');      // the method note, from the live constants
    if (c0 && md) md.textContent = `run-rate EPS = (45-day revenue per day × ${c0.trading_days} + ₹${num(c0.non_fo_rev_cr, 1)} Cr) × ${num(c0.pat_margin * 100, 1)}% ÷ shares\nfair value   = run-rate EPS × median P/E of the last 252 days`;
    const h = v.house;
    if (!h) {
      if (v.house_error) console.warn('House model:', v.house_error);
      MCX.ui.error($('fvStats'), 'The house model is not available right now. Try again in a minute.', mountFairValue);
      return;
    }
    if (!FV.inp) { FV.inp = houseInputs(h); FV.calc = houseCalc(FV.inp, h.shares_cr, MCX.market.ist().iso); renderInputs(h); }
    renderHouse();
    renderBand();
  }

  // The regression cross-check as bear / base / bull (rc: regressionCases), with its 95% band in the basis
  function renderRegression(reg, rc, adr, price) {
    const box = $('fvReg'), basis = $('fvRegBasis');
    if (!reg || !rc) {
      box.innerHTML = `<p class="muted">${!reg ? 'No regression today: it needs at least 20 sessions and a line above zero.' : 'Bear, base and bull appear with the next valuation refresh.'}</p>`;
      basis.innerHTML = '';
      return;
    }
    const three = f => rc.map(f), same = x => three(() => x);
    box.innerHTML = table(['<span class="sr-only">Line</span>', 'Bear', 'Base', 'Bull'], [
      ['Revenue per day<small>45-day average</small>', ...same(`₹${num(adr, 2)} Cr`)],
      [`On the line<small>price ≈ ${num(reg.a, 0)} + ${num(reg.b, 1)} × ADR</small>`, ...same(rs(reg.base))],
      [`One SD of the miss<small>${num(reg.sd_pct, 1)}% in log terms</small>`, ...three(c => (c.k === 'base' ? '—' : pct(c.fromLine)))],
      { cls: 'total', cells: ['Value today', ...three(c => rs(c.value))] },
      ['Against the price', ...three(c => (c.vsPrice === null ? '—' : `<span class="${c.vsPrice >= 0 ? 'up' : 'down'}">${pct(c.vsPrice)}</span>`))],
    ], 'house-sheet');
    const within = typeof reg.within_1sd_pct === 'number' ? `: the price was that close to the line on ${num(reg.within_1sd_pct, 0)}% of the ${reg.n} sessions fitted` : '';
    basis.innerHTML = INFO + `<span>Bear and bull sit one standard deviation of the line’s percent miss (${num(reg.sd_pct, 1)}%) below and above it${within}. `
      + `The thin line on the price board is the 95% band, ₹${num(reg.low, 0)}–${num(reg.high, 0)}. Refitted on ${reg.n} sessions since ${fmt.dayMonth(reg.since)} ${reg.since.slice(0, 4)}${reg.r_squared ? `, R² ${num(reg.r_squared, 2)}` : ''}. The band is in percent because MCX’s rupee misses grow with the price. `
      + 'A cross-check only: it is not part of the house view.</span>';
  }

  // Everything that depends on the house inputs or the price
  function renderHouse() {
    const v = FV.data, h = v.house, snap = v.snapshot, c = snap.eps_chain, pb = v.pe_bands, fv = snap.fair_value;
    const cp = currentPrice();
    if (!cp) { MCX.ui.error($('fvStats'), 'The share price has not loaded yet. Try again in a minute.', mountFairValue); return; }
    const inp = FV.inp, price = cp.price, pe = pb.mean;
    const hc = FV.calc = houseCalc(inp, h.shares_cr, MCX.market.ist().iso), t = hc.today;
    syncInputs(h);
    const l = fvLede(price, t, inp, v);
    const dataTo = (v.data_quality || {}).latest_valuation_date;
    const lede = (id, kicker, head, deck) => {
      MCX.fresh.kicker($(id + 'Kicker'), `${kicker} · price ${cp.label}`, 'valuation', dataTo);
      $(id + 'Head').textContent = head; $(id + 'Deck').textContent = deck;
    };
    MCX.fresh.kicker($('fvKicker'), `Valuation · price ${cp.label}`, 'valuation', dataTo);
    // The Tusk model (ExchangesDash's Valuation Model): its own inputs panel; an edit there redraws this
    if (MCX.tuskView) MCX.tuskView.render(v.tusk, v.tusk ? v.tusk.shares_cr : h.shares_cr, price, renderHouse);
    const tk = MCX.tuskView ? MCX.tuskView.base() : null;
    const implied = revenuePricedIn(price, pe, c), be = breakevenAdr(price, inp, h.shares_cr, hc);
    const hs = HOUSE_STATE[l.state], ma = c.ma45_rev_cr;
    $('fvStats').innerHTML =
      stat('Share price', `₹${num(price, 0)}`, `${cp.change !== null && cp.change !== undefined ? `<span class="${cp.change >= 0 ? 'up' : 'down'}">${cp.change >= 0 ? '▲' : '▼'} ${num(Math.abs(cp.change), 2)}%</span> ${cp.live ? 'today' : 'on the day'} · ` : ''}NSE, ${esc(cp.label)}`, true)
      + stat('Revenue the price needs, data-driven', `₹${num(implied, 2)}<small>Cr/day</small>`, `at ${num(pe, 1)}× run-rate earnings`)
      + stat('Revenue the price needs, house model', `₹${num(be, 2)}<small>Cr/day</small>`, `in FY28, against the model’s ₹${num(inp.adr_fy28, 2)} Cr`)
      + stat('Revenue now', `₹${num(ma, 2)}<small>Cr/day</small>`, 'average of the last 45 sessions');
    renderBoard();

    // The sections' own headlines
    lede('hm', 'House model', l.head, l.deck);
    $('hmState').innerHTML = `<span class="pill${hs[0] ? ' pill--' + hs[0] : ''}">${hs[1]}</span>`;
    lede('dd', 'Data-driven', valueHead('The data-driven view puts MCX', fv.base, price),
      `That is ${num(pe, 1)}×, the median of the stock’s own P/E, on run-rate earnings of ₹${num(c.eps, 2)} a share. The range is ₹${num(fv.bear, 0)} to ₹${num(fv.bull, 0)}.`);
    $('ddState').innerHTML = sigPill(ddSignal(price, fv));
    if (tk) lede('tk', 'Tusk model', valueHead('The Tusk model puts MCX', tk.base, price), `ExchangesDash’s blend of three methods at the 45-day average. The range is ₹${num(tk.bear, 0)} to ₹${num(tk.bull, 0)}.`);
    else $('tkHead').textContent = 'The Tusk model is not available right now.';

    const reg = h.regression, pvs = h.analysts.map(a => a.present_value), rc = regressionCases(reg, price);
    if (rc) lede('rg', 'Regression', valueHead('The regression line puts MCX', reg.base, price), 'A cross-check, not part of any model: where the share price has usually been for this much revenue a day.');
    else $('rgHead').textContent = 'No regression is available today.';
    if (pvs.length) lede('bk', 'Broker targets', valueHead(`On average, ${words(pvs.length)} brokers’ targets, discounted to today, put MCX`, h.analyst_leg, price),
      `Each is discounted at ${Math.round(h.assumptions.hurdle * 100)}% from its 12-month target date; they range from ₹${num(Math.min(...pvs), 0)} to ₹${num(Math.max(...pvs), 0)}. A cross-check, not part of any model.`);
    renderRegression(reg, rc, h.adr_cr, price);
    $('fvBrBasis').innerHTML = INFO + `<span>The house leg uses the Tusk workbook’s targets (reports of ${esc([...new Set(h.analysts.map(a => fmt.dayMonth(a.report_date).split(' ')[1]))].join(' and '))} 2026).</span>`;

    // The sheet
    const three = f => ['bear', 'base', 'bull'].map(f);
    const same = x => three(() => x);
    const grow = `FY26 ₹${num(inp.non_fo_fy26, 0)} Cr, +${num(inp.growth_fy27 * 100, 0)}% then +${num(inp.growth_fy28 * 100, 0)}%`;
    const sheetRows = [
      ['Revenue per day, FY28', same(`₹${num(inp.adr_fy28, 2)}`)],
      ['Trading days', same(num(inp.days_fy28))],
      ['Operating revenue (F&amp;O)', same(num(hc.op, 0))],
      [`Other operating revenue<small>${grow}</small>`, same(num(hc.nonFo, 0))],
      [`Other income<small>FY26 ₹${num(inp.other_income_fy26, 0)} Cr, same growth</small>`, same(num(hc.other, 0))],
      ['Total revenue', same(num(hc.total, 0)), 'sub'],
      [`PAT<small>${num(inp.margin * 100, 1)}% of total revenue</small>`, same(num(hc.pat, 0))],
      [`EPS<small>÷ ${num(h.shares_cr, 3)} Cr shares</small>`, same(`₹${num(hc.eps, 2)}`)],
      ['P/E', three(k => `${num(inp.pe[k], 1)}×`)],
      ['Target price, FY28', three(k => `₹${num(hc.fy28[k], 0)}`), 'sub'],
      ['Discount to FY27', same(`${num(inp.disc_fy28 * 100, 1)}%`)],
      ['Target price, FY27', three(k => `₹${num(hc.fy27[k], 0)}`)],
      [`Discount to today<small>${inp.method === 'prorata' ? `pro-rata, ${hc.daysLeft} days to 31 Mar 2027` : 'fixed'}</small>`, same(`${num(hc.step2 * 100, 2)}%`)],
      ['Target price today', three(k => `₹${num(t[k], 0)}`), 'total'],
      ['Against the price', three(k => `<span class="${t[k] >= price ? 'up' : 'down'}">${pct((t[k] / price - 1) * 100)}</span>`)],
    ];
    $('fvSheet').innerHTML = `<div class="table-scroll"><table class="v2-table house-sheet"><thead><tr><th scope="col">Based on the latest trend, FY28</th>`
      + three(k => `<th scope="col">${k[0].toUpperCase() + k.slice(1)}</th>`).join('') + '</tr></thead><tbody>'
      + sheetRows.map(([lab, cells, cls]) => `<tr${cls ? ` class="${cls}"` : ''}><td>${lab}</td>${cells.map(x => `<td>${x}</td>`).join('')}</tr>`).join('')
      + '</tbody></table></div>';
    $('fvSheetBasis').innerHTML = INFO + `<span>From the Tusk sheet “Based on latest trend, FY2028”, with the FY28 calendar of ${h.assumptions.days.FY28} trading days. `
      + 'The margin is applied to total revenue including other income, which is how the sheet’s figures are computed. The target is P/E on FY28 earnings, brought back to FY27 and then to today.</span>';

    $('fvDdChain').innerHTML = chain([
      ['Run-rate EPS', `₹${num(c.eps, 2)}`, `ADR ₹${num(c.ma45_rev_cr, 2)} Cr × ${c.trading_days} days + non-F&amp;O ₹${num(c.non_fo_rev_cr, 1)} Cr, × ${num(c.pat_margin * 100, 1)}%, ÷ ${num(c.diluted_shares_cr, 3)} Cr shares`],
      ['Multiple', `${num(pe, 1)}×`, `Median of the stock’s own P/E on run-rate EPS; band ±1 SD = ${num(pb.bear_pe, 1)}–${num(pb.bull_pe, 1)}×`],
      ['Fair value today', `₹${num(fv.base, 0)}`, `Range ₹${num(fv.bear, 0)} – ${num(fv.bull, 0)} · no discounting: a spot multiple on current earnings`],
      ['Revenue priced in', `₹${num(implied, 2)} Cr/day`, `What today’s price needs at ${num(pe, 1)}×; each ₹1 Cr a day is worth about ₹${num(c.trading_days * c.pat_margin / c.diluted_shares_cr * pe, 0)} a share`],
    ]);

    $('fvWhy').innerHTML = table(['<span class="sr-only">Measure</span>', 'Tusk house', 'Data-driven'], [
      ['Revenue per day', `₹${num(inp.adr_fy28, 2)} Cr in FY28`, `₹${num(c.ma45_rev_cr, 2)} Cr, the 45-day average`],
      ['Earnings used', `FY28 EPS ₹${num(hc.eps, 2)}`, `Run-rate EPS ₹${num(c.eps, 2)}`],
      ['Multiple', `${inp.pe.bear} / ${inp.pe.base} / ${inp.pe.bull}×`, `${num(pe, 1)}×, median of own history`],
      ['Discounting', `${num(inp.disc_fy28 * 100, 1)}% to FY27, then ${num(hc.step2 * 100, 2)}% to today`, 'Not applied'],
      { cls: 'total', cells: ['Base value', `₹${num(t.base, 0)}`, `₹${num(fv.base, 0)}`] },
    ]);
    $('fvWhyBasis').innerHTML = INFO + `<span>The house earnings are ${num(Math.abs(hc.eps / c.eps - 1) * 100, 0)}% ${hc.eps >= c.eps ? 'above' : 'below'} run-rate: a higher revenue per day, other income counted, and a full FY28.</span>`;

    // What moves the house number: revenue per day × multiple
    const adrs = [-2, -1, 0, 1, 2].map(d => inp.adr_fy28 + d).filter(x => x > 0);
    $('fvSens').innerHTML = table(['Revenue per day, FY28', `Bear ${inp.pe.bear}×`, `Base ${inp.pe.base}×`, `Bull ${inp.pe.bull}×`], adrs.map(a => {
      const r = houseCalc(Object.assign({}, inp, { adr_fy28: a }), h.shares_cr, MCX.market.ist().iso).today;
      const cur = Math.abs(a - inp.adr_fy28) < 1e-9;
      return { cls: cur ? 'total' : '', cells: [`₹${num(a, 2)} Cr${cur ? ' <span class="muted">house</span>' : ''}`, ...three(k => `₹${num(r[k], 0)}`)] };
    }));
    $('fvSensBasis').innerHTML = INFO + `<span>Today’s price equals the house base case at ₹${num(be, 2)} Cr a day in FY28, against the house’s ₹${num(inp.adr_fy28, 2)} Cr and the last 45 days’ ₹${num(c.ma45_rev_cr, 2)} Cr. `
      + `For comparison, the ${h.street.brokers} brokers average ${num(h.street.pe, 0)}× on FY28E EPS of ₹${num(h.street.eps28, 1)}.</span>`;

    $('fvBrokers').innerHTML = brokerTable(v.analyst_targets || [], h.analysts);
  }

  // Every broker note (/api/valuation's analyst_targets, ExchangesDash's list): notes over 90 days old
  // are flagged; the house leg (worth today, FY28E EPS) only for the six in the house model
  function brokerTable(list, house) {
    const hb = {};
    house.forEach(a => { hb[a.broker] = a; });
    const notes = list.length ? list : house.map(a => ({ broker: a.broker, date: a.report_date, rating: a.rating, target_price: a.target, methodology: '' }));
    return table(['Broker', 'Note', 'Rating', 'Target', 'Method', 'Worth today', 'In the house leg'], notes.map(a => {
      const x = hb[a.broker];
      return [esc(a.broker), fmt.dayMonth(a.date) + ' ' + a.date.slice(0, 4) + (a.stale ? ' <span class="pill pill--caution">over 90 days</span>' : ''), esc(a.rating),
        `₹${num(a.target_price, 0)}`, `<small>${esc(a.methodology || '')}</small>`, x ? `₹${num(x.present_value, 0)}` : '—', x ? 'yes' : '<span class="muted">no FY28E EPS</span>'];
    }));
  }

  function renderBand() {
    const v = FV.data, box = $('fvBand');
    if (!v || !box.clientWidth) return;                    // drawn when its section is open
    const c = bandSvg(Math.round(box.clientWidth) || 900, v.history || []);
    box.innerHTML = c.svg;
    if (c.f) V.hover(box, c.f, c.xs, c.tip);
  }

  function mountFairValue() {
    fetchRanged(valUrl()).then(d => {
      if (!d.success) throw new Error(d.error || 'No data');
      FV.data = d;
      if (d.scenario_defaults) fillScenarioInputs(d, QS.data);
      renderFairValue();
    }).catch(e => {
      ['hm', 'dd', 'tk', 'rg', 'bk'].forEach(k => { $(k + 'Head').textContent = 'Not loaded.'; });
      MCX.ui.failPage('fv', { title: 'Valuation', box: $('fvStats'), what: 'the valuations', err: e, retry: mountFairValue });
    });
    // MCX's own row from the ADR bands; the board stands without it (the shortest range: only today is read)
    fetchRanged('/api/models?view=bands&range=30D').then(d => {
      const m = d.success && (d.stocks || []).find(x => x.name === 'MCX' && x.available && x.today && x.fit_ok !== false);
      FV.bands = m ? m.today : null;
      renderBoard();
    }).catch(e => console.warn('ADR bands on the price board:', e));
    MCX.poll.kick('cmp');
  }
  MCX.store.on('price', () => { if (FV.data && MCX.router.showing('val-fv')) renderFairValue(); });
  $('fvInputs').addEventListener('input', onInput);
  $('fvInputs').addEventListener('submit', e => e.preventDefault());
  $('fvInputs').addEventListener('click', e => {
    const m = e.target.closest('[data-method]'), r = e.target.closest('#fvReset');
    if (m && FV.inp && m.dataset.method !== FV.inp.method) { FV.inp.method = m.dataset.method; saveInputs(FV.data.house); renderHouse(); }
    if (r && FV.data) {
      FV.inp = clone(FV.data.house.inputs); saveInputs(FV.data.house);
      FV.calc = houseCalc(FV.inp, FV.data.house.shares_cr, MCX.market.ist().iso); renderInputs(FV.data.house); renderHouse();
    }
  });
  makeRangeToggle({ key: 'valChart', containerId: 'fvBandRange', ranges: ['30D', '60D', 'Q', '1Y', '2Y', 'Max'], defaultRange: '60D', labelIds: ['fvBandRangeLabel'],
                    onChange: () => fetchRanged(valUrl()).then(d => { if (d.success) { FV.data = d; renderBand(); } }) });
  onResize($('fairvalue'), () => FV.data && renderFairValue());

  // ════════════════════════════════════════════════════════════════════════
  //  Scenarios
  // ════════════════════════════════════════════════════════════════════════
  // Every starting input comes from the backend: /api/valuation's scenario_defaults (lib/mcx_config.py
  // SCENARIO_DEFAULTS), its live shares and sessions, and the price. This file keeps no numbers of its
  // own (scripts/test_value_js.js checks). Revenue per day starts at today's projection, else the 45-day ADR.
  const SC = { rev: null, pe: null, opex: null, other: null, tax: null, shares: null, days: null, cmp: null,
               adj: null, trend: null, cases: null, disc: null, touched: new Set(), edited: false, ready: false, built: false };
  const ASSUMP = [['opex', 'Operating costs, a year', '₹ Cr', 10], ['other', 'Other income, a year', '₹ Cr', 10], ['tax', 'Tax rate', '%', 0.1],
                  ['shares', 'Diluted shares', 'Cr', 0.001], ['days', 'Trading days in the year', 'days', 1], ['cmp', 'Share price', '₹', 1]];
  const inputBox = (attrs, val, unit, step, label) => `<span class="hin-box"><input type="number" inputmode="decimal" step="${step}" ${attrs} value="${val ?? ''}" aria-label="${esc(label)}"><small>${unit}</small></span>`;
  const cellInput = (attrs, val, step, label) => `<input type="number" inputmode="decimal" class="cell-input" step="${step}" ${attrs} value="${val}" aria-label="${esc(label)}">`;
  const scA = () => ({ days: SC.days, opex: SC.opex, other: SC.other, tax: SC.tax, shares: SC.shares });

  // Built once, when the defaults arrive, so typing never loses focus; outputs update in place
  function buildScenarios() {
    SC.built = true;
    $('scAssumpForm').innerHTML = ASSUMP.map(([k, lab, unit, step]) => `<label class="hin"><span>${lab}</span>${inputBox(`data-sc="${k}"`, SC[k], unit, step, lab)}</label>`).join('');
    $('scAdjust').innerHTML = `<span>Bear: revenue ${cellInput('data-adj="bearRev"', SC.adj.bearRev, 1, 'Bear case: change in revenue per day, %')}% and P/E ${cellInput('data-adj="bearPe"', SC.adj.bearPe, 1, 'Bear case: change in P/E, %')}%</span>`
      + `<span>Bull: revenue ${cellInput('data-adj="bullRev"', SC.adj.bullRev, 1, 'Bull case: change in revenue per day, %')}% and P/E ${cellInput('data-adj="bullPe"', SC.adj.bullPe, 1, 'Bull case: change in P/E, %')}%</span>`;
    const yrs = ['26', '27', '28'];
    const tRow = (lab, k, step) => `<tr><td>${lab}</td>${yrs.map(y => `<td>${cellInput(`data-pt="${k}" data-yr="${y}"`, SC.trend[y][k], step, `FY${y} ${lab}`)}</td>`).join('')}</tr>`;
    const tOut = (lab, k, cls) => `<tr${cls ? ` class="${cls}"` : ''}><td>${lab}</td>${yrs.map(y => `<td data-pt-out="${k}" data-yr="${y}">—</td>`).join('')}</tr>`;
    $('patTrend').innerHTML = `<div class="table-scroll"><table class="v2-table house-sheet sc-table"><caption>Based on the latest trend</caption><thead><tr><th scope="col"><span class="sr-only">Line</span></th>${yrs.map(y => `<th scope="col">FY${y}</th>`).join('')}</tr></thead><tbody>`
      + tRow('Revenue per day, ₹ Cr', 'adr', 0.1) + tRow('Trading days', 'days', 1) + tOut('Operating revenue', 'op') + tRow('Other revenue, ₹ Cr', 'other', 1)
      + tOut('Total revenue', 'tot', 'sub') + tRow('PAT margin, %', 'margin', 0.1) + tOut('PAT', 'pat') + tOut('EPS', 'eps') + tRow('P/E', 'pe', 0.5) + tOut('Price target', 'px', 'total')
      + '</tbody></table></div>';
    const cs = ['bear', 'base', 'bull'];
    const cRow = (lab, k, step) => `<tr><td>${lab}</td>${cs.map(c => `<td>${cellInput(`data-ps="${k}" data-case="${c}"`, SC.cases[c][k], step, `${c} case ${lab}`)}</td>`).join('')}</tr>`;
    const cOut = (lab, k, cls) => `<tr${cls ? ` class="${cls}"` : ''}><td>${lab}</td>${cs.map(c => `<td data-ps-out="${k}" data-case="${c}">—</td>`).join('')}</tr>`;
    $('patCases').innerHTML = `<div class="table-scroll"><table class="v2-table house-sheet sc-table"><caption>FY27: bear, base and bull</caption><thead><tr><th scope="col"><span class="sr-only">Line</span></th>${cs.map(c => `<th scope="col">${c[0].toUpperCase() + c.slice(1)}</th>`).join('')}</tr></thead><tbody>`
      + cRow('Growth in revenue per day, %', 'growth', 1) + cRow('Revenue per day, ₹ Cr', 'adr', 0.1) + cRow('Other income, ₹ Cr', 'other', 1) + cOut('Total income', 'tot', 'sub')
      + cRow('PAT margin, %', 'margin', 0.1) + cOut('EPS', 'eps') + cRow('P/E', 'pe', 0.5) + cOut('Price, FY27', 'px') + cOut('Against the price', 'upside')
      + `<tr><td>Discount, % ${cellInput('id="patDisc"', SC.disc, 0.5, 'Discount, %')}</td><td></td><td></td><td></td></tr>` + cOut('Target price', 'target', 'total')
      + '</tbody></table></div>';
  }

  function syncSliders() {
    if (SC.rev !== null) { $('fcRevSlider').value = SC.rev; $('fcRevInput').value = SC.rev; }
    if (SC.pe !== null) { $('fcPeSlider').value = SC.pe; $('fcPeInput').value = SC.pe; }
  }

  function renderScenarios() {
    if (!SC.built || !SC.rev || !SC.shares || !SC.days || !SC.cmp) return;   // waiting for the backend figures
    const a = scA(), base = yearModel(SC.rev, SC.pe, a), cmp = SC.cmp, gap = (base.price / cmp - 1) * 100;
    const cp = currentPrice(), t = MCX.store.get('ttmEps');
    MCX.fresh.kicker($('scKicker'), `Scenarios · price ₹${num(cmp, 0)}${cp ? `, ${cp.label}` : ''} · revenue per day starts at today’s projection`, 'valuation', SC.dataTo);
    $('scHead').textContent = `At ₹${num(SC.rev, 2)} Cr a day and ${num(SC.pe, 1)}×, a year of earnings supports ₹${num(base.price, 0)} a share, `
      + (Math.abs(gap) < 0.5 ? 'level with the price.' : `${Math.abs(gap).toFixed(0)}% ${gap > 0 ? 'above' : 'below'} the price.`);
    $('scDeck').textContent = `That is EPS of ₹${num(base.eps, 2)} on ${num(SC.shares, 3)} Cr shares and ${Math.round(SC.days)} sessions, after ₹${num(SC.opex, 0)} Cr of costs and ${num(SC.tax, 1)}% tax. `
      + (t ? `Reported EPS over the last four quarters (${t.from} to ${t.to}) is ₹${num(t.eps, 2)}. ` : '')
      + 'Move the sliders or open the assumptions; the FY27 tables below work from revenue per day and margin instead.';
    $('fcRevAnnual').textContent = `₹${num(base.annualRev, 0)} Cr over ${Math.round(SC.days)} sessions`;
    const im = impliedBy(cmp, SC.rev, SC.pe, a);
    $('scStats').innerHTML = stat('Share price', `₹${num(cmp, 0)}`, `${t ? `EPS (last four quarters) ₹${num(t.eps, 2)} · P/E ${num(cmp / t.eps, 1)}× · ` : ''}market cap ₹${num(cmp * SC.shares, 0)} Cr`, true)
      + stat('A year of earnings supports', `₹${num(base.price, 0)}`, `${pct(gap)} against the price`)
      + stat('Revenue the price implies', `₹${num(im.rev, 2)}<small>Cr/day</small>`, `at ${num(SC.pe, 1)}×; ${pct((im.rev / SC.rev - 1) * 100)} against your ₹${num(SC.rev, 2)} Cr`)
      + stat('P/E the price implies', im.pe ? `${num(im.pe, 1)}×` : '—', `at ₹${num(SC.rev, 2)} Cr a day; your P/E is ${num(SC.pe, 1)}×`);
    $('scChain').innerHTML = chain([
      ['Revenue', `₹${num(base.annualRev, 0)} Cr`, `₹${num(SC.rev, 2)} Cr a day × ${Math.round(SC.days)} sessions`],
      ['Less operating costs', `₹${num(SC.opex, 0)} Cr`, ''],
      ['EBITDA', `₹${num(base.ebitda, 0)} Cr`, ''],
      ['Plus other income', `₹${num(SC.other, 0)} Cr`, ''],
      ['Profit before tax', `₹${num(base.pbt, 0)} Cr`, ''],
      ['Less tax', `₹${num(base.tax, 0)} Cr`, `${num(SC.tax, 2)}%`],
      ['Profit after tax', `₹${num(base.pat, 0)} Cr`, ''],
      ['EPS', `₹${num(base.eps, 2)}`, `÷ ${num(SC.shares, 3)} Cr shares`],
      ['Price', `₹${num(base.price, 0)}`, `EPS × ${num(SC.pe, 1)}`],
    ]);
    const cases = scenarioCases(SC.rev, SC.pe, SC.adj, a);
    $('scCases').innerHTML = table(['<span class="sr-only">Measure</span>', ...cases.map(c => c.n)], [
      ['Revenue per day', ...cases.map(c => `₹${num(c.rv, 2)} Cr`)], ['Revenue, a year', ...cases.map(c => `₹${num(c.m.annualRev, 0)} Cr`)],
      ['P/E', ...cases.map(c => `${num(c.p, 1)}×`)], ['EPS', ...cases.map(c => `₹${num(c.m.eps, 2)}`)], ['Profit after tax', ...cases.map(c => `₹${num(c.m.pat, 0)} Cr`)],
      { cls: 'total', cells: ['Price', ...cases.map(c => `₹${num(c.m.price, 0)}`)] },
      ['Against the price', ...cases.map(c => { const g = (c.m.price / cmp - 1) * 100; return `<span class="${g >= 0 ? 'up' : 'down'}">${pct(g)}</span>`; })],
    ], 'dg-fit');
    renderEarningsTables();
  }

  function renderEarningsTables() {
    if (!SC.built) return;
    const sh = SC.shares, cmp = SC.cmp;
    const set = (sel, v) => { const el = document.querySelector(sel); if (el) el.innerHTML = v; };
    ['26', '27', '28'].forEach(y => {
      const r = trendRow(SC.trend[y], sh);
      set(`[data-pt-out="op"][data-yr="${y}"]`, num(r.op, 0)); set(`[data-pt-out="tot"][data-yr="${y}"]`, num(r.tot, 0));
      set(`[data-pt-out="pat"][data-yr="${y}"]`, num(r.pat, 0)); set(`[data-pt-out="eps"][data-yr="${y}"]`, sh ? `₹${num(r.eps, 2)}` : '—');
      set(`[data-pt-out="px"][data-yr="${y}"]`, sh ? `₹${num(r.px, 0)}` : '—');
    });
    ['bear', 'base', 'bull'].forEach(c => {
      const r = caseRow(SC.cases[c], SC.trend[27].days, sh, SC.disc, cmp);
      set(`[data-ps-out="tot"][data-case="${c}"]`, num(r.tot, 0)); set(`[data-ps-out="eps"][data-case="${c}"]`, sh ? `₹${num(r.eps, 2)}` : '—');
      set(`[data-ps-out="px"][data-case="${c}"]`, sh ? `₹${num(r.px, 0)}` : '—');
      set(`[data-ps-out="upside"][data-case="${c}"]`, r.upside === null || !sh ? '—' : `<span class="${r.upside >= 0 ? 'up' : 'down'}">${pct(r.upside)}</span>`);
      set(`[data-ps-out="target"][data-case="${c}"]`, sh ? `₹${num(r.target, 0)}` : '—');
    });
  }

  // The page's starting inputs, once: later loads keep what the user typed
  function applyScenarioDefaults(d, c) {
    const copy = o => JSON.parse(JSON.stringify(o));
    Object.assign(SC, copy(d.year));
    SC.adj = copy(d.adj); SC.trend = copy(d.trend); SC.cases = copy(d.cases); SC.disc = d.disc;
    if (!SC.touched.has('rev') && SC.rev === null && c.ma45_rev_cr > 0) SC.rev = +c.ma45_rev_cr.toFixed(2);
    buildScenarios(); syncSliders();
  }

  function fillScenarioInputs(v, q) {
    const c = v.snapshot.eps_chain;
    if (!SC.built) {
      if (!v.scenario_defaults) throw new Error('the backend sent no scenario defaults');
      applyScenarioDefaults(v.scenario_defaults, c);
    }
    const put = (k, val) => { if (!SC.touched.has(k) && val !== null && val !== undefined) { SC[k] = val; const el = document.querySelector(`[data-sc="${k}"]`); if (el) el.value = val; } };
    put('shares', c.diluted_shares_cr); put('days', c.trading_days);
    const cp = currentPrice();
    if (cp) put('cmp', Math.round(cp.price));
    const t = ttm(q && q.actuals, c.diluted_shares_cr);
    if (t) MCX.store.set('ttmEps', t);
    if (v.house) ['27', '28'].forEach(y => {           // the FY table's sessions: the calendar, as in the house model
      const d = v.house.assumptions.days['FY' + y], k = 'days' + y;
      if (d && !SC.touched.has(k)) { SC.trend[y].days = d; const el = document.querySelector(`[data-pt="days"][data-yr="${y}"]`); if (el) el.value = d; }
    });
    SC.ready = true;
  }

  function mountScenarios() {
    const q = QS.data ? Promise.resolve(QS.data) : MCX.getJSON('/api/quarterly').then(d => { if (d.success) { QS.data = d; QS.at = Date.now(); } return d; });
    Promise.all([fetchRanged(valUrl()), q]).then(([v, qd]) => {
      if (!v.success) throw new Error(v.error || 'No valuation data');
      if (!FV.data) FV.data = v;
      SC.dataTo = (v.data_quality || {}).latest_valuation_date;
      fillScenarioInputs(v, qd);
      renderScenarios();
      renderEarningsTables();
    }).catch(e => MCX.ui.failPage('sc', { title: 'Scenarios', box: $('scDeck'), what: 'the starting figures', err: e, retry: mountScenarios }));
    MCX.poll.kick('cmp');
  }
  // After a refresh: read the quarter again on the same terms as Quarter P&L, and the valuation when it was dropped
  function refreshScenarios(info) {
    const q = quarterDue(info);
    if (q) QS.data = null;
    if (q || MCX.range.readsAny('val-scen', info.dropped)) mountScenarios();
  }

  const num0 = el => { const v = parseFloat(el.value); return isFinite(v) ? v : null; };
  $('scenarios').addEventListener('input', e => {
    const el = e.target;
    if (el.id === 'fcRevSlider' || el.id === 'fcRevInput') { const v = num0(el); if (v !== null && v >= 0) { SC.rev = v; SC.touched.add('rev'); (el.id === 'fcRevSlider' ? $('fcRevInput') : $('fcRevSlider')).value = v; } }
    else if (el.id === 'fcPeSlider' || el.id === 'fcPeInput') { const v = num0(el); if (v !== null && v > 0) { SC.pe = v; (el.id === 'fcPeSlider' ? $('fcPeInput') : $('fcPeSlider')).value = v; } }
    else if (el.dataset.sc) { const v = num0(el); if (v !== null && v >= 0) { SC[el.dataset.sc] = v; SC.touched.add(el.dataset.sc); } }
    else if (el.dataset.adj) { const v = num0(el); if (v !== null) SC.adj[el.dataset.adj] = v; }
    else if (el.dataset.pt) { const v = num0(el); if (v !== null) { SC.trend[el.dataset.yr][el.dataset.pt] = v; if (el.dataset.pt === 'days') SC.touched.add('days' + el.dataset.yr); } }
    else if (el.dataset.ps) { const v = num0(el); if (v !== null) SC.cases[el.dataset.case][el.dataset.ps] = v; }
    else if (el.id === 'patDisc') { const v = num0(el); if (v !== null) SC.disc = v; }
    else return;
    SC.edited = true;
    renderScenarios();
    if (!SC.shares) renderEarningsTables();
    renderBoard();
  });
  // Revenue per day starts at today's projection until the user moves it
  MCX.store.on('refresh', r => {
    if (!r || !r.success || !(r.proj_rev_cr > 0) || SC.touched.has('rev')) return;
    SC.rev = +r.proj_rev_cr.toFixed(2); syncSliders();
    if (MCX.router.current() === 'val-scen') renderScenarios();
    if (MCX.router.showing('val-fv')) renderBoard();
  });
  MCX.store.on('price', p => {
    if (!p || !p.price) return;
    if (!SC.touched.has('cmp')) { SC.cmp = Math.round(p.price); const el = document.querySelector('[data-sc="cmp"]'); if (el) el.value = SC.cmp; }
    if (MCX.router.current() === 'val-scen') renderScenarios();
  });

  MCX.valueView = { panelSvg };
  MCX.value = { quarter: { mount: mountQuarter, refresh: refreshQuarter }, fairValue: { mount: mountFairValue },
                scenarios: { mount: mountScenarios, refresh: refreshScenarios } };
})();

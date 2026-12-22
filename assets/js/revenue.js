/* MCX Revenue Monitor: the Revenue page, Seasonality and Commodities.
   Data: /api/exchange_dashboard?fields=page (daily revenue by segment and its period summaries),
   /api/commodity_dashboard (revenue by commodity; ?view=competition for NSE's share), /api/commodities?view=signals and
   ?view=icomdex. Charts are SVG coloured by CSS variables (v2.css). */
(function () {
  'use strict';
  const fmt = MCX.fmt, num = fmt.num, V = MCX.svg, esc = V.esc;

  // ════════════════════════════════════════════════════════════════════════
  //  Model: pure functions (scripts/test_revenue_js.js)
  // ════════════════════════════════════════════════════════════════════════
  const pctText = v => `${Math.abs(v).toFixed(0)}%`;
  const share = r => (r.avg_total ? r.avg_opt / r.avg_total * 100 : null);
  const lastYear = q => q.replace(/FY(\d+)/, (_, y) => 'FY' + String(+y - 1).padStart(2, '0'));
  const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  const monthLabel = m => (m.is_average ? 'Average of the last 6 months' : `${MONTHS[m.month - 1]} ${m.year}`);

  // /api/exchange_dashboard's `monthly` is the months newest first, then one extra row: the
  // per-session average over the last 6 months (is_average, no year / month), the base of each
  // month's "vs 6 months". Split it off so the 12-row cap and "Show all" count only months, row 0
  // (the "to date" month) stays the newest month, and the average sits under whichever months show.
  function monthlyRows(monthly) {
    const rows = monthly || [];
    return { months: rows.filter(r => !r.is_average), avg: rows.find(r => r.is_average) || null };
  }

  // "Revenue is averaging ₹11.25 Cr a day this quarter, more than double a year ago."
  // Early in a quarter (under 5 sessions) it speaks about the last full quarter instead.
  function trendsLede(quarterly) {
    if (!quarterly || quarterly.length < 2) return null;
    const young = quarterly[0].trading_days < 5;
    const q = young ? quarterly[1] : quarterly[0];
    const prev = quarterly[quarterly.indexOf(q) + 1];
    const ly = quarterly.find(x => x.quarter === lastYear(q.quarter));
    const yoy = q.yoy_total, qoq = q.qoq_total;
    let comp = '';
    if (yoy !== null && yoy !== undefined) {
      const mult = 1 + yoy / 100;
      comp = mult >= 3 ? ', more than three times a year ago' : mult > 2 ? ', more than double a year ago' : mult === 2 ? ', double a year ago'
        : yoy >= 0.5 ? `, ${pctText(yoy)} more than a year ago` : yoy <= -0.5 ? `, ${pctText(yoy)} less than a year ago` : ', level with a year ago';
    }
    const head = young ? `${q.quarter} averaged ₹${num(q.avg_total, 2)} Cr a day${comp}.`
                       : `Revenue is averaging ₹${num(q.avg_total, 2)} Cr a day this quarter${comp}.`;
    const parts = [];
    const vs = (v, label) => Math.abs(v) < 0.5 ? `level with ${label}` : `${pctText(v)} ${v > 0 ? 'above' : 'below'} ${label}`;
    if (ly && yoy !== null && yoy !== undefined && prev && qoq !== null && qoq !== undefined) parts.push(`That is ${vs(yoy, ly.quarter)} and ${vs(qoq, prev.quarter)}.`);
    else if (prev && qoq !== null && qoq !== undefined) parts.push(`That is ${vs(qoq, prev.quarter)}.`);
    if (ly) {
      const sh = share(q), shLy = share(ly);
      const when = young ? `in ${q.quarter}` : 'this quarter';
      if (sh - shLy >= 2 && q.yoy_opt > q.yoy_fut) parts.push(`Options drive the growth: ${sh.toFixed(0)}% of revenue ${when}, up from ${shLy.toFixed(0)}% a year ago.`);
      else parts.push(`Options were ${sh.toFixed(0)}% of revenue ${when}, against ${shLy.toFixed(0)}% a year ago.`);
    }
    return { head, deck: parts.join(' '), subject: q.quarter };
  }

  // Rolling n-session mean of futures and options (null until n sessions exist)
  function rollingSplit(rows, n) {
    let f = 0, o = 0;
    return rows.map((r, i) => {
      f += r.fut; o += r.opt;
      if (i >= n) { f -= rows[i - n].fut; o -= rows[i - n].opt; }
      return i >= n - 1 ? { date: r.date, fut: f / n, opt: o / n } : null;
    });
  }

  // Busiest and quietest weekday this quarter, and the last 10 weeks
  function seasonLede(qdow, dow) {
    const rows = (qdow || []).filter(r => r.cur_total);
    if (rows.length < 5) return null;
    const hi = rows.reduce((a, b) => (b.cur_total > a.cur_total ? b : a));
    const lo = rows.reduce((a, b) => (b.cur_total < a.cur_total ? b : a));
    const spread = (hi.cur_total / lo.cur_total - 1) * 100;
    const q = rows[0].cur_q;
    const head = spread < 5
      ? `Revenue has been spread evenly across the week in ${q}: every weekday averaged between ₹${num(lo.cur_total, 2)} and ₹${num(hi.cur_total, 2)} Cr.`
      : `${hi.day}s have been the busiest day in ${q}, averaging ₹${num(hi.cur_total, 2)} Cr, ${spread.toFixed(0)}% more than ${lo.day}s.`;
    const parts = [];
    const d10 = (dow || []).filter(r => r.avg10_total);
    if (d10.length === 5 && spread >= 5) {
      const top = d10.reduce((a, b) => (b.avg10_total > a.avg10_total ? b : a));
      parts.push(top.day === hi.day ? `${top.day}s have also led over the last 10 weeks, at ₹${num(top.avg10_total, 2)} Cr.`
                                    : `Over the last 10 weeks ${top.day}s have led instead, at ₹${num(top.avg10_total, 2)} Cr.`);
    }
    const yoy = rows.map(r => r.yoy_total_pct).filter(v => v !== null && v !== undefined);
    if (yoy.length === 5) {
      const mn = Math.min(...yoy), mx = Math.max(...yoy), yq = rows[0].yoy_q;
      if (mn > 0) parts.push(`Every weekday is above ${yq}, by ${mn.toFixed(0)}% to ${mx.toFixed(0)}%.`);
      else if (mx < 0) parts.push(`Every weekday is below ${yq}, by ${Math.abs(mx).toFixed(0)}% to ${Math.abs(mn).toFixed(0)}%.`);
    }
    return { head, deck: parts.join(' ') };
  }

  // Within the month (p: /api/exchange_dashboard month_profile; base: the last 45 days'
  // average session, ₹ Cr, to put the % in rupees). The pattern follows the crude oil
  // options expiry (mid-month). A part of the month counts as busy / quiet only when its
  // 95% range clears the month's average session.
  const expName = b => {
    const n = +b.slice(1);
    if (n === 0) return 'crude oil options expiry day';
    const k = Math.abs(n);
    return `${k === 1 ? 'the session' : `${k} sessions`} ${n < 0 ? 'before' : 'after'} crude oil options expire`;
  };
  const expShort = b => expName(b).replace(' crude oil options expire', '').replace('crude oil options expiry day', 'expiry day');
  const calName = b => (b === '26-end' ? 'the 26th to the month end' : `days ${b.replace('-', '–')}`);
  const pctAbs = v => `${Math.abs(Math.round((v - 1) * 100))}%`;
  const spctM = v => { const k = Math.round((v - 1) * 100); return k === 0 ? '0%' : `${k > 0 ? '+' : '−'}${Math.abs(k)}%`; };
  // ["E-3","E-2","E-1"] -> "The 3 sessions before expiry"; anything else: the names joined
  function stretchName(buckets) {
    const o = buckets.map(b => +b.slice(1)).sort((x, y) => x - y), k = o.length;
    const run = o.every((v, i) => i === 0 || v === o[i - 1] + 1);
    if (run && o[k - 1] === -1) return k === 1 ? 'The session before expiry' : `The ${k} sessions before expiry`;
    if (run && o[0] === 1) return k === 1 ? 'The session after expiry' : `The ${k} sessions after expiry`;
    const t = buckets.map(expShort).join(', ');
    return t.charAt(0).toUpperCase() + t.slice(1);
  }
  // "+8% to +11%" (or one value), and the same in ₹ Cr on the base session
  function stretchValue(rows, base) {
    const m = rows.map(r => r.mean), lo = Math.min(...m), hi = Math.max(...m);
    const pct = spctM(lo) === spctM(hi) ? spctM(lo) : (lo > 1 ? `${spctM(lo)} to ${spctM(hi)}` : `${spctM(hi)} to ${spctM(lo)}`);
    if (!base) return { pct, rs: '' };
    const a = Math.abs(base * (lo - 1)), b = Math.abs(base * (hi - 1));
    const x = Math.min(a, b), y = Math.max(a, b);
    const rs = num(x, 1) === num(y, 1) ? `₹${num(x, 1)}` : `₹${num(x, 1)}–${num(y, 1)}`;
    return { pct, rs: `About ${rs} Cr ${lo > 1 ? 'more' : 'less'} a session than a ₹${num(base, 2)} Cr average day` };
  }
  function monthModel(p, base) {
    const ok = r => r.lo !== null && r.lo !== undefined;
    const ex = ((p && p.expiry) || []).filter(ok), cal = ((p && p.cal) || []).filter(ok);
    if (ex.length < 5 || cal.length < 4) return null;
    const busy = ex.filter(r => r.lo > 1), quiet = ex.filter(r => r.hi < 1);
    const clear = busy.length > 0 && quiet.length > 0;
    const before = busy.every(r => +r.bucket.slice(1) < 0), after = quiet.every(r => +r.bucket.slice(1) > 0);
    const max = rows => rows.reduce((a, b) => (b.mean > a.mean ? b : a));
    const min = rows => rows.reduce((a, b) => (b.mean < a.mean ? b : a));
    const hi = max(ex), lo = min(ex);
    const head = !clear ? 'Revenue is fairly even through the month: no part of it stands clearly apart from the average session.'
      : before && after ? 'Revenue runs highest in the sessions just before crude oil options expire, and lowest just after.'
      : `Revenue moves with the crude oil options expiry: highest on ${expShort(hi.bucket)} it (+${pctAbs(hi.mean)}), lowest on ${expShort(lo.bucket)} it (−${pctAbs(lo.mean)}).`;
    const stats = [];
    if (clear) {
      const bv = stretchValue(busy, base), qv = stretchValue(quiet, base);
      stats.push({ label: `Busiest: ${stretchName(busy.map(r => r.bucket)).replace(/^The/, 'the')}`, value: bv.pct, sub: bv.rs, tone: 'up' });
      stats.push({ label: `Quietest: ${stretchName(quiet.map(r => r.bucket)).replace(/^The/, 'the')}`, value: qv.pct, sub: qv.rs, tone: 'down' });
    }
    // Where today is, against the window the backend dated (today's, else the next one)
    const win = p.window || [], te = p.today_expiry, off = te ? +te.slice(1) : null;
    const dateOf = b => (win.find(w => w.bucket === b) || {}).date;
    const busyStart = busy.map(r => dateOf(r.bucket)).filter(Boolean).sort()[0];
    const inBusy = te && busy.some(r => r.bucket === te), inQuiet = te && quiet.some(r => r.bucket === te);
    if (te === 'E0') stats.push({ label: 'Crude oil options expiry', value: 'Today', sub: fmt.day(p.today) });
    else if (off !== null && off > 0) {
      const e0 = dateOf('E0');
      stats.push({ label: 'Next crude oil options expiry', value: p.next_expiry ? fmt.day(p.next_expiry) : '—',
        sub: `Today is ${expShort(te)}${e0 ? ` the ${fmt.dayMonth(e0)} expiry` : ' expiry'}${inQuiet ? ', usually one of the quietest sessions of the month' : ''}.` });
    } else if (p.next_expiry) {
      const away = off !== null ? `${-off} session${off === -1 ? '' : 's'} away` : '';
      const sub = inBusy ? `${away}. Today is in the busy stretch.`
        : busyStart && busyStart > p.today ? `${away ? away + '. ' : ''}The busy stretch starts ${fmt.day(busyStart)}.` : away ? `${away}.` : '';
      stats.push({ label: 'Next crude oil options expiry', value: fmt.day(p.next_expiry), sub: sub.charAt(0).toUpperCase() + sub.slice(1) });
    }
    const cb = cal.filter(r => r.lo > 1), cq = cal.filter(r => r.hi < 1);
    const cparts = [];
    if (cb.length) { const r = max(cb); cparts.push(`${calName(r.bucket)} the busiest (${spctM(r.mean)})`); }
    if (cq.length) { const r = min(cq); cparts.push(`${calName(r.bucket)} the quietest (${spctM(r.mean)})`); }
    if (cparts.length) cparts[0] = cparts[0].replace(' the ', ' are the ');
    const calNote = clear && cparts.length
      ? `Crude oil options expire mid-month, so by date ${cparts.join(' and ')}.` : '';
    const yr = d => d.slice(0, 4);
    const method = `Revenue at today’s fees over ${p.months} complete months, ${fmt.dayMonth(p.since)} ${yr(p.since)} to ${fmt.dayMonth(p.to)} ${yr(p.to)}, `
      + 'each session against the average session of its own month.'
      + (base ? ` Rupee figures apply those percentages to the last 45 days’ average session, ₹${num(base, 2)} Cr.` : '');
    return { head, stats, calNote, method };
  }

  // Seasonality's "Last 20 sessions": the last n sessions, each flagged when it opens a new
  // week (Monday-based, so a holiday gap inside a week does not split it). The average,
  // busiest and quietest leave out special sessions (an hour-long Muhurat).
  function lastSessions(daily, n) {
    const src = (daily || []).slice(-n);
    if (!src.length) return null;
    const monday = iso => {
      const [y, m, d] = iso.split('-').map(Number), t = Date.UTC(y, m - 1, d);
      return t - ((new Date(t).getUTCDay() + 6) % 7) * 864e5;
    };
    const rows = src.map((r, i) => ({ date: r.date, fut: r.fut, opt: r.opt, total: r.total, special: r.special || null,
      newWeek: i > 0 && monday(r.date) !== monday(src[i - 1].date) }));
    const typical = rows.filter(r => !r.special);
    if (!typical.length) return { rows, avg: null, hi: null, lo: null, head: '' };
    const avg = typical.reduce((a, r) => a + r.total, 0) / typical.length;
    const hi = typical.reduce((a, b) => (b.total > a.total ? b : a));
    const lo = typical.reduce((a, b) => (b.total < a.total ? b : a));
    const last = typical[typical.length - 1], d = (last.total / avg - 1) * 100;
    const vs = Math.abs(d) < 0.5 ? 'in line with that average' : `${Math.abs(d).toFixed(0)}% ${d > 0 ? 'above' : 'below'} that average`;
    const head = `Over the last ${typical.length} sessions revenue averaged ₹${num(avg, 2)} Cr a session. `
      + `The busiest was ${fmt.day(hi.date)} at ₹${num(hi.total, 2)} Cr, the quietest ${fmt.day(lo.date)} at ₹${num(lo.total, 2)} Cr; `
      + `the latest, ${fmt.day(last.date)}, was ₹${num(last.total, 2)} Cr, ${vs}.`;
    return { rows, avg, hi, lo, head };
  }

  const NAMES = { CRUDEOIL: 'Crude oil', NATURALGAS: 'Natural gas', SILVER100: 'Silver 100', OTHERS: 'Others', TOTAL: 'All commodities' };
  const cname = c => esc(NAMES[c] || (String(c).charAt(0) + String(c).slice(1).toLowerCase()));   // escaped: used in HTML

  // The biggest commodity by the last 45 days, the fastest grower, and the biggest recent shift
  function cmdLede(matrix) {
    const tot = (matrix || []).find(r => r.commodity === 'TOTAL');
    const rows = (matrix || []).filter(r => r.commodity !== 'TOTAL' && r.commodity !== 'OTHERS' && r.avg_45d);
    if (!tot || !tot.avg_45d || !rows.length) return null;
    const top = rows.reduce((a, b) => (b.avg_45d > a.avg_45d ? b : a));
    const sh = top.avg_45d / tot.avg_45d * 100;
    const shWord = sh >= 60 ? `${sh.toFixed(0)}%` : sh >= 45 && sh < 50 ? 'nearly half' : sh >= 50 ? 'more than half' : `${sh.toFixed(0)}%`;
    const head = `${cname(top.commodity)} brings in ${shWord} of MCX’s revenue: ₹${num(top.avg_45d, 2)} Cr a day over the last 45 days.`;
    const parts = [];
    const grow = rows.filter(r => r.yoy_pct !== null && r.yoy_pct !== undefined && r.avg_45d / tot.avg_45d >= 0.05);
    if (grow.length) {
      const g = grow.reduce((a, b) => (b.yoy_pct > a.yoy_pct ? b : a));
      if (g.yoy_pct > 0) parts.push(`${cname(g.commodity)} is growing fastest this year, ${g.yoy_pct >= 100 ? `${(1 + g.yoy_pct / 100).toFixed(1)} times its level` : `up ${g.yoy_pct.toFixed(0)}% on`} a year ago.`);
    }
    const shift = rows.filter(r => r.avg_5d && r.avg_45d / tot.avg_45d >= 0.05).map(r => ({ r, x: (r.avg_5d / r.avg_45d - 1) * 100 }));
    if (shift.length) {
      const s = shift.reduce((a, b) => (Math.abs(b.x) > Math.abs(a.x) ? b : a));
      if (Math.abs(s.x) >= 10) parts.push(`Over the last five days ${cname(s.r.commodity).toLowerCase()} ran ${Math.abs(s.x).toFixed(0)}% ${s.x > 0 ? 'above' : 'below'} its 45-day average.`);
    }
    return { head, deck: parts.join(' ') };
  }

  // One scale for every activity signal: text label, arrow, and a state class. The stored names
  // (mcx_commodity_signals.commodity_signal: STRONG_BUY … STRONG_SELL) are historical: the composite
  // z-score is trading activity against its own recent history, not a price call, and its only measured
  // skill is predicting later activity. So the page names the activity level, not a trade.
  function signalPill(sig) {
    const M = { STRONG_BUY: ['strong-up', '▲▲', 'Much busier'], BUY: ['up', '▲', 'Busier'], NEUTRAL: ['', '', 'Usual'],
                SELL: ['down', '▼', 'Quieter'], STRONG_SELL: ['strong-down', '▼▼', 'Much quieter'] };
    const m = M[sig] || ['none', '', 'No data'];
    return `<span class="pill${m[0] ? ' pill--' + m[0] : ''}">${m[1] ? `<span aria-hidden="true">${m[1]}</span>` : ''}${m[2]}</span>`;
  }


  // ── The Revenue page: four questions (scripts/test_revenue_js.js) ──
  const isNum = v => typeof v === 'number' && isFinite(v);
  const near0 = v => Math.abs(v) < 0.005;
  const sgn = v => (near0(v) ? '₹0.00' : `${v < 0 ? '−' : '+'}₹${num(Math.abs(v), 2)}`);
  const cap = t => t.charAt(0).toUpperCase() + t.slice(1);
  const YOUNG = 5, BASE_MOVE = 0.05, GAP_SHOWN = 5;      // sessions; a quarter's base 5% off another's; % from the 45-day average
  const nextQuarter = q => q.replace(/Q(\d) FY(\d+)/, (_, n, y) => (+n === 4 ? `Q1 FY${String(+y + 1).padStart(2, '0')}` : `Q${+n + 1} FY${y}`));
  const growthPct = v => (Math.abs(v) < 0.5 ? 'level' : `${v < 0 ? '−' : '+'}${pctText(v)}`);
  // "24% above Q2 FY27"; "level with Q2 FY27"; past double, "2.2 times Q2 FY26"
  const versus = (v, what) => (Math.abs(v) < 0.5 ? `level with ${what}` : v >= 100 ? `${num(1 + v / 100, 1)} times ${what}` : `${pctText(v)} ${v > 0 ? 'above' : 'below'} ${what}`);

  // This quarter against a year ago; under 5 sessions in, the quarter before, as trendsLede does
  function growthOf(quarterly) {
    if (!quarterly || !quarterly.length) return null;
    const young = quarterly[0].trading_days < YOUNG && quarterly.length > 1, q = quarterly[young ? 1 : 0];
    if (!isNum(q.yoy_total)) return null;
    const prev = quarterly[quarterly.indexOf(q) + 1];
    return { q: q.quarter, young, avg: q.avg_total, yoy: q.yoy_total, qoq: prev && isNum(q.qoq_total) ? q.qoq_total : null, prev: prev ? prev.quarter : null,
             answer: Math.abs(q.yoy_total) < 0.5 ? 'Level with a year ago' : q.yoy_total >= 100 ? `${num(1 + q.yoy_total / 100, 1)} times a year ago` : `${pctText(q.yoy_total)} ${q.yoy_total > 0 ? 'above' : 'below'} a year ago` };
  }
  // The daily rows as MCX.trend reads them: 45- and 10-day averages, short special sessions left out
  function trendRows(daily) {
    const rows = (daily || []).filter(r => !r.special), at = (n, i) => (i < n - 1 ? null : rows.slice(i - n + 1, i + 1).reduce((a, r) => a + r.total, 0) / n);
    return rows.map((r, i) => ({ date: r.date, rev_cr: r.total, adr45: at(45, i), adr10: at(10, i) }));
  }
  function paceOf(daily, calendar) {
    const rows = trendRows(daily).filter(r => r.adr45 !== null), t = MCX.trend.of(rows);
    if (!t) return null;
    const last = rows[rows.length - 1];
    return Object.assign(t, { rows, a10: last.adr10, a45: last.adr45, gap: (last.adr10 / last.adr45 - 1) * 100, calendar: isNum(calendar) ? calendar : null, answer: MCX.trend.ANSWER[t.key],
      turns: { a10: MCX.trend.turnsIn(rows, last.adr10), a45: MCX.trend.turnsIn(rows, last.adr45) } });
  }
  // Does the month's usual pattern explain the gap between 10 and 45 days? Said only when the gap is 5% or more
  function calendarText(p) {
    if (!p || p.calendar === null || Math.abs(p.gap) < GAP_SHOWN) return '';
    const s = p.calendar / p.gap, c = p.calendar;
    return `The calendar ${s >= 2 / 3 ? 'explains most of it' : s >= 1 / 3 ? 'explains part of it' : 'does not explain it'}: at this point in the month, revenue usually runs ${
      Math.abs(c) < 0.5 ? 'level with' : `about ${pctText(c)} ${c > 0 ? 'above' : 'below'}`} the 45-day average.`;
  }
  // What moved revenue over the year (lib/adr_bridge.py, like for like): the largest effect in the direction of the change
  const DRIVE = { vol: ['More trading', 'Less trading', 'trading'], price: ['Richer premium', 'Thinner premium', 'premium'], fut: ['Futures', 'Futures', 'futures'] };
  function driveOf(d) {
    const g = d && d.grains && d.grains.quarter, by = {};
    if (!g || !g.yoy || !g.yoy.length) return null;
    g.periods.forEach(p => { by[p.key] = p; });
    const row = g.yoy.find(r => by[r.key] && by[r.key].sessions >= YOUNG);
    if (!row) return null;
    const b = row.b, now = by[row.key], then = row.base || by[row.vs], T = b.total, up = T > 0;
    const all = ['vol', 'price', 'fut'].map(k => ({ k, v: b[k] })).sort((x, y) => Math.abs(y.v) - Math.abs(x.v));
    const same = all.filter(x => (x.v > 0) === up && !near0(x.v)), flat = Math.abs(T) < 0.10 || !same.length, both = same.length > 1 && Math.abs(same[1].v) > Math.abs(same[0].v) / 2;
    const top = flat ? all[0] : same[0];
    return { up, flat, now, then, total: T, vol: b.vol, price: b.price, fut: b.fut, top, rest: all.filter(x => x !== top), groups: d.groups.map(x => Object.assign({ key: x.key, label: x.label, now: now.g[x.key].fut + now.g[x.key].opt, then: then.g[x.key].fut + then.g[x.key].opt }, b.g[x.key])),
             answer: flat ? 'Little change' : both ? cap(`${DRIVE[same[0].k][2]} and ${DRIVE[same[1].k][2]}`) : DRIVE[same[0].k][up ? 0 : 1] };
  }
  // The growth rate still to come: what each of the next three quarters is measured against, and what today's
  // two paces would make of it. Arithmetic, not a forecast.
  function baseOf(quarterly, pace) {
    const g = growthOf(quarterly);
    if (!g) return null;
    const of = q => quarterly.find(r => r.quarter === q), cur = of(lastYear(g.q)), rows = [];
    for (let q = nextQuarter(g.q), i = 0; i < 3; i++, q = nextQuarter(q)) {
      const b = of(lastYear(q));
      if (b && b.trading_days >= YOUNG && b.quarter !== quarterly[0].quarter) rows.push({ q, vs: b.quarter, base: b.avg_total, at45: pace ? (pace.a45 / b.avg_total - 1) * 100 : null, at10: pace ? (pace.a10 / b.avg_total - 1) * 100 : null });
    }
    if (!cur || !rows.length) return null;
    const next = rows[0], r = next.base / cur.avg_total - 1, key = r > BASE_MOVE + 1e-9 ? 'HARDER' : r < -BASE_MOVE - 1e-9 ? 'EASIER' : 'SAME';
    return { key, next, cur: { q: g.q, vs: cur.quarter, base: cur.avg_total, yoy: g.yoy }, rows, answer: { HARDER: 'Yes, next quarter', EASIER: 'No, it gets easier', SAME: 'About the same' }[key] };
  }
  function trendsHead(g, p, base) {
    if (!g) return null;
    const lead = `MCX’s revenue is ${versus(g.yoy, 'a year ago')}`, good = g.yoy >= 0.5, bad = g.yoy <= -0.5;
    const tail = !p ? '' : { RISING: bad ? ', but its trend is rising' : ' and still growing', COOLING: bad ? ', and a recent rise has cooled' : ', but the last 10 days have cooled',
      RECOVERING: bad ? ', but the last 10 days have picked up' : ', and a recent fall is easing', FALLING: good ? ', but its trend is falling' : bad ? ' and still falling' : ' and its trend is falling' }[p.key];
    const deck = [`${g.young ? g.q : 'This quarter'} ${g.young ? 'averaged' : 'is averaging'} ₹${num(g.avg, 2)} Cr a day${g.qoq === null ? '' : `, ${versus(g.qoq, g.prev)}`}.`];
    if (p) deck.push(`The last 10 trading days averaged ₹${num(p.a10, 2)} Cr, ${versus(p.gap, 'the 45-day average')} of ₹${num(p.a45, 2)} Cr.`);
    if (base && base.key !== 'SAME') deck.push(`${base.next.q} will be measured against a ${base.key === 'HARDER' ? 'higher' : 'lower'} ₹${num(base.next.base, 2)} Cr.`);
    return { head: lead + tail + '.', deck: deck.join(' ') };
  }
  // [{what, now, level}]
  function trendsLevels(p, profile) {
    const out = [];
    if (p) {
      const over = p.a10 >= p.a45, name = { RISING: 'Growth starts to cool', COOLING: 'The cooling ends', RECOVERING: 'The pick-up fades', FALLING: 'The last 10 days pick up' }[p.key];
      out.push({ what: name, now: `₹${num(Math.abs(p.a10 - p.a45), 2)} Cr a day ${over ? 'above' : 'short'}`, level: `10-day average ${over ? 'below' : 'above'} the 45-day one, ₹${num(p.a45, 2)} Cr` });
      out.push({ what: `Revenue trend turns ${p.up ? 'down' : 'up'}`, now: `${p.up ? 'Rising' : 'Falling'} for ${p.capped ? 'more than ' : ''}${p.days} trading day${p.days === 1 ? '' : 's'}`, level: MCX.trend.turnText(p.turns) });
    }
    const busy = ((profile && profile.expiry) || []).filter(r => isNum(r.lo) && r.lo > 1), win = (profile && profile.window) || [];
    const ds = busy.map(r => (win.find(w => w.bucket === r.bucket) || {}).date).filter(d => d && d >= profile.today).sort();
    if (ds.length) out.push({ what: 'Next busy stretch', now: ds.length === 1 ? fmt.dayMonth(ds[0]) : `${fmt.dayMonth(ds[0])} to ${fmt.dayMonth(ds[ds.length - 1])}`,
      level: `Before crude oil options expire${profile.next_expiry ? ` on ${fmt.dayMonth(profile.next_expiry)}` : ''}; these days usually run ${stretchValue(busy).pct} against the month’s average` });
    return out;
  }

  // ── The Commodities page: four questions (scripts/test_revenue_js.js) ──
  // Windows are the Signals page's: the last 45 sessions against the 45 ending 20 sessions earlier.
  const CMD_N = 45, CMD_LAG = 20, CMD_MOVE = 0.10, NSE_MOVE = 0.01;      // ₹ crore a day; share of premium (1 point)
  const lower = k => cname(k).toLowerCase();
  const pc1 = v => `${num(v * 100, 1)}%`;

  // Each commodity's 45-day revenue now and 20 sessions ago; the largest rise and fall of ₹0.10 Cr a day or more
  function changeOf(daily, keys) {
    const d = daily || [];
    if (d.length < CMD_N + CMD_LAG) return null;
    const avg = (rows, k) => rows.reduce((a, r) => a + (r[k] || 0), 0) / rows.length;
    const now = d.slice(-CMD_N), before = d.slice(-CMD_N - CMD_LAG, -CMD_LAG), last10 = d.slice(-10);
    const row = k => { const a = avg(now, k), b = avg(before, k); return { k, now: a, before: b, d10: avg(last10, k), chg: a - b }; };
    const rows = keys.map(row).sort((a, b) => Math.abs(b.chg) - Math.abs(a.chg)), named = rows.filter(r => r.k !== 'OTHERS');
    const up = named.filter(r => r.chg >= CMD_MOVE).sort((a, b) => b.chg - a.chg)[0] || null;
    const down = named.filter(r => r.chg <= -CMD_MOVE).sort((a, b) => a.chg - b.chg)[0] || null;
    return { rows, up, down, total: row('total'), answer: up && down ? `${cname(up.k)} up, ${lower(down.k)} down` : up ? `${cname(up.k)} up` : down ? `${cname(down.k)} down` : 'Little change' };
  }
  // Shares of the last 45 days' revenue, largest first
  function whereOf(matrix) {
    const tot = (matrix || []).find(r => r.commodity === 'TOTAL');
    if (!tot || !tot.avg_45d) return null;
    const rows = matrix.filter(r => !['TOTAL', 'OTHERS'].includes(r.commodity) && r.avg_45d > 0)
      .map(r => ({ k: r.commodity, avg: r.avg_45d, share: r.avg_45d / tot.avg_45d })).sort((a, b) => b.avg - a.avg);
    return rows.length ? { rows, total: tot.avg_45d } : null;
  }
  // Options revenue: more trading, or richer premium (lib/options_yield.py)?
  function splitOf(o) {
    if (!o || !o.total) return null;
    const t = o.total.trading_cr, p = o.total.premium_cr, big = Math.max(Math.abs(t), Math.abs(p)), small = Math.min(Math.abs(t), Math.abs(p));
    const byPrem = Math.abs(p) >= Math.abs(t);
    const key = big < CMD_MOVE ? 'LITTLE' : small > big / 2 ? (t * p > 0 ? 'BOTH' : 'OFFSET') : byPrem ? (p > 0 ? 'RICHER' : 'THINNER') : (t > 0 ? 'MORE' : 'LESS');
    const answer = { LITTLE: 'Little change', BOTH: t > 0 ? 'Both, up' : 'Both, down', OFFSET: 'They offset', RICHER: 'Richer premium', THINNER: 'Thinner premium', MORE: 'More trading', LESS: 'Less trading' }[key];
    const say = {
      LITTLE: 'Options revenue barely moved.',
      BOTH: t > 0 ? 'Options grew on both more trading and richer premium.' : 'Options fell on both less trading and thinner premium.',
      OFFSET: p > 0 ? 'In options, richer premium was largely offset by less trading.' : 'In options, more trading was largely offset by thinner premium.',
      RICHER: t < 0 ? 'The growth in options came from richer premium, not more trading.' : 'Most of the growth in options came from richer premium.',
      THINNER: t > 0 ? 'Options fell because premium thinned, not because less was traded.' : 'Most of the fall in options came from thinner premium.',
      MORE: p < 0 ? 'The growth in options came from more trading, not richer premium.' : 'Most of the growth in options came from more trading.',
      LESS: p > 0 ? 'Options fell because less was traded, not because premium thinned.' : 'Most of the fall in options came from less trading.',
    }[key];
    return { key, answer, say, trading: t, premium: p, change: t + p, byPrem };
  }
  // NSE's share of options premium over 20 sessions against the 20 before; one point is a move. A share that is
  // level over 20 sessions but a point up on last quarter is still being taken, so the answer says both.
  const NSE_KEYS = ['crude', 'natgas', 'gold', 'silver'];
  function nseOf(m) {
    const w = m && m.windows && m.windows['20d'], rowOf = (x, k) => ((x && x.table) || []).find(r => r.key === k);
    const all = rowOf(w, 'all');
    if (!all || !all.prem || !isNum(all.prem.share)) return null;
    const move = r => (isNum(r.share) && isNum(r.prev) ? r.share - r.prev : null), at = d => (d === null ? null : d >= NSE_MOVE - 1e-9 ? 'RISING' : d <= -NSE_MOVE + 1e-9 ? 'FALLING' : 'HOLDING');
    const line = (k, r) => ({ k, label: r.label, share: r.prem.share, prev: r.prem.prev, move: move(r.prem), key: at(move(r.prem)) });
    const q = rowOf(m.windows.qtd, 'all'), rk = w.risk && w.risk.days && w.risk.mcx > 0 ? { cr: w.risk.ceil / w.risk.days, frac: w.risk.ceil / w.risk.mcx } : null;
    const me = line('all', all), qMove = q && q.prem ? move(q.prem) : null, trend = at(qMove);
    return Object.assign(me, {
      answer: me.key === 'HOLDING' && trend === 'RISING' ? 'Yes, but level lately' : me.key === 'HOLDING' && trend === 'FALLING' ? 'No, and level lately'
        : { RISING: 'Yes, rising', FALLING: 'No, falling', HOLDING: 'Holding' }[me.key] || 'No earlier period',
      quarter: isNum(qMove) ? { share: q.prem.share, prev: q.prem.prev, move: qMove, key: trend } : null,
      rows: [me, ...NSE_KEYS.map(k => [k, rowOf(w, k)]).filter(([, r]) => r && r.prem && isNum(r.prem.share)).map(([k, r]) => line(k, r))],
      lastQ: q && q.prem && isNum(q.prem.prev) ? { share: q.prem.prev, label: String(m.windows.qtd.prev_label || '').replace(/ FY\d+$/, '') } : null, risk: rk, last: m.last_date,
    });
  }
  function cmdHead(c, split, nse) {
    if (!c) return null;
    const T = c.total.chg, up = c.up && lower(c.up.k), dn = c.down && lower(c.down.k);
    const head = up && dn ? (T >= CMD_MOVE ? `${cap(up)} has lifted MCX’s daily revenue while ${dn} has slipped.`
        : T <= -CMD_MOVE ? `${cap(dn)} has pulled MCX’s daily revenue down, though ${up} has grown.`
        : `MCX’s daily revenue is level: a rise in ${up} has offset a fall in ${dn}.`)
      : up ? `${cap(up)} has lifted MCX’s daily revenue.` : dn ? `${cap(dn)} has pulled MCX’s daily revenue down.`
      : T >= CMD_MOVE ? 'MCX’s daily revenue is up a little, with no single commodity behind it.' : T <= -CMD_MOVE ? 'MCX’s daily revenue is down a little, with no single commodity behind it.'
      : 'MCX’s revenue has barely changed in any commodity.';
    const deck = [`The last ${CMD_N} trading days averaged ₹${num(c.total.now, 2)} Cr a day, ${near0(T) ? 'level with' : `₹${num(Math.abs(T), 2)} Cr ${T > 0 ? 'more' : 'less'} than`} 20 trading days ago.`];
    if (split) deck.push(split.say);
    if (nse && nse.key === 'RISING') deck.push(`NSE’s share of options premium has risen to ${pc1(nse.share)}.`);
    if (nse && nse.key === 'FALLING') deck.push(`NSE’s share of options premium has fallen to ${pc1(nse.share)}.`);
    return { head, deck: deck.join(' ') };
  }
  // What a reader must know about the two windows: unequal expiries, or a short special session in them
  function windowNotes(o) {
    if (!o || !o.now || !o.before) return [];
    const out = [], a = o.now.expiries || {}, b = o.before.expiries || {}, diff = Object.keys(a).filter(k => a[k] !== b[k]);
    if (diff.length) out.push(`The two periods hold different numbers of options expiries (${diff.map(k => `${lower(k)} ${a[k]} against ${b[k]}`).join(', ')}), which moves these figures on its own.`);
    const sp = [...new Set([...(o.now.special || []), ...(o.before.special || [])])].sort();
    if (sp.length) out.push(`These averages count the short special session${sp.length > 1 ? 's' : ''} on ${sp.map(fmt.dayMonth).join(' and ')}; Signals leaves ${sp.length > 1 ? 'them' : 'it'} out, so its 45-day average differs slightly.`);
    return out;
  }
  // [{what, now, level}]
  function cmdLevels(where, nse, o) {
    const out = [];
    if (nse && isNum(nse.prev)) {
      out.push({ what: 'NSE’s share of all options premium', now: `${pc1(nse.share)}, was ${pc1(nse.prev)}`,
        level: nse.key === 'HOLDING' ? `Rising from ${pc1(nse.prev + NSE_MOVE)}, 1 point above the 20 sessions before` : `${nse.key === 'RISING' ? 'Up' : 'Down'} ${num(Math.abs(nse.move) * 100, 1)} points: past the 1-point mark` });
      nse.rows.filter(r => r.k !== 'all' && r.key && r.key !== 'HOLDING').forEach(r => out.push({ what: `NSE’s share in ${r.label.toLowerCase()}`, now: `${pc1(r.share)}, was ${pc1(r.prev)}`,
        level: `${r.key === 'RISING' ? 'Up' : 'Down'} ${num(Math.abs(r.move) * 100, 1)} points: past the 1-point mark` }));
    }
    if (where && where.rows.length > 1) {
      const [a, b] = where.rows;
      out.push({ what: `${cname(b.k)} overtakes ${lower(a.k)}`, now: `₹${num(a.avg - b.avg, 2)} Cr a day behind`, level: 'When their 45-day averages cross' });
    }
    const next = Object.entries((o && o.next_expiries) || {}).filter(([, d]) => d).sort((x, y) => (x[1] < y[1] ? -1 : 1));
    if (next.length) out.push({ what: 'Next options expiries', now: next.map(([k, d], i) => `${i ? lower(k) : cname(k)} ${fmt.dayMonth(d)}`).join(', '),
      level: 'Gold and silver expiry days have brought about four times a normal day’s options revenue in that metal' });
    return out;
  }

  MCX.revenueModel = { growthOf, paceOf, calendarText, driveOf, baseOf, trendsHead, trendsLevels, nextQuarter, changeOf, whereOf, splitOf, nseOf, cmdHead, windowNotes, cmdLevels, expandDaily, cmdTrendRows, trendsLede, rollingSplit, seasonLede, monthModel, lastSessions, cmdLede, signalPill, cname, lastYear, monthLabel, monthlyRows };
  if (window.MCX_TEST) return;

  // ════════════════════════════════════════════════════════════════════════
  //  Shared
  // ════════════════════════════════════════════════════════════════════════
  const $ = id => document.getElementById(id);
  const cr = (v, dp = 2) => (v === null || v === undefined ? '—' : `₹${num(v, dp)}`);
  const z = v => (v === null || v === undefined ? '—' : `<span${Math.abs(v) >= 1 ? ' class="strong"' : ''}>${v > 0 ? '+' : ''}${num(v, 2)}</span>`);
  const INFO = '<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="M12 11v5"/><path d="M12 8h.01"/></svg>';
  function chg(v, suffix) {
    if (v === null || v === undefined) return '<span class="muted">—</span>';
    if (Math.abs(v) < 0.5) return 'level' + (suffix || '');
    return `<span class="${v > 0 ? 'up' : 'down'}">${v > 0 ? '▲' : '▼'} ${Math.abs(v).toFixed(0)}%</span>${suffix || ''}`;
  }
  // Index moves need two decimals: −2.85%, not −3%
  const chg2 = v => (v === null || v === undefined ? '<span class="muted">—</span>'
    : `<span class="${v > 0 ? 'up' : v < 0 ? 'down' : ''}">${v > 0 ? '▲' : v < 0 ? '▼' : ''} ${num(Math.abs(v), 2)}%</span>`);
  function table(head, rows, opts = {}) {
    return `<div class="table-scroll"><table class="v2-table"><thead><tr>${head.map(h => `<th scope="col">${h}</th>`).join('')}</tr></thead><tbody>`
      + rows.map(r => `<tr${r.cls ? ` class="${r.cls}"` : ''}>${(r.cells || r).map(c => `<td>${c}</td>`).join('')}</tr>`).join('')
      + `</tbody></table></div>${opts.after || ''}`;
  }
  // The kicker ends with the page's freshness label: "data to 8 Dec", amber when behind (MCX.fresh)
  function ledeInto(prefix, kicker, l, dataTo) {
    MCX.fresh.kicker($(prefix + 'Kicker'), kicker, 'revenue', dataTo);
    $(prefix + 'Head').textContent = l ? l.head : 'No data yet.';
    $(prefix + 'Deck').textContent = l ? l.deck : '';
  }
  // Shared by the Revenue and Commodities pages: a question card, its evidence table, the levels table.
  // facts: [answer, key figure, compared with]
  const cardHtml = (Q, facts, err, loaded) => `<span class="sv-c-k">${Q.name}</span><span class="sv-c-q">${Q.q}</span>` + (facts
    ? `<span class="sv-c-a">${facts[0]}</span><span class="sv-c-f">${facts[1]}</span><span class="sv-c-s">${facts[2]}</span>`
    : `<span class="sv-c-a sv-c-a--none">${err ? 'Could not load' : loaded ? 'No reading yet' : 'Loading…'}</span>`);
  const evTable = (head, rows) => `<div class="table-scroll"><table class="v2-table sv-rec"><thead><tr>${head.map(h => `<th scope="col">${h}</th>`).join('')}</tr></thead><tbody>`
    + rows.map(r => `<tr${r.cls ? ` class="${r.cls}"` : ''}><th scope="row">${r.cells[0]}</th>${r.cells.slice(1).map(c => `<td>${c}</td>`).join('')}</tr>`).join('') + '</tbody></table></div>';
  const levelsHtml = lv => '<div class="table-scroll"><table class="v2-table sv-levels"><thead><tr><th scope="col">What would change</th><th scope="col">Now</th><th scope="col">Level</th></tr></thead><tbody>'
    + lv.map(r => `<tr><th scope="row">${esc(r.what)}</th><td>${esc(r.now)}</td><td>${esc(r.level)}</td></tr>`).join('') + '</tbody></table></div>';
  function onResize(el, fn) {
    if (!window.ResizeObserver) return;
    let w = 0, queued = false;
    new ResizeObserver(() => {
      if (queued) return; queued = true;
      requestAnimationFrame(() => { queued = false; if (Math.abs(el.clientWidth - w) > 2) { w = el.clientWidth; fn(); } });
    }).observe(el);
  }

  // Stacked area paths for series (bottom first); xs: pixel x per point
  function stackPaths(f, xs, series, keyOf) {
    const n = xs.length, base = new Array(n).fill(0), out = [];
    series.forEach(sr => {
      const top = base.map((b, i) => b + (sr.vals[i] || 0));
      const up = xs.map((x, i) => `${x.toFixed(1)},${f.y(top[i]).toFixed(1)}`);
      const dn = xs.map((x, i) => `${x.toFixed(1)},${f.y(base[i]).toFixed(1)}`).reverse();
      out.push(`<path d="M${up.join('L')}L${dn.join('L')}Z" class="${keyOf(sr)}"/><path d="M${up.join('L')}" class="c-sep"/>`);
      top.forEach((v, i) => { base[i] = v; });
    });
    return { svg: out.join(''), top: base };
  }
  function quarterTicks(dates, X, f, h) {
    const out = [], seen = new Set();
    // Always mark where the range starts, then each quarter start that has room
    const [y0, m0, d0] = dates[0].split('-').map(Number);
    out.push(V.text(X(0), h - 8, 'c-tick', `${d0} ${['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'][m0 - 1]} ${y0}`, 'start'));
    let lastX = X(0) + 40;
    dates.forEach((d, i) => {
      const [y, m, dd] = d.split('-').map(Number);
      if (![1, 4, 7, 10].includes(m) || dd > 7 || seen.has(y * 100 + m)) return;
      seen.add(y * 100 + m);
      const x = X(i);
      if (x - lastX < 60 || x > f.w - f.pr - 20) return;
      lastX = x;
      out.push(V.text(x, h - 8, 'c-tick', `${['', 'Jan', '', '', 'Apr', '', '', 'Jul', '', '', 'Oct'][m]} ${y}`, x - f.pl < 30 ? 'start' : 'middle'));
    });
    return out.join('');
  }
  function dayTicks(dates, X, f, h) {
    if (!dates.length) return '';
    return V.text(f.pl, h - 8, 'c-tick', fmt.dayMonth(dates[0])) + V.text(f.w - f.pr, h - 8, 'c-tick', fmt.dayMonth(dates[dates.length - 1]), 'end');
  }

  // ?fields=page (api/exchange_dashboard page_fields) sends the daily series by column;
  // back to the full payload's rows: {date, fut, opt, total[, special]}
  function expandDaily(c) {
    if (!c || !c.date) return [];
    const sp = c.special || {};
    return c.date.map((date, i) => Object.assign({ date, fut: c.fut[i], opt: c.opt[i], total: c.total[i] },
      date in sp ? { special: sp[date] } : {}));
  }

  const okay = d => { if (!d.success) throw new Error(d.error || 'No data'); return d; };
  const DRIVE_URL = '/api/commodity_dashboard?view=adr_bridge&grain=quarter';      // the feed Drivers reads
  let EX = null, exLoading = null;
  function loadEx() {
    if (EX) return Promise.resolve(EX);
    if (!exLoading) exLoading = fetchRanged('/api/exchange_dashboard?fields=page').then(d => {
      if (!d.success) throw new Error(d.error || 'No data');
      EX = Object.assign({}, d, { daily_trend: d.daily_trend || expandDaily(d.daily_cols) }); return EX;
    }).finally(() => { exLoading = null; });
    return exLoading;
  }
  // A refresh clears the ranged cache (legacy.js); drop ours with it so the next visit refetches
  MCX.store.on('refresh', () => { EX = null; });

  // ════════════════════════════════════════════════════════════════════════
  //  Trends
  // ════════════════════════════════════════════════════════════════════════
  const TR = { period: MCX.storage.get('mcx.trends.period', 'quarter'), all: false };
  const TR_N = { Q: 63, '1Y': 252, '2Y': 504, Max: 1e9 };

  function trendsSvg(w, daily, n) {
    const roll = rollingSplit(daily, 20).filter(Boolean);
    const pts = roll.slice(-Math.min(n, roll.length));
    if (pts.length < 2) return { svg: '' };
    const compact = w < 520;
    const h = compact ? 240 : 340;
    const vmax = Math.max(...pts.map(p => p.fut + p.opt)) * 1.12;
    const f = V.frame(w, h, vmax, [compact ? 36 : 44, compact ? 8 : 128, 16, 30]);
    const X = i => f.pl + f.iw * i / (pts.length - 1);
    const xs = pts.map((_, i) => X(i));
    const st = stackPaths(f, xs, [{ key: 'fut', vals: pts.map(p => p.fut) }, { key: 'opt', vals: pts.map(p => p.opt) }], s => 'c-' + s.key);
    const last = pts[pts.length - 1], tot = last.fut + last.opt;
    const s = [V.open(w, h, `Revenue per day, 20-session average, futures and options stacked: latest ₹${num(tot, 2)} crore (futures ₹${num(last.fut, 2)}, options ₹${num(last.opt, 2)})`)];
    s.push(V.grid(f, V.niceTicks(vmax, compact ? 3 : 5), v => `₹${num(v, 0)}`));
    s.push(st.svg);
    s.push(`<path d="M${pts.map((p, i) => `${xs[i].toFixed(1)},${f.y(p.fut + p.opt).toFixed(1)}`).join('L')}" class="c-line" style="stroke-width:1.5px"/>`);
    if (!compact) {
      const items = V.spread([{ y: f.y(tot) + 4, s: `Total ₹${num(tot, 2)}`, cls: 'c-label' },
                              { y: f.y(last.fut + last.opt / 2) + 4, s: `Options ₹${num(last.opt, 2)}`, cls: 'c-label2' },
                              { y: f.y(last.fut / 2) + 4, s: `Futures ₹${num(last.fut, 2)}`, cls: 'c-label2' }], 15, f.pt + 4, f.y(0));
      items.forEach(it => s.push(V.text(f.w - f.pr + 12, it.y, it.cls, it.s)));
    }
    s.push(pts.length > 90 ? quarterTicks(pts.map(p => p.date), X, f, h) : dayTicks(pts.map(p => p.date), X, f, h));
    s.push('</svg>');
    const tip = i => `<strong>${fmt.day(pts[i].date)}</strong><br>20-session average ₹${num(pts[i].fut + pts[i].opt, 2)} Cr`
      + `<br><span class="c-tip-sub">futures ₹${num(pts[i].fut, 2)} · options ₹${num(pts[i].opt, 2)}</span>`;
    return { svg: s.join(''), f, xs, tip };
  }

  function renderTrendsChart() {
    const box = $('trChart');
    if (!EX) return;
    const c = trendsSvg(Math.round(box.clientWidth) || 900, EX.daily_trend || [], TR_N[rangeState.trends] || 252);
    box.innerHTML = c.svg;
    if (c.f) V.hover(box, c.f, c.xs, c.tip);
  }

  function periodRows() {
    const ex = EX, cur = ex.current_quarter;
    const base = r => [String(r.trading_days), num(r.avg_fut, 2), num(r.avg_opt, 2), `<strong>${num(r.avg_total, 2)}</strong>`, share(r) === null ? '—' : `${share(r).toFixed(0)}%`];
    if (TR.period === 'year') return { head: ['Year', 'Sessions', 'Futures', 'Options', 'Total', 'Options share', 'vs year before'],
      rows: ex.fy_summary.map(r => [esc(r.fy) + (r.fy === ex.current_fy ? ' <span class="muted">to date</span>' : ''), ...base(r), chg(r.yoy_total)]) };
    if (TR.period === 'month') {
      // The 6-month average row has no change columns: it is what "vs 6 months" compares with.
      const { months, avg } = monthlyRows(ex.monthly);
      return { head: ['Month', 'Sessions', 'Futures', 'Options', 'Total', 'Options share', 'vs month before', 'vs 6 months'],
        rows: months.map((r, i) => [monthLabel(r) + (i === 0 ? ' <span class="muted">to date</span>' : ''), ...base(r), chg(r.mom_total), chg(r.mo6m_total)]),
        foot: avg ? { cls: 'row-sep', cells: [monthLabel(avg), ...base(avg), chg(null), chg(null)] } : null };
    }
    if (TR.period === 'week') return { head: ['Window', 'Sessions', 'Futures', 'Options', 'Total', 'Options share', 'vs week before', 'vs 10 weeks'],
      rows: ex.weekly.map(r => [esc(String(r.label).replace('Trading Days', 'sessions')), ...base(r), chg(r.wow_total), chg(r.wo10w_total)]) };
    return { head: ['Quarter', 'Sessions', 'Futures', 'Options', 'Total', 'Options share', 'vs quarter before', 'vs a year before'],
      rows: ex.quarterly.map(r => [esc(r.quarter) + (r.quarter === cur ? ' <span class="muted">to date</span>' : ''), ...base(r), chg(r.qoq_total), chg(r.yoy_total)]) };
  }

  function renderPeriod() {
    const box = $('trPeriod');
    if (!EX) return;
    const { head, rows, foot } = periodRows();
    const cap = { quarter: 8, month: 12 }[TR.period];
    const shown = (cap && !TR.all ? rows.slice(0, cap) : rows).concat(foot ? [foot] : []);
    const more = cap && rows.length > cap ? `<button type="button" class="more-btn" id="trMore">${TR.all ? 'Show fewer' : `Show all ${rows.length}`}</button>` : '';
    box.innerHTML = table(head, shown, { after: more });
    document.querySelectorAll('#trSeg button').forEach(b => { b.setAttribute('aria-pressed', String(b.dataset.period === TR.period)); });
    const m = $('trMore'); if (m) m.addEventListener('click', () => { TR.all = !TR.all; renderPeriod(); });
  }

  // ── The page: four question cards, the evidence for one, and the levels to watch ──
  const RV = { sel: 'pace', ex: null, drv: null, err: {}, q: {} };
  const RVQ = {
    growth: { name: 'Growth', q: 'How fast is it growing?', feed: 'ex' },
    pace: { name: 'Pace', q: 'Is it still growing?', feed: 'ex' },
    drive: { name: 'Source', q: 'What made it grow?', feed: 'drv' },
    base: { name: 'Comparison', q: 'Does the comparison get harder?', feed: 'ex' },
  };
  const rvCards = MCX.ui.tabCards({ list: 'trCards', panel: 'trPanel', flow: 'trFlow', prefix: 'trTab-', ids: Object.keys(RVQ), pick: id => { RV.sel = id; renderRvCards(); renderRvPanel(); } });
  const rvQuestion = id => (id === 'drive' && RV.q.drive && !RV.q.drive.up && !RV.q.drive.flat ? 'What pulled it down?' : RVQ[id].q);
  const RVCARD = {
    growth: g => [g.answer, `₹${num(g.avg, 2)} Cr a day ${g.young ? `in ${esc(g.q)}` : 'this quarter'}`, g.qoq === null ? '' : cap(versus(g.qoq, esc(g.prev)))],
    pace: p => [p.answer, `₹${num(p.a10, 2)} Cr a day, last 10 days`, `45-day average ₹${num(p.a45, 2)} Cr`],
    drive: d => [d.answer, `${cap(DRIVE[d.top.k][2])} ${sgn(d.top.v)} Cr a day`, cap(d.rest.map(x => `${DRIVE[x.k][2]} ${sgn(x.v)} Cr`).join(', '))],
    base: b => [b.answer, `${esc(b.next.vs)} averaged ₹${num(b.next.base, 2)} Cr`, `${esc(b.cur.vs)} was ₹${num(b.cur.base, 2)} Cr` + (b.next.at45 === null ? '' : `. Growth would be ${growthPct(b.next.at45)} at the 45-day pace, ${growthPct(b.next.at10)} at the 10-day pace`)],
  };
  const renderRvCards = () => rvCards.draw(RV.sel, id => cardHtml(Object.assign({}, RVQ[id], { q: rvQuestion(id) }), RV.q[id] && RVCARD[id](RV.q[id]), RV.err[RVQ[id].feed], RV[RVQ[id].feed]));

  const trailHtml = ex => (ex.trailing || []).map(r => `<div class="avg"><div class="avg-label">Last ${r.trading_days} sessions</div>`
      + `<div class="avg-value">${cr(r.avg_total)}<small>Cr</small></div><div class="avg-meta">${chg(r.chg_total, ` vs the ${r.trading_days} before`)}</div>`
      + `<div class="avg-base">Options ${share(r).toFixed(0)}% of revenue</div></div>`).join('');
  // [what it reads, under the chart, beside it]
  const RVP = {
    pace(p) {
      const up = p.chg >= 0;
      return [`The 45-day average is <strong>₹${num(p.a45, 2)} Cr</strong> a day, ${num(Math.abs(p.chg), 1)}% ${up ? 'above' : 'below'} 20 trading days ago. The last 10 days averaged ₹${num(p.a10, 2)} Cr, ${versus(p.gap, 'the 45-day average')}. ${calendarText(p)}`,
        '<div class="legend"><span><i class="sw sw--line"></i>45-day average</span><span><i class="sw sw--typical"></i>10-day average</span><span><i class="sw sw--band"></i>Trend falling</span></div>'
        + '<p class="note">Rising means the 45-day average is above its level 20 trading days ago, the rule <a href="#/signals/overview">Signals</a> uses. The usual pattern within a month is in <a href="#/revenue/seasonality">Seasonality</a>.</p>',
        `<h3 id="trTrailTitle">Trailing averages</h3><p class="sec-sub">Each window against the same number of sessions just before it</p><div class="trail-grid" id="trTrail">${trailHtml(RV.ex)}</div>`];
    },
    drive(d) {
      const verb = v => (near0(v) ? 'made no difference' : `${v > 0 ? 'added' : 'took off'} <strong>₹${num(Math.abs(v), 2)} Cr</strong>`);
      const part = d.then.like_for_like, vol = d.groups.reduce((a, r) => a + r.vol, 0), price = d.groups.reduce((a, r) => a + r.price, 0), g = RV.q.growth;
      const sameQ = g && g.q === d.now.label;
      return [`Revenue is ₹${num(Math.abs(d.total), 2)} Cr a day ${d.total >= 0 ? 'higher' : 'lower'} than a year ago. ${d.vol >= 0 ? 'More' : 'Less'} options trading ${verb(d.vol)}, ${d.price >= 0 ? 'richer' : 'thinner'} premium ${verb(d.price)} and futures ${verb(d.fut)}.`,
        '<div class="legend"><span><i class="sw sw--trade"></i>Trading</span><span><i class="sw sw--prem"></i>Premium</span><span><i class="sw sw--fut"></i>Futures</span></div><p class="note">Effect on average daily revenue, ₹ crore. Trading is the contract value of options traded; premium is what an option costs for each rupee of it. <a href="#/revenue/drivers">Drivers</a> has every week, month and quarter.</p>',
        `<h3>By commodity</h3><p class="sec-sub">Average daily revenue, ₹ crore: ${esc(d.now.label)}${d.now.partial ? ' to date' : ''} against ${part ? `the first ${d.then.sessions} sessions of ` : ''}${esc(d.then.label)}</p>`
        + evTable(['Commodity', 'A year ago', 'Now', 'Change'], d.groups.map(r => ({ cells: [esc(r.label), num(r.then, 2), num(r.now, 2), sgn(r.total)] }))
          .concat({ cls: 'total', cells: ['All revenue', num(d.then.adr, 2), num(d.now.adr, 2), sgn(d.total)] }))
        + `<p class="note">${part && sameQ ? `<strong>Like for like.</strong> This compares the first ${d.then.sessions} sessions of each quarter, ${growthPct((d.now.adr / d.then.adr - 1) * 100)}. The Growth card’s ${growthPct(g.yoy)} is against the whole of ${esc(d.then.label)}. ` : ''}`
        + `The bars’ trading effects add up to <span class="nw">${sgn(vol)} Cr</span> and premium to <span class="nw">${sgn(price)} Cr</span>. The rest of the totals is trading moving between commodities whose options cost differently.</p>`];
    },
    base(b) {
      const n = b.next, paceText = n.at45 === null ? '' : ` If revenue held at the last 45 days’ pace, growth on a year ago would be <strong>${growthPct(n.at45)}</strong> in ${esc(n.q)}; at the last 10 days’ pace, <strong>${growthPct(n.at10)}</strong>.`;
      return [`${esc(b.cur.q)} is measured against ₹${num(b.cur.base, 2)} Cr a day. ${esc(n.q)} will be measured against ${esc(n.vs)}, which averaged ₹${num(n.base, 2)} Cr.${paceText}`,
        `<div class="legend"><span><i class="sw sw--bar"></i>Quarter average</span><span><i class="sw sw--prem"></i>Next quarter’s base</span>${n.at45 === null ? '' : '<span><i class="sw sw--line"></i>45-day pace</span><span><i class="sw sw--typical"></i>10-day pace</span>'}</div><p class="note">Average daily revenue by quarter, ₹ crore. The latest is to date.</p>`,
        '<h3>What each quarter is measured against</h3><p class="sec-sub">Growth on a year ago if revenue held at today’s pace</p>'
        + evTable(['Quarter', 'A year earlier', 'At 45-day pace', 'At 10-day pace'], [{ cells: [`${esc(b.cur.q)}<small>so far</small>`, `₹${num(b.cur.base, 2)}`, `${growthPct(b.cur.yoy)}<small>actual</small>`, '—'] }]
          .concat(b.rows.map(r => ({ cells: [esc(r.q), `₹${num(r.base, 2)}`, r.at45 === null ? '—' : growthPct(r.at45), r.at10 === null ? '—' : growthPct(r.at10)] }))))
        + '<p class="note"><strong>Arithmetic, not a forecast.</strong> It sets today’s averages against known quarters, to show how much of a change in the growth rate would come from the comparison alone.</p>'];
    },
  };
  function renderRvPanel() {
    const id = RV.sel, Q = RVQ[id], d = RV.q[id], ev = $('trEv'), own = id === 'growth' && !!d;
    $('trPanel').setAttribute('aria-labelledby', 'trTab-' + id);
    $('trGrowth').hidden = !own;
    ev.hidden = own;
    if (own) {
      const l = trendsLede(RV.ex.quarterly);
      $('trGrowthText').textContent = l ? `${l.head} ${l.deck}` : '';
      renderTrendsChart(); renderPeriod();
    } else if (!d) {
      ev.innerHTML = `<h2>${rvQuestion(id)}</h2><div id="trEvFail"></div>`;
      if (RV.err[Q.feed]) MCX.ui.fail($('trEvFail'), Q.feed === 'drv' ? 'what moved revenue' : 'revenue', RV.err[Q.feed], mountTrends);
      else $('trEvFail').innerHTML = `<p class="note">${RV[Q.feed] ? 'There is not enough data for this yet.' : 'Loading…'}</p>`;
    } else {
      const [text, under, side] = RVP[id](d);
      ev.innerHTML = `<div class="sv-ev"><div><h2>${rvQuestion(id)}</h2><p class="sv-text">${text}</p><div class="chart-box" id="trEvChart"></div>${under}</div><div>${side}</div></div>`;
      drawRvEv();
    }
  }
  function drawRvEv() {
    const box = $('trEvChart'), id = RV.sel, d = RV.q[id];
    if (!box || !box.clientWidth || !d) return;
    const w = Math.round(box.clientWidth);
    if (id === 'pace') MCX.trend.chart(box, w, d.rows);
    else if (id === 'drive') box.innerHTML = effectBars(w, d.groups.filter(r => Math.max(Math.abs(r.vol), Math.abs(r.price), Math.abs(r.fut)) >= 0.05).map(r => ({ name: r.label, vals: [[r.vol, 'c-trade'], [r.price, 'c-prem'], [r.fut, 'c-fut']] })),
      'Effect on average daily revenue against a year ago, by commodity, ₹ crore', ['trading', 'premium', 'futures']);
    else if (id === 'base') box.innerHTML = baseSvg(w, RV.ex.quarterly.slice(0, 8).reverse(), d, RV.q.pace);
  }
  // The last eight quarters, next quarter's base picked out, and today's two paces across them
  function baseSvg(w, qs, b, p) {
    const h = 230, compact = w < 440, max = Math.max(...qs.map(q => q.avg_total), p ? p.a45 : 0, p ? p.a10 : 0), f = V.frame(w, h, max * 1.12, [36, compact || !p ? 8 : 100, 12, 40]);
    const step = f.iw / qs.length, bw = Math.min(44, step * 0.66), vals = [], s = [V.open(w, h, `Average daily revenue by quarter, ₹ crore: ${qs.map(q => `${q.quarter} ${num(q.avg_total, 2)}`).join(', ')}. Next quarter is measured against ${b.next.vs}`)];
    s.push(V.grid(f, V.niceTicks(max * 1.12, 4), v => `₹${num(v, 0)}`));
    qs.forEach((q, i) => {
      const x = f.pl + step * i + step / 2, y = f.y(q.avg_total), [a, c] = q.quarter.split(' ');
      s.push(`<rect x="${(x - bw / 2).toFixed(1)}" y="${y.toFixed(1)}" width="${bw.toFixed(1)}" height="${(f.y(0) - y).toFixed(1)}" rx="2" class="${q.quarter === b.next.vs ? 'c-prem' : 'c-bar'}"/>`);
      vals.push(V.text(x, y - 5, 'c-tick c-halo', num(q.avg_total, 1), 'middle'));
      s.push(V.text(x, h - 22, 'c-tick', a, 'middle'), V.text(x, h - 8, 'c-tick', c, 'middle'));
    });
    if (p) {
      const lines = [[p.a45, 'c-line', `45-day ₹${num(p.a45, 1)}`, 'c-label'], [p.a10, 'c-typical', `10-day ₹${num(p.a10, 1)}`, 'c-label2']];
      lines.forEach(l => s.push(`<line x1="${f.pl}" x2="${f.w - f.pr}" y1="${f.y(l[0]).toFixed(1)}" y2="${f.y(l[0]).toFixed(1)}" class="${l[1]}"/>`));
      if (!compact) V.spread(lines.map(l => ({ y: f.y(l[0]) + 4, s: l[2], cls: l[3] })), 15, f.pt + 4, f.y(0)).forEach(t => s.push(V.text(f.w - f.pr + 8, t.y, t.cls, t.s)));
    }
    return s.concat(vals).join('') + '</svg>';      // values last, so the pace lines never cross them
  }

  function readRv() {
    const x = RV.ex, pace = x ? paceOf(x.daily_trend, x.calendar_10v45) : null;
    RV.q = { growth: x ? growthOf(x.quarterly) : null, pace, drive: RV.drv ? driveOf(RV.drv) : null, base: x ? baseOf(x.quarterly, pace) : null };
  }
  function renderRvHead() {
    const x = RV.ex, { growth, pace, base } = RV.q, l = trendsHead(growth, pace, base) || (x && trendsLede(x.quarterly));
    if (x) MCX.fresh.kicker($('trKicker'), 'Revenue', 'revenue', x.latest_day && x.latest_day.date); else $('trKicker').textContent = 'Revenue';
    $('trHead').textContent = l ? l.head : RV.err.ex ? 'Revenue could not be loaded.' : 'No revenue data yet.';
    $('trDeck').textContent = l ? l.deck : '';
    const lv = x ? trendsLevels(pace, x.month_profile) : [];
    $('trLevelsSec').hidden = !lv.length;
    $('trLevels').innerHTML = levelsHtml(lv);
  }
  // Two feeds: revenue fills the headline, three cards and the levels; the yearly drivers fill one card
  function mountTrends() {
    const again = Object.keys(RV.err).length > 0;
    RV.err = {};
    if (again) { renderRvCards(); renderRvPanel(); }      // Retry: “Loading…” at once, not the old error
    const part = (k, pr, done) => pr.then(d => { RV[k] = d; }).catch(e => { RV[k] = null; RV.err[k] = e.message || String(e); }).then(() => { readRv(); renderRvCards(); renderRvPanel(); if (done) done(); });
    return Promise.all([part('ex', loadEx(), renderRvHead), part('drv', fetchRanged(DRIVE_URL).then(okay))]);
  }

  // ════════════════════════════════════════════════════════════════════════
  //  Seasonality
  // ════════════════════════════════════════════════════════════════════════
  function weekdaySvg(w, rows) {
    const compact = w < 520;
    const h = compact ? 220 : 280;
    const vmax = Math.max(...rows.map(r => Math.max(r.cur_total || 0, r.prev_total || 0))) * 1.18;
    const f = V.frame(w, h, vmax, [compact ? 36 : 44, 8, 22, 40]);
    const bw = f.iw / rows.length, bwid = Math.min(bw * 0.5, 80);
    const s = [V.open(w, h, 'Average revenue by weekday this quarter, futures and options stacked, with last quarter marked: '
      + rows.map(r => `${r.day} ₹${num(r.cur_total, 2)} crore (last quarter ₹${num(r.prev_total, 2)})`).join(', '))];
    s.push(V.grid(f, V.niceTicks(vmax, compact ? 3 : 4), v => `₹${num(v, 0)}`));
    rows.forEach((r, i) => {
      const x = f.pl + bw * i + (bw - bwid) / 2, cx = x + bwid / 2, yf = f.y(r.cur_fut);
      s.push(`<g><title>${esc(r.day)}, ${esc(r.cur_q)}: ₹${num(r.cur_total, 2)} Cr (futures ₹${num(r.cur_fut, 2)}, options ₹${num(r.cur_opt, 2)}); ${esc(r.prev_q)} ₹${num(r.prev_total, 2)}</title>`
        + `<rect x="${x.toFixed(1)}" y="${yf.toFixed(1)}" width="${bwid.toFixed(1)}" height="${(f.y(0) - yf).toFixed(1)}" class="c-fut"/>`
        + `<path d="${V.barPath(x, f.y(r.cur_total), yf - 2, bwid, 3)}" class="c-opt"/></g>`);
      if (r.prev_total) { const yp = f.y(r.prev_total); s.push(`<line x1="${(x - 6).toFixed(1)}" x2="${(x + bwid + 6).toFixed(1)}" y1="${yp.toFixed(1)}" y2="${yp.toFixed(1)}" class="c-typical" style="stroke-width:2px"/>`); }
      s.push(V.text(cx, f.y(r.cur_total) - 7, 'c-label', `₹${num(r.cur_total, 2)}`, 'middle', true));
      s.push(V.text(cx, f.y(0) + 18, 'c-label', esc(compact ? String(r.day).slice(0, 3) : r.day), 'middle'));
    });
    s.push('</svg>');
    return s.join('');
  }

  // Last n sessions as bars, futures and options stacked, weeks set apart by a gap, with the
  // average (special sessions left out) as a dashed line. A special session is a grey bar.
  const LAST_N = 20;
  function lastSvg(w, m) {
    const rows = m.rows, compact = w < 560, h = compact ? 230 : 290;
    const vmax = Math.max(...rows.map(r => r.total), m.avg || 0) * 1.14;
    const f = V.frame(w, h, vmax, [compact ? 36 : 44, 8, 20, 44]);
    const GAP = 0.6, before = [];
    rows.reduce((g, r, i) => { before[i] = g + (r.newWeek ? 1 : 0); return before[i]; }, 0);
    const slot = f.iw / (rows.length + GAP * before[rows.length - 1]);
    const bwid = slot * 0.74, X = i => f.pl + slot * (i + GAP * before[i]) + (slot - bwid) / 2;
    const xs = rows.map((_, i) => X(i) + bwid / 2);
    const s = [V.open(w, h, `Revenue in each of the last ${rows.length} sessions, futures and options stacked`
      + (m.avg ? `, average ₹${num(m.avg, 2)} crore: ` : ': ') + rows.map(r => `${fmt.day(r.date)} ₹${num(r.total, 2)}`).join(', '))];
    s.push(V.grid(f, V.niceTicks(vmax, compact ? 3 : 4), v => `₹${num(v, 0)}`));
    const showVal = slot >= 34;
    rows.forEach((r, i) => {
      const x = X(i), cx = xs[i];
      if (r.special) {
        s.push(`<path d="${V.barPath(x, f.y(r.total), f.y(0), bwid, 2)}" class="c-bar"/>`);
      } else {
        const yf = f.y(r.fut);
        s.push(`<rect x="${x.toFixed(1)}" y="${yf.toFixed(1)}" width="${bwid.toFixed(1)}" height="${(f.y(0) - yf).toFixed(1)}" class="c-fut"/>`
          + `<path d="${V.barPath(x, f.y(r.total), yf - 1, bwid, 2)}" class="c-opt"/>`);
      }
      if (showVal) s.push(V.text(cx, f.y(r.total) - 6, 'c-label2', num(r.total, 1), 'middle', true));
      const wd = fmt.weekday(r.date);
      s.push(V.text(cx, f.h - f.pb + 18, 'c-label', compact ? wd.charAt(0) : wd, 'middle'));
      const dd = +r.date.slice(8), first = i === 0 || r.date.slice(5, 7) !== rows[i - 1].date.slice(5, 7);
      if (!compact) s.push(V.text(cx, f.h - f.pb + 34, 'c-label3', first ? fmt.dayMonth(r.date) : String(dd), 'middle'));
      else if (i === 0 || r.newWeek) s.push(V.text(cx, f.h - f.pb + 34, 'c-label3', String(dd), 'middle'));
    });
    if (m.avg) {
      const ya = f.y(m.avg);
      s.push(`<line x1="${f.pl}" x2="${f.w - f.pr}" y1="${ya.toFixed(1)}" y2="${ya.toFixed(1)}" class="c-typical" style="stroke-width:2px"/>`);
    }
    s.push('</svg>');
    const tip = i => {
      const r = rows[i];
      if (r.special) return `<strong>${fmt.day(r.date)}</strong><br>₹${num(r.total, 2)} Cr<br><span class="c-tip-sub">${esc(r.special)}; left out of the average</span>`;
      const d = m.avg ? (r.total / m.avg - 1) * 100 : null;
      return `<strong>${fmt.day(r.date)}</strong><br>₹${num(r.total, 2)} Cr`
        + (d === null ? '' : ` · ${d >= 0 ? '+' : '−'}${Math.abs(d).toFixed(0)}% vs average`)
        + `<br><span class="c-tip-sub">futures ₹${num(r.fut, 2)} · options ₹${num(r.opt, 2)}</span>`;
    };
    return { svg: s.join(''), f, xs, tip };
  }

  function renderLast() {
    const box = $('seLastChart');
    const m = lastSessions(EX.daily_trend, LAST_N);
    if (!m) { box.innerHTML = '<p class="muted">No sessions yet.</p>'; return; }
    $('seLastTitle').textContent = `Last ${m.rows.length} sessions`;
    $('seLastLede').textContent = m.head;
    const c = lastSvg(Math.round(box.clientWidth) || 800, m);
    box.innerHTML = c.svg;
    V.hover(box, c.f, c.xs, c.tip);
    $('seLastLegend').innerHTML = '<span><i class="sw sw--fut"></i>Futures</span><span><i class="sw sw--opt"></i>Options</span>'
      + (m.avg ? `<span><i class="sw sw--typical"></i>Average ₹${num(m.avg, 2)} Cr</span>` : '')
      + (m.rows.some(r => r.special) ? '<span><i class="sw sw--bar"></i>Special session, left out of the average</span>' : '');
    $('seLastTable').innerHTML = table(['Session', 'Futures', 'Options', 'Total', 'vs average'],
      m.rows.slice().reverse().map(r => [fmt.day(r.date) + (r.special ? ' <span class="muted">special</span>' : ''),
        cr(r.fut), cr(r.opt), `<strong>${cr(r.total)}</strong>`,
        r.special || !m.avg ? '<span class="muted">—</span>' : chg((r.total / m.avg - 1) * 100)]));
  }

  function renderSeason() {
    const ex = EX, q = ex.quarter_dow || [], d = ex.day_of_week || [];
    ledeInto('se', 'Revenue by weekday', seasonLede(q, d), ex.latest_day && ex.latest_day.date);
    const box = $('seChart');
    if (q.length) {
      box.innerHTML = weekdaySvg(Math.round(box.clientWidth) || 800, q);
      $('seLegend').innerHTML = `<span><i class="sw sw--fut"></i>Futures, ${esc(q[0].cur_q)}</span><span><i class="sw sw--opt"></i>Options, ${esc(q[0].cur_q)}</span>`
        + `<span><i class="sw sw--typical"></i>${esc(q[0].prev_q)} average</span>`;
    }
    $('seRecent').innerHTML = table(['Weekday', 'Latest', '3-week average', 'Latest vs 3 weeks', '10-week average', 'Latest vs 10 weeks', 'Options share'],
      d.map(r => [esc(r.day), `${cr(r.latest_total)}<small>${fmt.dayMonth(r.latest_date)}</small>`, cr(r.avg3_total), chg(r.var3_total), cr(r.avg10_total), chg(r.var10_total),
                  r.avg10_total ? `${(r.avg10_opt / r.avg10_total * 100).toFixed(0)}%` : '—']));
    if (q.length) {
      $('seQuarterSub').textContent = `Average revenue per session on each weekday: ${q[0].cur_q} so far, ${q[0].prev_q}, and ${q[0].yoy_q} a year earlier`;
      $('seQuarter').innerHTML = table(['Weekday', esc(q[0].cur_q), esc(q[0].prev_q), esc(q[0].yoy_q), `vs ${esc(q[0].prev_q)}`, `vs ${esc(q[0].yoy_q)}`],
        q.map(r => [esc(r.day), `<strong>${cr(r.cur_total)}</strong>`, cr(r.prev_total), cr(r.yoy_total), chg(r.qoq_total), chg(r.yoy_total_pct)]));
    }
    renderLast();
    renderMonth();
  }

  // Within the month: % above / below the month's average session per part of the month.
  // Colour carries the verdict: green / red when the 95% range clears the average, grey
  // when it does not (the ranges themselves are in the table). Today's column is shaded.
  const pctv = v => (v - 1) * 100;
  // signed whole percent, rounded before the sign so -0.3% reads 0%
  const spct = v => { const k = Math.round(pctv(v)); return k === 0 ? '0%' : `${k > 0 ? '+' : '−'}${Math.abs(k)}%`; };
  // E-3 -> "3 before" (phone "−3"), E0 -> "Expiry", E+1 -> "1 after"; 11-15 -> "11–15"
  const bucketName = (b, compact) => {
    if (!/^E/.test(b)) return b === '26-end' ? '26–end' : b.replace('-', '–');
    const n = +b.slice(1);
    if (n === 0) return 'Expiry';
    return compact ? `${n < 0 ? '−' : '+'}${Math.abs(n)}` : `${Math.abs(n)} ${n < 0 ? 'before' : 'after'}`;
  };
  const sentenceCase = t => t.charAt(0).toUpperCase() + t.slice(1);
  const bucketLong = b => (/^E/.test(b) ? sentenceCase(expName(b)) : `Days ${bucketName(b)}`);
  const tone = r => (r.lo === null || r.lo === undefined ? 'c-bar' : r.lo > 1 ? 'c-up' : r.hi < 1 ? 'c-down' : 'c-bar');
  // rows: summary rows; today: today's bucket; dates: {bucket: iso} for a second label line
  function monthSvg(w, rows, today, dates, todayIso, label) {
    const compact = w < 560, h = compact ? 210 : 240;
    const vals = rows.map(r => pctv(r.mean));
    const vmax = Math.max(6, ...vals) * 1.3, vmin = Math.min(-6, ...vals) * 1.3;
    const f = V.frame(w, h, vmax, [compact ? 36 : 44, 8, 8, dates ? 44 : 28], vmin);
    const bw = f.iw / rows.length, bwid = Math.min(bw * 0.6, 56);
    const s = [V.open(w, h, `${label}: ` + rows.map(r => `${bucketName(r.bucket)} ${spct(r.mean)}`).join(', '))];
    s.push(V.grid(f, V.niceTicks(vmax, 2, vmin), v => `${v > 0 ? '+' : ''}${num(v, 0)}%`));
    const y0 = f.y(0);
    rows.forEach((r, i) => {
      if (r.bucket !== today) return;
      s.push(`<rect x="${(f.pl + bw * i + 2).toFixed(1)}" y="${f.pt}" width="${(bw - 4).toFixed(1)}" height="${(f.h - f.pt - 2).toFixed(1)}" rx="6" class="c-today"/>`);
    });
    s.push(`<line x1="${f.pl}" x2="${f.w - f.pr}" y1="${y0.toFixed(1)}" y2="${y0.toFixed(1)}" class="c-axis"/>`);
    rows.forEach((r, i) => {
      const x = f.pl + bw * i + (bw - bwid) / 2, cx = x + bwid / 2, v = pctv(r.mean), yv = f.y(v);
      const ci = r.lo === null ? '' : `; 95% range ${spct(r.lo)} to ${spct(r.hi)}`;
      s.push(`<g><title>${esc(bucketLong(r.bucket))}: ${spct(r.mean)} against the month\'s average session${ci} (${r.n_days} sessions over ${r.n_months} months)</title>`
        + `<rect x="${x.toFixed(1)}" y="${Math.min(yv, y0).toFixed(1)}" width="${bwid.toFixed(1)}" height="${Math.max(1, Math.abs(y0 - yv)).toFixed(1)}" rx="2" class="${tone(r)}"/></g>`);
      s.push(V.text(cx, v >= 0 ? yv - 6 : yv + 15, 'c-label2', compact ? spct(r.mean).replace('%', '') : spct(r.mean), 'middle'));   // phone: the axis carries the %
      const isToday = r.bucket === today;
      s.push(V.text(cx, f.h - f.pb + 18, 'c-label', esc(bucketName(r.bucket, compact)), 'middle'));
      const d = dates && dates[r.bucket];
      const sub = isToday ? 'Today' : d ? (compact ? String(+d.slice(8)) : `${fmt.weekday(d)} ${+d.slice(8)}`) : '';
      if (sub) s.push(V.text(cx, f.h - f.pb + 34, isToday ? 'c-label' : 'c-label3', sub, 'middle'));
    });
    s.push('</svg>');
    return s.join('');
  }

  function renderMonth() {
    const p = EX && EX.month_profile, box = $('seMonthChart'), eb = $('seExpChart');
    if (!box) return;
    if (!p) { box.innerHTML = eb.innerHTML = '<p class="muted">Not enough complete months yet.</p>'; return; }
    const base = EX.avg_45d && EX.avg_45d.avg_total;
    const m = monthModel(p, base);
    $('seMonthLede').textContent = m ? m.head : '';
    $('seMonthStats').innerHTML = m ? m.stats.map(t => `<div class="stat"><div class="stat-label">${esc(t.label)}</div>`
      + `<div class="stat-value${t.tone ? ' ' + t.tone : ''}">${esc(t.value)}</div><div class="stat-sub">${esc(t.sub || '')}</div></div>`).join('') : '';
    const dates = {};
    (p.window || []).forEach(x => { dates[x.bucket] = x.date; });
    const e0 = dates.E0;
    $('seExpCap').textContent = e0 ? `Around the ${fmt.dayMonth(e0)} crude oil options expiry` : 'Around the crude oil options expiry';
    eb.innerHTML = monthSvg(Math.round(eb.clientWidth) || 800, p.expiry, p.today_expiry, dates, p.today,
      'Revenue in each session around the crude oil options expiry against the month\'s average session');
    box.innerHTML = monthSvg(Math.round(box.clientWidth) || 800, p.cal, p.today_cal, null, p.today,
      'Revenue in each part of the month by date against the month\'s average session');
    $('seExpLegend').innerHTML = '<span><i class="sw sw--up"></i>Clearly above the month\'s average</span>'
      + '<span><i class="sw sw--down"></i>Clearly below</span><span><i class="sw sw--bar"></i>Within normal variation</span>'
      + '<span><i class="sw sw--today"></i>Today</span>';
    $('seMonthNote').textContent = m ? m.calNote : '';
    $('seMonthMethod').textContent = m ? `${m.method} “Clearly” means the 95% range across months stays on one side of the average.` : '';
    const row = r => [esc(bucketLong(r.bucket)), chg(pctv(r.mean)),
      r.lo === null ? '—' : `${spct(r.lo)} to ${spct(r.hi)}`,
      String(r.n_days), String(r.n_months)];
    $('seMonthTable').innerHTML = table(['Part of the month', 'Against the month\'s average session', '95% range', 'Sessions', 'Months'],
      [...p.expiry.map(row), ...p.cal.map((r, i) => ({ cells: row(r), cls: i === 0 ? 'row-sep' : '' }))]);
  }

  function mountSeason() {
    loadEx().then(renderSeason).catch(e => MCX.ui.failPage('se', { title: 'Revenue by weekday', box: $('seChart'), what: 'the weekday figures', err: e, retry: mountSeason }));
  }

  // ════════════════════════════════════════════════════════════════════════
  //  Commodities
  // ════════════════════════════════════════════════════════════════════════
  const STACK = ['GOLD', 'SILVER', 'CRUDEOIL', 'NATURALGAS', 'COPPER', 'OTHERS'];
  const SECTORS = [['bullion_pct', 'BULLION', 'Bullion'], ['energy_pct', 'ENERGY', 'Energy'], ['base_metals_pct', 'BASE', 'Base metals']];
  const INDICES = [['MCXBULLDEX', 'BULLION', 'Bullion'], ['MCXENRGDEX', 'ENERGY', 'Energy'], ['MCXMETLDEX', 'BASE', 'Base metal'], ['MCXCOMPDEX', 'COMPOSITE', 'Composite']];
  const CM = { dash: null, sig: null, mom: null, ico: null, nse: null, err: {}, q: {}, sel: 'change', table: MCX.storage.get('mcx.cmd.table', 'quarter') };
  // One read per visit: the longest chip's sessions (2Y); the chips slice it here, as the
  // server's ?range= did (the last N sessions of the same series). Tables don't depend on range.
  const dashUrl = () => '/api/commodity_dashboard?range=2Y';
  function cmdTrendRows(rows, key) { return (rows || []).slice(-(RANGE_TRADING_DAYS[key] || RANGE_TRADING_DAYS['60D'])); }
  const sigUrl = key => '/api/commodities?view=signals&range=' + encodeURIComponent(rangeState[key] || '60D');
  const icoUrl = () => '/api/commodities?view=icomdex&range=' + encodeURIComponent(rangeState.icomdex || '60D');
  const sw = k => `<i class="sw k-${k}"></i>`;

  function cmdSvg(w, data) {
    const trend = cmdTrendRows(data.daily_trend, rangeState.cmdTrend || '60D');
    const keys = STACK.filter(k => (data.commodities || []).includes(k));
    if (trend.length < 2) return { svg: '' };
    const compact = w < 520;
    const h = compact ? 240 : 320;
    // Long ranges: 5-session average so the stack reads; short ranges: each day
    const smooth = trend.length > 90 ? 5 : 1;
    const pts = trend.map((t, i) => {
      if (i < smooth - 1) return null;
      const win = trend.slice(i - smooth + 1, i + 1), o = { date: t.date };
      keys.forEach(k => { o[k] = win.reduce((a, x) => a + (x[k] || 0), 0) / smooth; });
      return o;
    }).filter(Boolean);
    const tot = pts.map(p => keys.reduce((a, k) => a + p[k], 0));
    const vmax = Math.max(...tot) * 1.1;
    const f = V.frame(w, h, vmax, [compact ? 36 : 44, compact ? 8 : 118, 14, 30]);
    const X = i => f.pl + f.iw * i / (pts.length - 1);
    const xs = pts.map((_, i) => X(i));
    const st = stackPaths(f, xs, keys.map(k => ({ key: k, vals: pts.map(p => p[k]) })), s => 'k-' + s.key);
    const s = [V.open(w, h, `Revenue per day by commodity${smooth > 1 ? ', 5-session average' : ''}: latest `
      + keys.map(k => `${cname(k)} ₹${num(pts[pts.length - 1][k], 2)} crore`).join(', '))];
    s.push(V.grid(f, V.niceTicks(vmax, compact ? 3 : 5), v => `₹${num(v, 0)}`), st.svg);
    if (!compact) {
      let base = 0;
      const last = pts[pts.length - 1];
      const items = keys.map(k => { const mid = base + last[k] / 2; base += last[k]; return { y: f.y(mid) + 4, s: `${cname(k)} ₹${num(last[k], 2)}`, cls: 'c-label2' }; });
      V.spread(items, 14, f.pt + 4, f.y(0)).forEach(it => s.push(V.text(f.w - f.pr + 12, it.y, it.cls, it.s)));
    }
    s.push(pts.length > 90 ? quarterTicks(pts.map(p => p.date), X, f, h) : dayTicks(pts.map(p => p.date), X, f, h));
    s.push('</svg>');
    const tip = i => `<strong>${fmt.day(pts[i].date)}</strong> · ₹${num(tot[i], 2)} Cr` + keys.slice().reverse()
      .map(k => `<br>${sw(k)} <span class="c-tip-sub">${cname(k)}</span> ₹${num(pts[i][k], 2)}`).join('');
    return { svg: s.join(''), f, xs, tip, smooth };
  }

  function renderCmdChart() {
    const box = $('cmChart');
    if (!CM.dash) return;
    const c = cmdSvg(Math.round(box.clientWidth) || 900, CM.dash);
    box.innerHTML = c.svg;
    if (c.f) V.hover(box, c.f, c.xs, c.tip);
    $('cmChartSub').textContent = `₹ crore per day, ${c.smooth > 1 ? '5-session average, ' : ''}stacked by commodity`;
    $('cmLegend').innerHTML = STACK.filter(k => (CM.dash.commodities || []).includes(k)).map(k => `<span>${sw(k)}${cname(k)}</span>`).join('');
  }

  function renderCmdTables() {
    const d = CM.dash, sm = d.summary_matrix || [];
    $('cmSummary').innerHTML = table(['Commodity', 'Last day', '5-day average', '45-day average', 'This month', 'This quarter', `${esc(d.current_fy)} average`, 'vs a year ago', `${esc(d.current_fy)} share`],
      sm.map(r => ({ cls: r.commodity === 'TOTAL' ? 'total' : '', cells: [
        (r.commodity === 'TOTAL' ? '' : sw(r.commodity) + ' ') + cname(r.commodity), cr(r.last_day), cr(r.avg_5d), cr(r.avg_45d), cr(r.avg_month), cr(r.avg_quarter), cr(r.avg_fy),
        chg(r.yoy_pct), r.share_pct === null || r.share_pct === undefined ? '—' : `${num(r.share_pct, 1)}%`] })));
  }

  function renderPeriodByCommodity() {
    const d = CM.dash;
    const isQ = CM.table === 'quarter';
    const n = isQ ? ({ '4Q': 4, '8Q': 8 }[rangeState.cmdQtr] || 8) : ({ '3M': 3, '6M': 6, '12M': 12, '24M': 24 }[rangeState.cmdMonth] || 6);
    const periods = (isQ ? d.quarterly : d.monthly || []).slice(-n);
    const lab = p => isQ ? p.quarter : p.month.replace(/^FY\d+ /, '').slice(0, 3) + ' ' + p.month.slice(2, 4);
    const rows = (d.commodities || []).map(k => [sw(k) + ' ' + cname(k), ...periods.map(p => {
      const c = (p.commodities || {})[k] || {};
      return c.avg_rev === undefined ? '—' : `${num(c.avg_rev, 2)}<small>${c.share_pct === null || c.share_pct === undefined ? '' : num(c.share_pct, 0) + '%'}</small>`;
    })]);
    rows.push({ cls: 'total', cells: ['All commodities', ...periods.map(p => num(p.total, 2))] });
    $('cmPeriods').innerHTML = table([isQ ? 'Quarter' : 'Month', ...periods.map(p => esc(lab(p)))], rows);
    document.querySelectorAll('#cmTableSeg button').forEach(b => b.setAttribute('aria-pressed', String(b.dataset.table === CM.table)));
    $('cmQtrRange').hidden = !isQ; $('cmMonthRange').hidden = isQ;
  }

  // Gold and silver options: quantity vs premium per kg (lib/bullion_bridge.py)
  const effect = v => {
    if (v === null || v === undefined) return '<span class="muted">—</span>';
    if (Math.abs(v) < 0.005) return '₹0.00';
    return `<span class="${v > 0 ? 'up' : 'down'}">${v < 0 ? '−' : '+'}₹${num(Math.abs(v), 2)}</span>`;
  };
  const MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  function renderBullion() {
    const b = (CM.dash || {}).bullion_bridge, box = $('cmBullion');
    const ms = ((b && b.months) || []).slice().reverse();
    if (!ms.length) { box.innerHTML = '<p class="muted">No gold or silver options premium in this window.</p>'; return; }
    const yoy = ms.filter(m => m.vs_year_ago);
    const qtyLed = yoy.filter(m => Math.abs(m.vs_year_ago.quantity_cr) > Math.abs(m.vs_year_ago.premium_cr)).length;
    $('cmBulSub').textContent = yoy.length
      ? `Against a year earlier, more metal traded did more of the change than premium per kg in ${qtyLed} of ${yoy.length} months. ₹ crore of fees per session`
      : 'First eight full sessions of each month; ₹ crore of fees per session';
    const lab = m => `<span class="nowrap">${MON[+m.slice(5, 7) - 1]} ${m.slice(2, 4)}</span>`;
    const ef = (e, k) => (e ? effect(e[k]) : '<span class="muted">—</span>');
    box.innerHTML = table(['Month', 'Sessions', 'Fees per session', 'Gold kg', 'Gold ₹ per kg', 'Silver tonnes', 'Silver ₹ per kg',
      'vs month before: more metal', 'higher premium', 'vs a year ago: more metal', 'higher premium'],
      ms.map(m => [lab(m.month), String(m.sessions) + (m.sessions < 8 ? ' <span class="muted">so far</span>' : ''),
        cr(m.fee_cr), num(m.gold_kg, 0), '₹' + num(m.gold_inr_kg, 0), num(m.silver_kg / 1000, 0), '₹' + num(m.silver_inr_kg, 0),
        ef(m.vs_prev_month, 'quantity_cr'), ef(m.vs_prev_month, 'premium_cr'), ef(m.vs_year_ago, 'quantity_cr'), ef(m.vs_year_ago, 'premium_cr')]));
  }

  function renderSignals() {
    const d = CM.sig;
    if (!d) return;
    const t = d.today || {};
    const dq = d.data_quality || {};
    const date = t.date || dq.latest_date;
    $('cmSigSub').textContent = date ? `Turnover and activity on ${fmt.day(date)}; exchange turnover ₹${num(t.exchange_turnover_cr || 0, 0)} Cr across ${(t.commodities || []).length} commodities` : '';
    $('cmSignals').innerHTML = table(['Commodity', 'Sector', 'Turnover ₹ Cr', 'Share', 'Activity vs usual', 'Composite z', 'Turnover z', 'Open interest z (₹)', 'Volume z'],
      (t.commodities || []).map(c => [cname(c.commodity), esc(String(c.head).charAt(0) + String(c.head).slice(1).toLowerCase()), num(c.turnover_cr || 0, 0),
        `${num((c.weight || 0) * 100, 1)}%`, signalPill(c.signal), z(c.composite_z), z(c.turnover_z), z(c.oi_z), z(c.volume_z)]));
    $('cmMovers').innerHTML = table(['Commodity', 'Sector', 'z before', 'z now', 'Change', 'Activity vs usual'],
      (d.top_movers || []).map(m => [cname(m.commodity), esc(String(m.head).charAt(0) + String(m.head).slice(1).toLowerCase()), z(m.prev_z), z(m.curr_z),
        m.delta_z === null || m.delta_z === undefined ? '—' : `<span class="${m.delta_z > 0 ? 'up' : 'down'}">${m.delta_z > 0 ? '▲' : '▼'} ${num(Math.abs(m.delta_z), 2)}</span>`, signalPill(m.signal)]));
  }

  function rotationSvg(w, rot) {
    if (rot.length < 2) return { svg: '' };
    const compact = w < 520, h = compact ? 200 : 240;
    const f = V.frame(w, h, 100, [compact ? 36 : 44, compact ? 8 : 110, 10, 30]);
    const X = i => f.pl + f.iw * i / (rot.length - 1);
    const xs = rot.map((_, i) => X(i));
    const series = SECTORS.map(([k, key]) => ({ key, vals: rot.map(r => r[k] || 0) }));
    const other = rot.map(r => Math.max(0, 100 - SECTORS.reduce((a, [k]) => a + (r[k] || 0), 0)));
    if (other.some(v => v > 0.5)) series.push({ key: 'OTHER', vals: other });
    const st = stackPaths(f, xs, series, s => 'k-' + s.key);
    const last = rot[rot.length - 1];
    const s = [V.open(w, h, 'Share of turnover by sector: latest ' + SECTORS.map(([k, , n]) => `${n} ${num(last[k] || 0, 0)}%`).join(', '))];
    s.push(V.grid(f, [0, 25, 50, 75, 100], v => `${v}%`), st.svg);
    if (!compact) {
      let base = 0;
      const items = SECTORS.map(([k, , n]) => { const mid = base + (last[k] || 0) / 2; base += last[k] || 0; return { y: f.y(mid) + 4, s: `${n} ${num(last[k] || 0, 0)}%`, cls: 'c-label2' }; });
      V.spread(items, 14, f.pt + 4, f.y(0)).forEach(it => s.push(V.text(f.w - f.pr + 12, it.y, it.cls, it.s)));
    }
    s.push(rot.length > 90 ? quarterTicks(rot.map(r => r.date), X, f, h) : dayTicks(rot.map(r => r.date), X, f, h));
    s.push('</svg>');
    const tip = i => `<strong>${fmt.day(rot[i].date)}</strong>` + SECTORS.map(([k, key, n]) => `<br>${sw(key)} <span class="c-tip-sub">${n}</span> ${num(rot[i][k] || 0, 1)}%`).join('');
    return { svg: s.join(''), f, xs, tip };
  }

  function renderRotation() {
    const box = $('cmRotation');
    if (!CM.sig) return;
    const c = rotationSvg(Math.round(box.clientWidth) || 800, CM.sig.sector_rotation || []);
    box.innerHTML = c.svg;
    if (c.f) V.hover(box, c.f, c.xs, c.tip);
  }

  function renderMomentum() {
    const d = CM.mom;
    if (!d) return;
    $('cmMomentum').innerHTML = table(['Commodity', 'Sector', 'Average composite z', 'Days above zero', 'Latest z', 'Activity vs usual'],
      (d.commodity_momentum || []).map(m => [cname(m.commodity), esc(String(m.head).charAt(0) + String(m.head).slice(1).toLowerCase()), z(m.avg_composite_z),
        `${num(m.positive_day_pct, 0)}%`, z(m.latest_z), signalPill(m.signal)]));
  }

  function icoSvg(w, series) {
    const dates = series.dates || [];
    if (dates.length < 2) return { svg: '' };
    const compact = w < 520, h = compact ? 200 : 240;
    const lines = INDICES.map(([code, key, name]) => {
      const col = series[code] || [];
      const base = col.find(v => v !== null && v > 0);
      return base ? { key, name, vals: col.map(v => (v !== null && v > 0 ? v / base * 100 : null)) } : null;
    }).filter(Boolean);
    const all = lines.flatMap(l => l.vals.filter(v => v !== null));
    const lo = Math.floor(Math.min(...all) / 5) * 5, hi = Math.ceil(Math.max(...all) / 5) * 5;
    const f = V.frame(w, h, hi, [compact ? 36 : 44, compact ? 8 : 110, 10, 30], lo);
    const X = i => f.pl + f.iw * i / (dates.length - 1);
    const s = [V.open(w, h, 'MCX iCOMDEX indices rebased to 100 at the start of the range: latest '
      + lines.map(l => `${l.name} ${num(l.vals.filter(v => v !== null).slice(-1)[0], 1)}`).join(', '))];
    s.push(V.grid(f, V.niceTicks(hi, compact ? 3 : 4, lo), v => num(v, 0)));
    const y100 = f.y(100);
    s.push(`<line x1="${f.pl}" x2="${f.w - f.pr}" y1="${y100.toFixed(1)}" y2="${y100.toFixed(1)}" class="c-typical"/>`);
    lines.forEach(l => {
      const d = l.vals.map((v, i) => (v === null ? null : `${X(i).toFixed(1)},${f.y(v).toFixed(1)}`)).filter(Boolean);
      s.push(`<path d="M${d.join('L')}" class="ks-${l.key}"/>`);
    });
    if (!compact) {
      const items = lines.map(l => { const v = l.vals.filter(x => x !== null).slice(-1)[0]; return { y: f.y(v) + 4, s: `${l.name} ${num(v, 1)}`, cls: l.key === 'COMPOSITE' ? 'c-label' : 'c-label2' }; });
      V.spread(items, 14, f.pt + 4, f.h - f.pb).forEach(it => s.push(V.text(f.w - f.pr + 12, it.y, it.cls, it.s)));
    }
    s.push(dates.length > 90 ? quarterTicks(dates, X, f, h) : dayTicks(dates, X, f, h));
    s.push('</svg>');
    const xs = dates.map((_, i) => X(i));
    const tip = i => `<strong>${fmt.day(dates[i])}</strong>` + lines.map(l => `<br>${sw(l.key)} <span class="c-tip-sub">${l.name}</span> ${l.vals[i] === null ? '—' : num(l.vals[i], 1)}`).join('');
    return { svg: s.join(''), f, xs, tip };
  }

  function renderIco() {
    const d = CM.ico;
    if (!d) return;
    const box = $('cmIco');
    const c = icoSvg(Math.round(box.clientWidth) || 800, d.series || {});
    box.innerHTML = c.svg;
    if (c.f) V.hover(box, c.f, c.xs, c.tip);
    $('cmIcoLegend').innerHTML = INDICES.map(([, key, name]) => `<span>${sw(key)}${name}</span>`).join('') + '<span><i class="sw sw--typical"></i>Start of range = 100</span>';
    $('cmIcoTable').innerHTML = table(['Index', 'Level', '1 day', 'Over the range', 'Date'],
      (d.latest || []).map(x => [`${esc(String(x.name || x.code).replace('MCX iCOMDEX ', ''))} <span class="muted">${esc(x.code)}</span>`,
        x.close === null || x.close === undefined ? '—' : num(x.close, 2), chg2(x.change_pct), chg2(x.range_change_pct), x.date ? fmt.dayMonth(x.date) : '—']));
  }

  // ── The page: four question cards, the evidence for one, and the levels to watch ──
  const CMQ = {
    where: { name: 'Mix', q: 'Where does revenue come from?', feed: 'dash' },
    change: { name: 'Change', q: 'What is changing it?', feed: 'dash' },
    split: { name: 'Options', q: 'More trading, or richer premium?', feed: 'dash' },
    nse: { name: 'Competition', q: 'Is NSE taking share?', feed: 'nse' },
  };
  const cmCards = MCX.ui.tabCards({ list: 'cmCards', panel: 'cmPanel', flow: 'cmFlow', prefix: 'cmTab-', ids: Object.keys(CMQ), pick: id => { CM.sel = id; renderCmdCards(); renderCmdPanel(); } });
  const andMore = rows => rows.map((r, i) => `${i ? lower(r.k) : cname(r.k)} ${sgn(r.chg)}`).join(', ');
  // [answer, key figure, compared with]
  const CARD = {
    where: w => [`${cname(w.rows[0].k)}, ${num(w.rows[0].share * 100, 0)}%`, `₹${num(w.rows[0].avg, 2)} Cr a day`,
      w.rows.slice(1, 4).map((r, i) => `${i ? lower(r.k) : cname(r.k)} ${num(r.share * 100, 0)}%`).join(', ')],
    change: c => { const [r, ...rest] = c.rows.filter(x => x.k !== 'OTHERS'); return [c.answer, `${cname(r.k)} ${sgn(r.chg)} Cr a day`, andMore(rest.slice(0, 3))]; },
    split: x => { const p = `remium ${sgn(x.premium)} Cr`, t = `rading ${sgn(x.trading)} Cr`; return [x.answer, x.byPrem ? `P${p} a day` : `T${t} a day`, x.byPrem ? `T${t}` : `P${p}`]; },
    nse: n => [n.answer, `${pc1(n.share)} of options premium`, [isNum(n.prev) ? `${pc1(n.prev)} in the 20 sessions before` : '', n.lastQ ? `${pc1(n.lastQ.share)} in ${esc(n.lastQ.label)}` : ''].filter(Boolean).join('; ')],
  };
  function renderCmdCards() {
    cmCards.draw(CM.sel, id => {
      const Q = CMQ[id], d = CM.q[id];
      return cardHtml(Q, d && CARD[id](d), CM.err[Q.feed], CM[Q.feed]);
    });
  }

  const rate = v => (isNum(v) ? `${num(v, 2)}%` : '—');
  const notes = () => windowNotes(CM.dash && CM.dash.options_yield).join(' ');
  const stackOrder = keys => STACK.filter(k => keys.includes(k));
  // [what it reads, under the chart, table and notes]
  const CMP = {
    change(c) {
      const t = c.total;
      return [`The last 45 trading days averaged <strong>₹${num(t.now, 2)} Cr</strong> a day, against ₹${num(t.before, 2)} Cr for the 45 that ended 20 trading days ago. The last 10 days ran at ₹${num(t.d10, 2)} Cr.`,
        '<p class="note">Change in 45-day average revenue, ₹ crore a day. <a href="#/revenue/by-period">By quarter and month</a></p>',
        '<h3>The averages behind it</h3><p class="sec-sub">Futures and options revenue, ₹ crore a day</p>'
        + evTable(['Commodity', 'Last 45 days', '20 days ago', 'Change', 'Last 10 days'],
          c.rows.map(r => ({ cells: [`${sw(r.k)} ${cname(r.k)}`, num(r.now, 2), num(r.before, 2), sgn(r.chg), num(r.d10, 2)] }))
            .concat({ cls: 'total', cells: ['All commodities', num(t.now, 2), num(t.before, 2), sgn(t.chg), num(t.d10, 2)] }))
        + `<p class="note">“20 days ago” is the average of the 45 trading days that ended then. ${notes()}</p>`];
    },
    split(x) {
      const o = CM.dash.options_yield, tot = o.total, c = CM.q.change, rest = c ? c.total.chg - x.change : null;
      const verb = (v, up, down) => (near0(v) ? 'made no difference' : `${v > 0 ? up : down} <strong>₹${num(Math.abs(v), 2)} Cr</strong> a day`);
      return [`MCX charges on options premium, so what it earns on each rupee traded follows the premium. Compared with 20 trading days ago, ${x.trading >= 0 ? 'more' : 'less'} trading ${verb(x.trading, 'added', 'took off')} and ${x.premium >= 0 ? 'richer' : 'thinner'} premium ${verb(x.premium, 'added', 'took off')}.`,
        `<div class="legend"><span><i class="sw sw--trade"></i>Trading</span><span><i class="sw sw--prem"></i>Premium</span></div><p class="note">Effect on 45-day options revenue, ₹ crore a day.${rest === null ? '' : ` Futures make up the other ${sgn(rest)} Cr of the change in revenue.`}</p>`,
        '<h3>Premium as a share of contract value</h3><p class="sec-sub">Options premium ÷ value of the contracts traded, 45-day periods</p>'
        + evTable(['Commodity', 'Now', '20 days ago', 'A year ago'], stackOrder(Object.keys(o.commodities)).map(k => { const r = o.commodities[k]; return { cells: [`${sw(k)} ${cname(k)}`, rate(r.rate_pct), rate(r.rate_before_pct), rate(r.rate_year_ago_pct)] }; })
          .concat({ cls: 'total', cells: ['All options', rate(tot.rate_pct), rate(tot.rate_before_pct), rate(tot.rate_year_ago_pct)] }))
        + `<p class="note"><strong>It can reverse.</strong> Premium follows price swings and time to expiry, so growth from richer premium can fade with no loss of trading. Contract value moves with prices as well as the number of contracts; <a href="#/revenue/bullion">gold and silver by the kilogram</a> takes prices out. ${notes()}</p>`];
    },
    nse(n) {
      const s = !isNum(n.prev) ? '' : Math.abs(n.move) < 0.0005 ? ', level with the 20 before' : `, against ${pc1(n.prev)} in the 20 before`, part = nsePart(), Q = n.quarter;
      return [`NSE took <strong>${pc1(n.share)}</strong> of commodity options premium over the last 20 sessions${s}.`
        + (Q && Q.key !== 'HOLDING' && n.lastQ ? ` This quarter it has averaged ${pc1(Q.share)}, ${Q.key === 'RISING' ? 'up' : 'down'} from ${pc1(Q.prev)} in ${esc(n.lastQ.label)}.` : '')
        + (n.risk ? ` At MCX’s own fees, NSE’s futures and options volume would be ₹${num(n.risk.cr, 2)} Cr a day, ${pc1(n.risk.frac)} of MCX’s revenue. Not all of it would have come to MCX.` : ''),
        '<div class="legend"><span><i class="sw sw--line"></i>All options</span><span><i class="sw k-CRUDEOIL"></i>Crude oil</span><span><i class="sw k-NATURALGAS"></i>Natural gas</span></div>'
        + '<p class="note">NSE’s share of options premium each month. <a href="#/revenue/competition">NSE competition</a> has every underlying and the revenue at risk.</p>',
        '<h3>Where NSE is gaining</h3><p class="sec-sub">Share of options premium, 20 sessions against the 20 before</p>'
        + evTable(['Options on', 'Now', 'Before', 'Change'], n.rows.map(r => ({ cls: r.k === 'all' ? 'total' : '', cells: [r.k === 'all' ? 'All commodities' : esc(r.label), pc1(r.share), isNum(r.prev) ? pc1(r.prev) : '—',
          r.move === null ? '—' : Math.abs(r.move) < 0.0005 ? '0.0 pts' : `${r.move > 0 ? '+' : '−'}${num(Math.abs(r.move) * 100, 1)} pts`] })).sort((a, b) => (a.cls ? 1 : 0) - (b.cls ? 1 : 0)))
        + `<p class="note">A move of 1 point counts as rising or falling, over 20 sessions or a quarter. NSE’s volume bunches around its own expiry, so a month in progress${part ? ` (${pc1(part.v)} for ${part.name} so far, the open dot)` : ''} cannot be read against a full one.</p>`];
    },
  };
  const MONTH_NAMES = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
  const nseMonths = () => (CM.nse.monthly || []).slice(-13).map(m => ({ month: m.month, all: m.share.all && m.share.all.prem, crude: m.share.crude && m.share.crude.prem, natgas: m.share.natgas && m.share.natgas.prem, partial: m.month === String(CM.nse.last_date).slice(0, 7) }));
  function nsePart() { const m = nseMonths().find(x => x.partial); return m && isNum(m.all) ? { v: m.all, name: MONTH_NAMES[+m.month.slice(5) - 1] } : null; }

  function renderCmdPanel() {
    const id = CM.sel, Q = CMQ[id], d = CM.q[id], ev = $('cmEv'), isWhere = id === 'where' && !!d;
    $('cmPanel').setAttribute('aria-labelledby', 'cmTab-' + id);
    $('cmWhere').hidden = !isWhere;
    ev.hidden = isWhere;
    if (isWhere) {
      const l = cmdLede(CM.dash.summary_matrix);
      $('cmWhereText').textContent = l ? `${l.head} ${l.deck}` : '';
      renderCmdTables(); renderCmdChart();
    } else if (!d) {
      ev.innerHTML = `<h2>${Q.q}</h2><div id="cmEvFail"></div>`;
      if (CM.err[Q.feed]) MCX.ui.fail($('cmEvFail'), Q.feed === 'nse' ? 'NSE’s share' : 'revenue by commodity', CM.err[Q.feed], loadCmd);
      else $('cmEvFail').innerHTML = `<p class="note">${CM[Q.feed] ? 'There is not enough data for this yet.' : 'Loading…'}</p>`;
    } else {
      const [text, under, side] = CMP[id](d);
      ev.innerHTML = `<div class="sv-ev"><div><h2>${Q.q}</h2><p class="sv-text">${text}</p><div class="chart-box" id="cmEvChart"></div>${under}</div><div>${side}</div></div>`;
      drawCmdEv();
    }
  }
  function drawCmdEv() {
    const box = $('cmEvChart'), id = CM.sel;
    if (!box || !box.clientWidth || !CM.q[id]) return;
    const w = Math.round(box.clientWidth);
    if (id === 'change') box.innerHTML = effectBars(w, stackOrder(CM.q.change.rows.map(r => r.k)).map(k => { const r = CM.q.change.rows.find(x => x.k === k); return { name: cname(k), vals: [[r.chg, 'k-' + k]] }; }), 'Change in 45-day average revenue by commodity, ₹ crore a day');
    else if (id === 'split') {
      const c = CM.dash.options_yield.commodities;
      box.innerHTML = effectBars(w, stackOrder(Object.keys(c)).map(k => ({ name: cname(k), vals: [[c[k].trading_cr, 'c-trade'], [c[k].premium_cr, 'c-prem']] })), 'Trading effect and premium effect on options revenue by commodity, ₹ crore a day', ['trading', 'premium']);
    } else if (id === 'nse') { const c = nseSvg(w, nseMonths()); box.innerHTML = c.svg; if (c.f) V.hover(box, c.f, c.xs, c.tip); }
  }
  // Horizontal bars either side of zero, one or two to a commodity, each with its value
  function effectBars(w, rows, label, names) {
    const pl = w < 440 ? 78 : 96, bh = names ? 13 : 18, gap = names ? 14 : 12, rh = rows[0].vals.length * (bh + 2) + gap, h = rows.length * rh + 6;
    const all = rows.flatMap(r => r.vals.map(v => v[0])), lo = Math.min(0, ...all), hi = Math.max(0, ...all), room = 46;
    const x0 = pl + (lo < -0.005 ? room : 6), x1 = w - (hi > 0.005 ? room : 6), X = v => x0 + (x1 - x0) * (v - lo) / ((hi - lo) || 1), f = v => v.toFixed(1);
    const s = [V.open(w, h, `${label}: ` + rows.map(r => `${r.name} ${r.vals.map((v, i) => `${names ? names[i] + ' ' : ''}${sgn(v[0])}`).join(', ')}`).join('; '))];
    s.push(`<line x1="${f(X(0))}" x2="${f(X(0))}" y1="0" y2="${h - 6}" class="c-axis"/>`);
    rows.forEach((r, i) => {
      const top = i * rh + 2;
      s.push(V.text(pl - 10, top + (rh - gap) / 2 + 4, 'c-label2', r.name, 'end'));
      r.vals.forEach(([v, cls], j) => {
        const y = top + j * (bh + 2), a = X(Math.min(0, v)), b = X(Math.max(0, v));
        s.push(`<rect x="${f(a)}" y="${f(y)}" width="${f(Math.max(1, b - a))}" height="${bh}" rx="2" class="${cls}"/>`);
        s.push(V.text(v < 0 && !near0(v) ? a - 5 : b + 5, y + bh / 2 + 4, 'c-tick', sgn(v).replace('₹', ''), v < 0 && !near0(v) ? 'end' : 'start'));
      });
    });
    return s.join('') + '</svg>';
  }
  function nseSvg(w, ms) {
    const L = [['all', 'c-line', 'All', 'c-dot'], ['crude', 'ks-CRUDEOIL', 'Crude oil', 'k-CRUDEOIL'], ['natgas', 'ks-NATURALGAS', 'Natural gas', 'k-NATURALGAS']];
    const all = ms.flatMap(m => L.map(l => m[l[0]])).filter(isNum);
    if (ms.length < 2 || !all.length) return { svg: '' };
    const compact = w < 420, h = 250, ticks = V.niceTicks(Math.max(...all) * 1.15, 4), f = V.frame(w, h, Math.max(Math.max(...all) * 1.1, ticks[ticks.length - 1]), [36, compact ? 12 : 104, 12, 28]);
    const xs = ms.map((_, i) => f.pl + f.iw * i / (ms.length - 1)), mon = m => `${MON[+m.month.slice(5) - 1]} ’${m.month.slice(2, 4)}`;
    const s = [V.open(w, h, 'NSE’s share of options premium by month: latest ' + L.map(l => `${l[2]} ${isNum(ms[ms.length - 1][l[0]]) ? pc1(ms[ms.length - 1][l[0]]) : 'none'}`).join(', ')), V.grid(f, ticks, v => `${num(v * 100, 0)}%`)];
    const ends = [];
    L.slice().reverse().forEach(([k, cls, name, dot]) => {
      const pts = ms.map((m, i) => (isNum(m[k]) ? [xs[i], f.y(m[k]), m] : null)).filter(Boolean);
      if (!pts.length) return;
      const seg = (a, more) => (a.length > 1 ? `<path d="M${a.map(p => `${p[0].toFixed(1)},${p[1].toFixed(1)}`).join('L')}" class="${cls}"${more}/>` : '');
      const last = pts[pts.length - 1], full = last[2].partial ? pts.slice(0, -1) : pts;
      s.push(seg(full, ''));
      if (last[2].partial) s.push(seg(pts.slice(-2), ' stroke-dasharray="3 4"'), `<circle cx="${last[0].toFixed(1)}" cy="${last[1].toFixed(1)}" r="4" class="${cls} c-open"/>`);
      else s.push(`<circle cx="${last[0].toFixed(1)}" cy="${last[1].toFixed(1)}" r="4" class="${dot}"/>`);
      ends.push({ y: last[1] + 4, s: `${name} ${pc1(last[2][k])}`, cls: k === 'all' ? 'c-label' : 'c-label2' });
    });
    if (!compact) V.spread(ends, 15, f.pt + 4, f.y(0)).forEach(e => s.push(V.text(f.w - f.pr + 12, e.y, e.cls, e.s)));
    const every = Math.ceil(ms.length / Math.max(2, Math.floor(f.iw / 62)));
    ms.forEach((m, i) => { if ((ms.length - 1 - i) % every === 0) s.push(V.text(xs[i], h - 8, 'c-tick', mon(m), 'middle')); });
    s.push('</svg>');
    return { svg: s.join(''), f, xs, tip: i => `<strong>${mon(ms[i])}${ms[i].partial ? ' so far' : ''}</strong>` + L.map(l => `<br><span class="c-tip-sub">${l[2]}</span> ${isNum(ms[i][l[0]]) ? pc1(ms[i][l[0]]) : '—'}`).join('') };
  }

  const NSE_URL = '/api/commodity_dashboard?view=competition';
  const lastDay = d => (d && d.daily_trend && d.daily_trend.length ? d.daily_trend[d.daily_trend.length - 1].date : null);
  const getDash = () => fetchRanged(dashUrl()).then(d => { CM.dash = okay(d); return d; });
  function readCmd() {
    const d = CM.dash;
    CM.q = { where: d ? whereOf(d.summary_matrix) : null, change: d ? changeOf(d.daily_trend, d.commodities || []) : null, split: d ? splitOf(d.options_yield) : null, nse: CM.nse ? nseOf(CM.nse) : null };
  }
  // Two feeds. A card fills, or fails, as its own feed answers. The headline comes with the revenue feed (NSE's share
  // joins it only when it has moved a point); the levels wait for both, so the table is written once.
  function loadCmd() {
    const again = Object.keys(CM.err).length > 0;
    CM.err = {};
    if (again) { renderCmdCards(); renderCmdPanel(); }      // Retry: “Loading…” at once, not the old error
    const part = (k, p) => p.catch(e => { CM[k] = null; CM.err[k] = e.message || String(e); }).then(() => { readCmd(); renderCmdCards(); if (CM.err[k] || CM.q[CM.sel]) renderCmdPanel(); if (CM.dash || CM.err.dash) renderCmdHead(); });
    return Promise.all([part('dash', getDash()), part('nse', fetchRanged(NSE_URL).then(d => { CM.nse = okay(d).model; }))]).then(renderCmdLevels);
  }
  function renderCmdHead() {
    const { change, split, nse } = CM.q, l = cmdHead(change, split, nse) || (CM.dash && cmdLede(CM.dash.summary_matrix));
    if (CM.dash) MCX.fresh.kicker($('cmKicker'), 'Revenue by commodity', 'commodity', lastDay(CM.dash)); else $('cmKicker').textContent = 'Revenue by commodity';
    $('cmHead').textContent = l ? l.head : CM.err.dash ? 'Revenue by commodity could not be loaded.' : 'No commodity data yet.';
    $('cmDeck').textContent = l ? l.deck : '';
  }
  function renderCmdLevels() {
    const lv = cmdLevels(CM.q.where, CM.q.nse, CM.dash && CM.dash.options_yield);
    $('cmLevelsSec').hidden = !lv.length;
    $('cmLevels').innerHTML = levelsHtml(lv);
  }

  // ── Its sections: by period, gold and silver options, activity, sectors and iCOMDEX ──
  function loadPeriods() {
    getDash().then(d => { MCX.fresh.kicker($('cpKicker'), 'By quarter and month', 'commodity', lastDay(d)); renderPeriodByCommodity(); })
      .catch(e => MCX.ui.fail($('cmPeriods'), 'revenue by quarter and month', e, loadPeriods));
  }
  function loadBullion() {
    getDash().then(d => { MCX.fresh.kicker($('cbKicker'), 'Gold and silver options', 'commodity', lastDay(d)); renderBullion(); })
      .catch(e => MCX.ui.fail($('cmBullion'), 'gold and silver options', e, loadBullion));
  }
  const getSig = () => fetchRanged(sigUrl('sectorRot')).then(d => { CM.sig = okay(d); return d; });
  const sigDay = d => (d.today || {}).date || (d.data_quality || {}).latest_date;
  function loadSig() {
    getSig().then(d => { MCX.fresh.kicker($('caKicker'), 'Trading activity', 'commodity_signals', sigDay(d)); renderSignals(); })
      .catch(e => MCX.ui.fail($('cmSignals'), 'the activity signals', e, loadSig));
  }
  function loadMom() {
    fetchRanged(sigUrl('cmdMomentum')).then(d => { CM.mom = okay(d); renderMomentum(); })
      .catch(e => MCX.ui.fail($('cmMomentum'), 'commodity momentum', e, loadMom));
  }
  function loadRot() {
    getSig().then(d => { MCX.fresh.kicker($('csKicker'), 'Sectors and iCOMDEX', 'commodity_signals', sigDay(d)); renderRotation(); })
      .catch(e => MCX.ui.fail($('cmRotation'), 'the share of turnover by sector', e, loadRot));
  }
  function loadIco() {
    fetchRanged(icoUrl()).then(d => { CM.ico = okay(d); renderIco(); })
      .catch(e => MCX.ui.fail($('cmIco'), 'the iCOMDEX levels', e, loadIco));
  }

  // ════════════════════════════════════════════════════════════════════════
  //  Wiring
  // ════════════════════════════════════════════════════════════════════════
  makeRangeToggle({ key: 'trends', containerId: 'trRange', ranges: ['Q', '1Y', '2Y', 'Max'], defaultRange: '1Y', labelIds: [],
                    onChange: () => { renderTrendsChart(); $('trRangeLabel').textContent = { Q: 'last quarter', '1Y': 'last 12 months', '2Y': 'last 2 years', Max: 'full history' }[rangeState.trends]; } });
  $('trRangeLabel').textContent = { Q: 'last quarter', '1Y': 'last 12 months', '2Y': 'last 2 years', Max: 'full history' }[rangeState.trends];
  $('trSeg').addEventListener('click', e => {
    const b = e.target.closest('button[data-period]');
    if (!b || b.dataset.period === TR.period) return;
    TR.period = b.dataset.period; TR.all = false;
    MCX.storage.set('mcx.trends.period', TR.period);
    renderPeriod();
  });
  makeRangeToggle({ key: 'cmdTrend', containerId: 'cmRange', ranges: ['30D', '60D', 'Q', '1Y', '2Y'], defaultRange: '60D', labelIds: ['cmRangeLabel'], onChange: () => CM.dash && renderCmdChart() });
  makeRangeToggle({ key: 'cmdQtr', containerId: 'cmQtrRange', ranges: ['4Q', '8Q'], defaultRange: '8Q', labelIds: [], onChange: () => CM.dash && renderPeriodByCommodity() });
  makeRangeToggle({ key: 'cmdMonth', containerId: 'cmMonthRange', ranges: ['3M', '6M', '12M', '24M'], defaultRange: '6M', labelIds: [], onChange: () => CM.dash && renderPeriodByCommodity() });
  makeRangeToggle({ key: 'sectorRot', containerId: 'cmRotRange', ranges: ['30D', '60D', 'Q', '1Y', '2Y'], defaultRange: '60D', labelIds: ['cmRotRangeLabel'], onChange: loadRot });
  makeRangeToggle({ key: 'cmdMomentum', containerId: 'cmMomRange', ranges: ['30D', '60D', 'Q', '1Y', '2Y'], defaultRange: '60D', labelIds: ['cmMomRangeLabel'], onChange: loadMom });
  makeRangeToggle({ key: 'icomdex', containerId: 'cmIcoRange', ranges: ['30D', '60D', 'Q', '1Y', '2Y'], defaultRange: '60D', labelIds: ['cmIcoRangeLabel'], onChange: loadIco });
  $('cmTableSeg').addEventListener('click', e => {
    const b = e.target.closest('button[data-table]');
    if (!b || b.dataset.table === CM.table) return;
    CM.table = b.dataset.table;
    MCX.storage.set('mcx.cmd.table', CM.table);
    renderPeriodByCommodity();
  });
  onResize($('trends'), () => { if (RV.sel === 'growth') renderTrendsChart(); else drawRvEv(); });
  onResize($('season'), () => EX && renderSeason());
  onResize($('commodities'), () => { if (CM.sel === 'where') renderCmdChart(); else drawCmdEv(); });
  onResize($('cmdSectors'), () => { renderRotation(); renderIco(); });

  MCX.revenue = { trends: { mount: mountTrends }, season: { mount: mountSeason }, cmd: { mount: loadCmd },
                  periods: { mount: loadPeriods }, bullion: { mount: loadBullion }, activity: { mount: () => { loadSig(); loadMom(); } }, sectors: { mount: () => { loadRot(); loadIco(); } } };
})();

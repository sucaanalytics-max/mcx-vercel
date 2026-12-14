/* MCX Revenue Monitor: the Revenue pages — Trends, Seasonality and Commodities.
   Data: /api/exchange_dashboard?fields=page (daily revenue by segment and its period summaries),
   /api/commodity_dashboard (revenue by commodity), /api/commodities?view=signals and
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

  MCX.revenueModel = { expandDaily, cmdTrendRows, trendsLede, rollingSplit, seasonLede, monthModel, lastSessions, cmdLede, signalPill, cname, lastYear, monthLabel, monthlyRows };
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

  function renderTrends() {
    const ex = EX;
    const l = trendsLede(ex.quarterly);
    ledeInto('tr', 'Revenue trends', l, ex.latest_day && ex.latest_day.date);
    renderTrendsChart();
    renderPeriod();
    $('trTrail').innerHTML = (ex.trailing || []).map(r => `<div class="avg"><div class="avg-label">Last ${r.trading_days} sessions</div>`
      + `<div class="avg-value">${cr(r.avg_total)}<small>Cr</small></div><div class="avg-meta">${chg(r.chg_total, ` vs the ${r.trading_days} before`)}</div>`
      + `<div class="avg-base">Options ${share(r).toFixed(0)}% of revenue</div></div>`).join('');
  }

  function mountTrends() {
    loadEx().then(renderTrends).catch(e => MCX.ui.failPage('tr', { title: 'Revenue trends', box: $('trChart'), what: 'revenue trends', err: e, retry: mountTrends }));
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
  const CM = { dash: null, sig: null, mom: null, ico: null, table: MCX.storage.get('mcx.cmd.table', 'quarter') };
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
    $('cmSummary').innerHTML = table(['Commodity', 'Last day', '5-day average', '45-day average', 'This month', 'This quarter', `${esc(d.current_fy)} average`, 'vs a year ago', 'Share'],
      sm.map(r => ({ cls: r.commodity === 'TOTAL' ? 'total' : '', cells: [
        (r.commodity === 'TOTAL' ? '' : sw(r.commodity) + ' ') + cname(r.commodity), cr(r.last_day), cr(r.avg_5d), cr(r.avg_45d), cr(r.avg_month), cr(r.avg_quarter), cr(r.avg_fy),
        chg(r.yoy_pct), r.share_pct === null || r.share_pct === undefined ? '—' : `${num(r.share_pct, 1)}%`] })));
    renderPeriodByCommodity();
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
    renderRotation();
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

  function loadDash() {
    fetchRanged(dashUrl()).then(d => {
      if (!d.success) throw new Error(d.error || 'No data');
      CM.dash = d;
      const lastDay = d.daily_trend && d.daily_trend.length ? d.daily_trend[d.daily_trend.length - 1].date : null;
      MCX.fresh.kicker($('cmKicker'), 'Revenue by commodity', 'commodity', lastDay);
      const l = cmdLede(d.summary_matrix);
      $('cmHead').textContent = l ? l.head : 'No commodity data yet.';
      $('cmDeck').textContent = l ? l.deck : '';
      renderCmdChart(); renderCmdTables(); renderBullion();
    }).catch(e => { MCX.ui.failPage('cm', { title: 'Revenue by commodity', box: $('cmChart'), what: 'revenue by commodity', err: e, retry: loadDash }); $('cmBullion').innerHTML = ''; });
  }
  function loadSig() {
    fetchRanged(sigUrl('sectorRot')).then(d => { if (!d.success) throw new Error(d.error || 'No data'); CM.sig = d; renderSignals(); })
      .catch(e => MCX.ui.fail($('cmSignals'), 'the activity signals', e, loadSig));
  }
  function loadMom() {
    fetchRanged(sigUrl('cmdMomentum')).then(d => { if (!d.success) throw new Error(d.error || 'No data'); CM.mom = d; renderMomentum(); })
      .catch(e => MCX.ui.fail($('cmMomentum'), 'commodity momentum', e, loadMom));
  }
  function loadIco() {
    fetchRanged(icoUrl()).then(d => { if (!d.success) throw new Error(d.error || 'No data'); CM.ico = d; renderIco(); })
      .catch(e => MCX.ui.fail($('cmIco'), 'the iCOMDEX levels', e, loadIco));
  }
  function mountCmd() { loadDash(); loadSig(); loadMom(); loadIco(); }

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
  makeRangeToggle({ key: 'cmdTrend', containerId: 'cmRange', ranges: ['30D', '60D', 'Q', '1Y', '2Y'], defaultRange: '60D', labelIds: ['cmRangeLabel'], onChange: () => (CM.dash ? renderCmdChart() : loadDash()) });
  makeRangeToggle({ key: 'cmdQtr', containerId: 'cmQtrRange', ranges: ['4Q', '8Q'], defaultRange: '8Q', labelIds: [], onChange: () => CM.dash && renderPeriodByCommodity() });
  makeRangeToggle({ key: 'cmdMonth', containerId: 'cmMonthRange', ranges: ['3M', '6M', '12M', '24M'], defaultRange: '6M', labelIds: [], onChange: () => CM.dash && renderPeriodByCommodity() });
  makeRangeToggle({ key: 'sectorRot', containerId: 'cmRotRange', ranges: ['30D', '60D', 'Q', '1Y', '2Y'], defaultRange: '60D', labelIds: ['cmRotRangeLabel'], onChange: loadSig });
  makeRangeToggle({ key: 'cmdMomentum', containerId: 'cmMomRange', ranges: ['30D', '60D', 'Q', '1Y', '2Y'], defaultRange: '60D', labelIds: ['cmMomRangeLabel'], onChange: loadMom });
  makeRangeToggle({ key: 'icomdex', containerId: 'cmIcoRange', ranges: ['30D', '60D', 'Q', '1Y', '2Y'], defaultRange: '60D', labelIds: ['cmIcoRangeLabel'], onChange: loadIco });
  $('cmTableSeg').addEventListener('click', e => {
    const b = e.target.closest('button[data-table]');
    if (!b || b.dataset.table === CM.table) return;
    CM.table = b.dataset.table;
    MCX.storage.set('mcx.cmd.table', CM.table);
    renderPeriodByCommodity();
  });
  onResize($('trends'), () => EX && renderTrendsChart());
  onResize($('season'), () => EX && renderSeason());
  onResize($('commodities'), () => { renderCmdChart(); renderRotation(); renderIco(); });

  MCX.revenue = { trends: { mount: mountTrends }, season: { mount: mountSeason }, cmd: { mount: mountCmd } };
})();

/* MCX Revenue Monitor: Revenue > Drivers, what moved average daily revenue (ADR) from one
   week, month or quarter to the next, or to the same period a year earlier.
   Data: /api/commodity_dashboard?view=adr_bridge&grain=week|month|quarter (lib/adr_bridge.py:
   the split is exact, log-mean weights, no residual) and, beside it, /api/commodities?view=vix
   (OVX / GVZ, lib/commodity_vix.py). ExchangesDash's ADR Drivers tab does the same for NSE
   and BSE (dashboard/js/29-adr-bridge.js). Charts are SVG coloured by CSS variables (v2.css). */
(function () {
  'use strict';
  const fmt = MCX.fmt, num = fmt.num, V = MCX.svg, esc = V.esc;
  const MINUS = '−';

  // ════════════════════════════════════════════════════════════════════════
  //  Model: pure functions (scripts/test_drivers_js.js)
  // ════════════════════════════════════════════════════════════════════════
  // The drivers, in the order they are stacked and listed: [key, label]
  const DRIVERS = [['fut', 'Futures'], ['vol', 'Options volume'], ['price', 'Price of options'], ['recon', 'Not in the report']];
  const DRIVER_LONG = { fut: 'futures', vol: 'options volume', price: 'the price of options', recon: 'revenue not in the commodity report' };
  const GRAIN_LABEL = { week: 'Week', month: 'Month', quarter: 'Quarter' };
  const CMP_LABEL = { prev: 'Period before', yoy: 'Year earlier' };

  // ₹ Cr with a sign: +₹0.42, −₹1.10
  // (a value that rounds to zero is ₹0.00, with no sign)
  const zero = (v, dp) => Math.abs(v) < 0.5 * Math.pow(10, -dp);
  const signedCr = (v, dp = 2) => (v === null || v === undefined ? '—' : zero(v, dp) ? `₹${num(0, dp)}` : `${v > 0 ? '+' : MINUS}₹${num(Math.abs(v), dp)}`);
  const cr = (v, dp = 2) => (v === null || v === undefined ? '—' : `${v < 0 && !zero(v, dp) ? MINUS : ''}₹${num(Math.abs(v), dp)}`);
  const pct = (a, b) => (a > 0 && b !== null && b !== undefined ? (b / a - 1) * 100 : null);
  const signedPct = v => (v === null ? '—' : `${v > 0 ? '+' : v < 0 ? MINUS : ''}${num(Math.abs(v), Math.abs(v) < 10 ? 1 : 0)}%`);
  // Premium per ₹100 of options notional: what an option costs, relative to what it covers
  const ppn = p => (p && p.notl > 0 ? p.prem / p.notl * 100 : null);

  // The view for one payload: { periods (by key), rows (newest first), row (the one shown),
  // p (its period), p0 (the period compared with) }
  function view(d, grain, cmp, pick) {
    const g = d && d.grains && d.grains[grain];
    if (!g) return null;
    const by = {};
    g.periods.forEach(p => { by[p.key] = p; });
    // a period still trading is compared with the same number of sessions at the start of
    // the other (row.base, lib/adr_bridge.like_for_like), not the whole of it
    const rows = (g[cmp] || []).map(r => ({ ...r, p: by[r.key], p0: r.base || by[r.vs] }));
    const row = rows.find(r => r.key === pick) || rows[0] || null;
    return { by, rows, row, p: row && row.p, p0: row && row.p0 };
  }

  // "Nov 2026" or "Dec 2026 to date"; "Dec 2025, a year earlier"; like for like,
  // "the first 9 sessions of Nov 2026"
  const periodName = p => (p.partial ? `${p.label} to date` : p.label);
  function compareName(p0, grain, cmp) {
    const name = p0.like_for_like ? `the first ${p0.sessions} sessions of ${p0.label}` : p0.label;
    return cmp === 'yoy' ? `${name}, a year earlier` : name;
  }
  // For table heads and chart labels: "Nov 2026" or "Nov 2026, first 9"
  const shortName = p0 => (p0.like_for_like ? `${p0.label}, first ${p0.sessions}` : p0.label);
  // Weeks: the expiry cycle moves notional between weeks at a fraction of the premium
  const WEEK_CAVEAT = 'Between weeks the volume and price effects mostly offset: options notional piles up in the sessions before each expiry at a fraction of the premium, so read them together.';

  // The headline and deck: the change, then the drivers that made it, largest first
  function lede(v, grain, cmp) {
    if (!v || !v.row) return null;
    const { p, p0, row } = v, b = row.b;
    const diff = b.total;
    const dir = Math.abs(diff) < 0.005 ? 'level with' : `${diff > 0 ? 'up' : 'down'} ${cr(Math.abs(diff))} Cr on`;
    const head = `Revenue averaged ${cr(p.adr)} Cr a session in ${periodName(p)}, ${dir} ${compareName(p0, grain, cmp)}.`;
    const parts = DRIVERS.filter(([k]) => k !== 'recon').map(([k]) => ({ k, v: b[k] }))
      .sort((x, y) => Math.abs(y.v) - Math.abs(x.v))
      .map(x => `${DRIVER_LONG[x.k]} ${x.v >= 0 ? 'added' : 'took off'} ${cr(Math.abs(x.v))} Cr`);
    const first = parts[0].charAt(0).toUpperCase() + parts[0].slice(1);
    let deck = `${first}, ${parts[1]} and ${parts[2]}.`;
    const pp0 = ppn(p0), pp1 = ppn(p);
    if (pp0 && pp1) deck += ` An option cost ₹${num(pp1, 2)} per ₹100 of notional, against ₹${num(pp0, 2)}.`;
    if (Math.abs(b.recon) >= 0.05) deck += ` ${signedCr(b.recon)} Cr is revenue the commodity report does not carry.`;
    if (p0.like_for_like) deck += ` Like for like: the ${p.sessions} sessions so far against the first ${p0.sessions} of the ${p0.of} in ${p0.label}, so the expiries still to come count on neither side.`;
    if (grain === 'week') deck += ` ${WEEK_CAVEAT}`;
    return { head, deck };
  }

  // The waterfall's steps: the period compared with, each driver, the period shown
  function steps(v, grain, cmp) {
    if (!v || !v.row) return [];
    const { p, p0, row } = v, b = row.b;
    const sub = p0.like_for_like ? `first ${p0.sessions} sessions${cmp === 'yoy' ? ', a year earlier' : ''}` : cmp === 'yoy' ? 'a year earlier' : 'period before';
    const out = [{ key: 'start', label: p0.label, sub, value: p0.adr, from: 0, to: p0.adr, total: true }];
    let run = p0.adr;
    DRIVERS.forEach(([k, label]) => {
      out.push({ key: k, label, value: b[k], from: run, to: run + b[k] });
      run += b[k];
    });
    out.push({ key: 'end', label: p.label, sub: p.partial ? 'to date' : '', value: p.adr, from: 0, to: p.adr, total: true });
    return out;
  }

  // The driver table's rows: level in each period, its change, its effect and share of the change
  function driverRows(v) {
    if (!v || !v.row) return [];
    const { p, p0, row } = v, b = row.b;
    const share = e => (Math.abs(b.total) >= 0.01 ? e / b.total * 100 : null);
    return [
      { key: 'fut', label: 'Futures revenue', unit: '₹ Cr a session', l0: p0.fut, l1: p.fut, chg: pct(p0.fut, p.fut), effect: b.fut, share: share(b.fut), fmt: 'cr' },
      { key: 'vol', label: 'Options notional', unit: '₹ Cr a session', l0: p0.notl, l1: p.notl, chg: pct(p0.notl, p.notl), effect: b.vol, share: share(b.vol), fmt: 'big' },
      { key: 'price', label: 'Premium per ₹100 of notional', unit: 'what an option costs', l0: ppn(p0), l1: ppn(p), chg: pct(ppn(p0), ppn(p)), effect: b.price, share: share(b.price), fmt: 'ppn' },
      { key: 'opt', label: 'Options revenue', unit: 'volume and price together', l0: p0.opt, l1: p.opt, chg: pct(p0.opt, p.opt), effect: b.opt, share: share(b.opt), fmt: 'cr', sub: true },
      { key: 'recon', label: 'Not in the report', unit: 'reported less the report', l0: p0.recon, l1: p.recon, chg: null, effect: b.recon, share: share(b.recon), fmt: 'cr' },
      { key: 'total', label: 'Average daily revenue', unit: 'reported, ₹ Cr', l0: p0.adr, l1: p.adr, chg: pct(p0.adr, p.adr), effect: b.total, share: Math.abs(b.total) >= 0.01 ? 100 : null, fmt: 'cr', total: true },
    ];
  }

  // Each commodity group's split and the all-commodities line; mix = the groups' volume
  // effects less the total's (notional moving between commodities whose options cost differently)
  function groupRows(v, groups) {
    if (!v || !v.row) return null;
    const b = v.row.b;
    const rows = groups.map(g => ({ key: g.key, label: g.label, ...b.g[g.key] }));
    const sum = k => rows.reduce((s, r) => s + r[k], 0);
    return { rows, all: { fut: sum('fut'), vol: sum('vol'), price: sum('price'), total: sum('total') }, mix: b.mix, vol: b.vol, price: b.price };
  }

  // The history list: the last n rows (all when n is null), oldest first, for the chart
  const historyRows = (v, n) => (v ? (n ? v.rows.slice(0, n) : v.rows.slice()).reverse() : []);

  // Average OVX / GVZ close over a period's sessions (from its first to its last session date),
  // from /api/commodities?view=vix's daily rows [[date, ovx, gvz]]: { ovx, gvz } (null when none)
  function periodVix(p, doc) {
    if (!p || !doc || !Array.isArray(doc.daily)) return null;
    const keys = doc.daily_keys || ['ovx', 'gvz'], out = {};
    keys.forEach((k, i) => {
      const vs = doc.daily.filter(r => r[0] >= p.from && r[0] <= p.to && r[i + 1] > 0).map(r => r[i + 1]);
      out[k] = vs.length ? vs.reduce((a, b) => a + b, 0) / vs.length : null;
    });
    return out;
  }

  MCX.driversModel = { DRIVERS, view, lede, steps, driverRows, groupRows, historyRows, ppn, signedCr, cr, periodVix, compareName, shortName };
  if (window.MCX_TEST) return;

  // ════════════════════════════════════════════════════════════════════════
  //  View
  // ════════════════════════════════════════════════════════════════════════
  const $ = id => document.getElementById(id);
  const S = { grain: 'month', cmp: 'prev', hist: 12, pick: null, data: {}, vix: null, vixKey: 'ovx' };
  const HIST = [[12, 'Last 12'], [24, 'Last 24'], [null, 'All']];
  const url = g => `/api/commodity_dashboard?view=adr_bridge&grain=${g}`;

  // Gridline values covering [lo, hi]: niceTicks starts at the first step at or above lo
  function coverTicks(hi, lo) {
    const t = V.niceTicks(hi, 4, lo);
    const step = t.length > 1 ? t[1] - t[0] : Math.max(Math.abs(hi), 1);
    while (t[0] > lo + 1e-9) t.unshift(+(t[0] - step).toFixed(6));
    while (t[t.length - 1] < hi - 1e-9) t.push(+(t[t.length - 1] + step).toFixed(6));
    return t;
  }

  function table(head, rows) {
    return `<div class="table-scroll"><table class="v2-table"><thead><tr>${head.map(h => `<th scope="col">${h}</th>`).join('')}</tr></thead><tbody>`
      + rows.map(r => `<tr${r.cls ? ` class="${r.cls}"` : ''}>${(r.cells || r).map(c => `<td>${c}</td>`).join('')}</tr>`).join('')
      + '</tbody></table></div>';
  }
  const tone = v => (v > 0.005 ? 'up' : v < -0.005 ? 'down' : '');
  const eff = v => `<span class="${tone(v)}">${signedCr(v)}</span>`;
  const level = (v, f) => (v === null || v === undefined ? '—' : f === 'big' ? `₹${num(v, 0)}` : f === 'ppn' ? `₹${num(v, 3)}` : cr(v));

  function seg(el, items, cur, onPick) {
    el.innerHTML = items.map(([k, label]) => `<button type="button" data-k="${esc(String(k))}" aria-pressed="${String(k) === String(cur)}">${esc(label)}</button>`).join('');
    el.onclick = e => {
      const btn = e.target.closest('button');
      if (btn) onPick(btn.dataset.k);
    };
  }

  function renderStats(v) {
    const { p, p0, row } = v, b = row.b;
    const stat = (label, value, sub, cls) => `<div class="stat"><div class="stat-label">${label}</div><div class="stat-value${cls ? ' ' + cls : ''}">${value}</div>${sub ? `<div class="stat-sub">${sub}</div>` : ''}</div>`;
    $('drStats').innerHTML = [
      stat(esc(periodName(p)), `${cr(p.adr)} Cr`, `${p.sessions} sessions${p.skipped ? `; ${p.skipped} waiting for the report` : ''}`),
      stat('Change', `${signedCr(b.total)} Cr`, `${signedPct(pct(p0.adr, p.adr))} on ${esc(compareName(p0, S.grain, S.cmp))}`, tone(b.total)),
      stat('Options volume', `${signedCr(b.vol)} Cr`, `notional ${signedPct(pct(p0.notl, p.notl))}`, tone(b.vol)),
      stat('Price of options', `${signedCr(b.price)} Cr`, `₹${num(ppn(p), 3)} per ₹100 notional, against ₹${num(ppn(p0), 3)}`, tone(b.price)),
    ].join('');
  }

  // Horizontal waterfall: one row per step, so it reads the same at 390 px and 1440 px
  function waterfallSvg(w, st) {
    const rowH = 34, pad = [Math.min(170, Math.round(w * 0.38)), 72, 8, 24];
    const h = pad[2] + pad[3] + rowH * st.length;
    // The axis starts near the lowest point, not at zero: a change of a few per cent would
    // otherwise be a sliver beside two long bars. The totals' bars start at the axis.
    const pts = st.flatMap(k => (k.total ? [k.to] : [k.from, k.to]));
    const p0 = Math.min(...pts), p1 = Math.max(...pts), rng = (p1 - p0) || Math.max(p1 * 0.05, 0.1);
    const ticks = coverTicks(p1, Math.max(0, p0 - rng * 1.2));
    const lo = ticks[0], hi = ticks[ticks.length - 1], span = hi - lo || 1;
    st.forEach(k => { if (k.total) k.from = lo; });
    const x = v => pad[0] + (w - pad[0] - pad[1]) * (v - lo) / span;
    const s = [V.open(w, h, 'Waterfall: average daily revenue in the period compared with, each driver of the change, and the period shown')];
    ticks.forEach(t => {
      s.push(`<line x1="${x(t).toFixed(1)}" x2="${x(t).toFixed(1)}" y1="${pad[2]}" y2="${h - pad[3]}" class="${t === 0 ? 'c-axis' : 'c-grid'}"/>`);
      s.push(V.text(x(t), h - 6, 'c-tick', `₹${num(t, Number.isInteger(t) ? 0 : t * 10 === Math.round(t * 10) ? 1 : 2)}`, 'middle'));
    });
    st.forEach((k, i) => {
      const y = pad[2] + rowH * i, bh = 18, by = y + (rowH - bh) / 2;
      const x0 = x(Math.min(k.from, k.to)), x1 = x(Math.max(k.from, k.to));
      const cls = k.total ? 'c-bar' : `c-drv c-drv--${k.key}`;
      s.push(`<g><title>${esc(k.label)}: ${k.total ? cr(k.value) : signedCr(k.value)} Cr a session</title>`
        + `<rect x="${x0.toFixed(1)}" y="${by.toFixed(1)}" width="${Math.max(1.5, x1 - x0).toFixed(1)}" height="${bh}" rx="2" class="${cls}"/></g>`);
      if (i > 0) {
        const xp = x(st[i - 1].to);
        s.push(`<line x1="${xp.toFixed(1)}" x2="${xp.toFixed(1)}" y1="${(by - (rowH - bh)).toFixed(1)}" y2="${by.toFixed(1)}" class="c-cross"/>`);
      }
      s.push(V.text(pad[0] - 10, y + rowH / 2 + (k.sub ? -1 : 4), k.total ? 'c-label' : 'c-label2', esc(k.label), 'end'));
      if (k.sub) s.push(V.text(pad[0] - 10, y + rowH / 2 + 12, 'c-label3', esc(k.sub), 'end'));
      s.push(V.text(x1 + 6, y + rowH / 2 + 4, k.total ? 'c-label' : 'c-label2', k.total ? cr(k.value) : signedCr(k.value)));
    });
    s.push('</svg>');
    return s.join('');
  }

  // Each period's change, the drivers stacked above and below zero, and the total as a dot
  function historySvg(w, list) {
    const h = 260, pad = [52, 12, 12, 34];
    const up = list.map(r => DRIVERS.reduce((s, [k]) => s + Math.max(0, r.b[k]), 0));
    const dn = list.map(r => DRIVERS.reduce((s, [k]) => s + Math.min(0, r.b[k]), 0));
    const vmax = Math.max(0.1, ...up), vmin = Math.min(-0.1, ...dn);
    const ticks = coverTicks(vmax, vmin);
    const f = V.frame(w, h, ticks[ticks.length - 1], pad, ticks[0]);
    const bw = f.iw / Math.max(list.length, 1), bwid = Math.max(2, Math.min(28, bw * 0.7));
    const s = [V.open(w, h, 'Change in average daily revenue in each period, split by driver'), V.grid(f, ticks, v => (v > 0 ? '+' : v < 0 ? MINUS : '') + num(Math.abs(v), Math.abs(v) < 1 && v !== 0 ? 1 : 0))];
    const xs = [];
    const every = Math.ceil(list.length / Math.max(1, Math.floor(f.iw / 64)));
    list.forEach((r, i) => {
      const x = f.pl + bw * i + (bw - bwid) / 2, cx = x + bwid / 2;
      xs.push(cx);
      let pos = 0, neg = 0;
      const picked = v0 && r.key === v0.row.key;
      s.push(`<g class="dr-hbar${picked ? ' is-picked' : ''}" data-key="${esc(r.key)}">`);
      DRIVERS.forEach(([k]) => {
        const v = r.b[k];
        if (Math.abs(v) < 1e-6) return;
        const a = v > 0 ? pos : neg, b2 = a + v;
        if (v > 0) pos = b2; else neg = b2;
        const y0 = f.y(Math.max(a, b2)), y1 = f.y(Math.min(a, b2));
        s.push(`<rect x="${x.toFixed(1)}" y="${y0.toFixed(1)}" width="${bwid.toFixed(1)}" height="${Math.max(0.5, y1 - y0).toFixed(1)}" class="c-drv c-drv--${k}"/>`);
      });
      s.push(`<circle cx="${cx.toFixed(1)}" cy="${f.y(r.b.total).toFixed(1)}" r="3" class="c-dot c-dot--now"/>`);
      s.push(`<rect x="${(f.pl + bw * i).toFixed(1)}" y="${f.pt}" width="${bw.toFixed(1)}" height="${f.ih}" fill="transparent"/></g>`);
      if (i % every === 0 || i === list.length - 1) s.push(V.text(cx, h - 12, picked ? 'c-label' : 'c-tick', esc(shortLabel(r.p.label)), 'middle'));
    });
    s.push('</svg>');
    return { svg: s.join(''), f, xs };
  }
  let v0 = null;
  const shortLabel = l => l.replace(/^w\/c /, '').replace(/ (\d{4})$/, (m, y) => ` ’${y.slice(2)}`);

  function render() {
    const d = S.data[S.grain];
    if (!d) return;
    const v = view(d, S.grain, S.cmp, S.pick);
    v0 = v;
    MCX.fresh.kicker($('drKicker'), 'What moved revenue', 'commodity', d.last_report);
    if (!v || !v.row) {
      $('drHead').textContent = 'Not enough periods to compare yet.';
      $('drDeck').textContent = '';
      return;
    }
    const l = lede(v, S.grain, S.cmp);
    $('drHead').textContent = l.head;
    let deck = l.deck;
    if (d.last_revenue && d.last_report && d.last_revenue > d.last_report)
      deck += ` The ${fmt.dayMonth(d.last_revenue)} session waits for MCX's commodity report (it lands 05:30–07:00 IST).`;
    $('drDeck').textContent = deck;
    renderStats(v);

    const box = $('drWaterfall');
    box.innerHTML = waterfallSvg(Math.round(box.clientWidth) || 800, steps(v, S.grain, S.cmp));
    $('drWaterfallCap').textContent = `${periodName(v.p)} against ${compareName(v.p0, S.grain, S.cmp)}; the axis does not start at zero`;
    $('drLegend').innerHTML = DRIVERS.map(([k, label]) => `<span><i class="sw sw--drv-${k}"></i>${esc(label)}</span>`).join('') + '<span><i class="sw sw--bar"></i>Average daily revenue</span>';

    const dr = driverRows(v);
    $('drTable').innerHTML = table(['Driver', esc(shortName(v.p0)), esc(periodName(v.p)), 'Change', 'Effect on ADR, ₹ Cr', 'Share of the change'],
      dr.map(r => ({ cls: r.total ? 'total' : r.sub ? 'row-sub' : '',
        cells: [`${esc(r.label)}<small>${esc(r.unit)}</small>`, level(r.l0, r.fmt), level(r.l1, r.fmt), signedPct(r.chg),
          eff(r.effect), r.share === null ? '—' : `${num(r.share, 0)}%`] })));

    const gr = groupRows(v, d.groups);
    $('drGroups').innerHTML = table(['Commodity', 'Futures', 'Options volume', 'Price of options', 'Total', 'Share of the change'],
      [...gr.rows.map(r => [`<i class="sw k-${esc(r.key)}"></i> ${esc(r.label)}`, eff(r.fut), eff(r.vol), eff(r.price), eff(r.total),
        Math.abs(v.row.b.total) >= 0.01 ? `${num(r.total / v.row.b.total * 100, 0)}%` : '—']),
      { cls: 'total', cells: ['All commodities', eff(gr.all.fut), eff(gr.all.vol), eff(gr.all.price), eff(gr.all.total), ''] }]);
    $('drGroupsNote').textContent = `Each commodity's options change is split on its own notional and premium. Their volume effects add to ${signedCr(gr.all.vol)} Cr, the total's to ${signedCr(gr.vol)} Cr: the ${signedCr(gr.mix)} Cr between is mix, notional moving between commodities whose options cost differently, so it sits in the total's price effect. With the futures and the revenue not in the report the rows add up to the change exactly.`;

    renderHistory(v);
    renderVix(v);
  }

  function renderHistory(v) {
    const list = historyRows(v, S.hist);
    const box = $('drHistory');
    const hs = historySvg(Math.round(box.clientWidth) || 800, list);
    box.innerHTML = hs.svg;
    box.querySelectorAll('.dr-hbar').forEach(g => g.addEventListener('click', () => { S.pick = g.dataset.key; render(); }));
    V.hover(box, hs.f, hs.xs, i => {
      const r = list[i];
      return `<strong>${esc(periodName(r.p))}</strong> against ${esc(shortName(r.p0))}<br>`
        + DRIVERS.map(([k, label]) => `${esc(label)} ${signedCr(r.b[k])}`).join('<br>')
        + `<br><strong>Change ${signedCr(r.b.total)} Cr</strong><br><span class="c-tip-sub">Click to show this period</span>`;
    });
    // the hover's hit area sits on top: pass its clicks to the bar under the pointer
    const hit = box.querySelector('svg > rect[fill="transparent"]:last-of-type');
    if (hit) hit.addEventListener('click', e => {
      const r = box.querySelector('svg').getBoundingClientRect(), px = e.clientX - r.left;
      let best = 0, dist = Infinity;
      hs.xs.forEach((x, i) => { if (Math.abs(x - px) < dist) { dist = Math.abs(x - px); best = i; } });
      if (list[best]) { S.pick = list[best].key; render(); }
    });
    $('drHistTable').innerHTML = table(['Period', 'ADR, ₹ Cr', 'Change', ...DRIVERS.map(([, l]) => esc(l)), ''],
      v.rows.slice(0, S.hist || v.rows.length).map(r => ({ cls: r.key === v.row.key ? 'row-picked' : '',
        cells: [esc(periodName(r.p)), cr(r.p.adr), eff(r.b.total), ...DRIVERS.map(([k]) => eff(r.b[k])),
          r.key === v.row.key ? '<span class="muted">shown</span>' : `<button type="button" class="link-btn" data-pick="${esc(r.key)}">Show</button>`] })));
    $('drHistTable').onclick = e => {
      const b = e.target.closest('button[data-pick]');
      if (b) { S.pick = b.dataset.pick; render(); window.scrollTo({ top: $('drStats').getBoundingClientRect().top + window.scrollY - 80, behavior: 'smooth' }); }
    };
  }

  // ── Commodity volatility: OVX / GVZ beside the split (not a driver) ──
  const vixUrl = '/api/commodities?view=vix';
  const zText = z => (z === null || z === undefined ? '—' : `${z > 0 ? '+' : z < 0 ? MINUS : ''}${num(Math.abs(z), 2)}`);
  const share = v => (v === null || v === undefined ? '—' : `${num(v * 100, 0)}%`);
  const fwd = v => (v === null || v === undefined ? '—' : signedPct(v * 100));

  // 10-year weekly closes with the mean and ±1 / ±2 sigma bands
  function vixSvg(w, s) {
    const h = 220, st = s.stats, rows = s.weekly;
    const vmax = Math.max(st.mean + 2 * st.sd, ...rows.map(r => r[1]));
    const ticks = coverTicks(vmax, 0);
    const f = V.frame(w, h, ticks[ticks.length - 1], [40, 12, 10, 26], 0);
    const x = i => f.pl + f.iw * i / Math.max(rows.length - 1, 1);
    const band = (a, b, cls) => `<rect x="${f.pl}" width="${f.iw}" y="${f.y(Math.min(b, f.vmax)).toFixed(1)}" height="${(f.y(Math.max(a, 0)) - f.y(Math.min(b, f.vmax))).toFixed(1)}" class="${cls}"/>`;
    const out = [V.open(w, h, `${s.short}: weekly closes over 10 years with the mean and one and two standard deviations either side`),
      band(st.mean - 2 * st.sd, st.mean + 2 * st.sd, 'c-band c-soft'), band(st.mean - st.sd, st.mean + st.sd, 'c-band'),
      V.grid(f, ticks, v => num(v, 0)),
      `<line x1="${f.pl}" x2="${f.w - f.pr}" y1="${f.y(st.mean).toFixed(1)}" y2="${f.y(st.mean).toFixed(1)}" class="c-typical"/>`,
      `<path d="${rows.map((r, i) => `${i ? 'L' : 'M'}${x(i).toFixed(1)},${f.y(r[1]).toFixed(1)}`).join('')}" class="c-line" style="stroke-width:1.5px"/>`];
    let lastYear = '';
    rows.forEach((r, i) => {
      const y = r[0].slice(0, 4);
      if (y !== lastYear && r[0].slice(5, 7) === '01') { lastYear = y; if (+y % 2 === 0) out.push(V.text(x(i), h - 8, 'c-tick', y, 'middle')); }
    });
    const last = rows[rows.length - 1];
    out.push(`<circle cx="${x(rows.length - 1).toFixed(1)}" cy="${f.y(last[1]).toFixed(1)}" r="3.5" class="c-dot c-dot--now"/>`);
    out.push('</svg>');
    return out.join('');
  }

  function renderVix(v) {
    const el = $('drVix'), doc = S.vix;
    if (!el || !doc || !doc.series) return;
    el.hidden = false;
    const keys = Object.keys(doc.series);
    if (v && v.p && v.p0) {
      const a = periodVix(v.p0, doc), b = periodVix(v.p, doc);
      $('drVixTable').innerHTML = table(['Average close', esc(shortName(v.p0)), esc(periodName(v.p)), 'Change'],
        keys.map(k => [esc(doc.series[k].short), a[k] === null ? '—' : num(a[k], 1), b[k] === null ? '—' : num(b[k], 1),
          a[k] && b[k] ? signedPct(pct(a[k], b[k])) : '—']));
    }
    const k = S.vixKey in doc.series ? S.vixKey : keys[0], s = doc.series[k], st = s.stats;
    seg($('drVixKey'), keys.map(x => [x, doc.series[x].short]), k, x => { S.vixKey = x; renderVix(v0); });
    $('drVixNow').innerHTML = keys.map(x => {
      const t = doc.series[x].stats.latest;
      return t ? `<span><strong>${esc(doc.series[x].short)} ${num(t.vix, 2)}</strong> on ${esc(fmt.dayMonth(t.date))}, z ${zText(t.z)}</span>` : '';
    }).join(' · ');
    const box = $('drVixChart');
    box.innerHTML = vixSvg(Math.round(box.clientWidth) || 800, s);
    $('drVixCap').textContent = `${s.name} (${s.short}), weekly closes ${fmt.dayMonth(s.from)} ${s.from.slice(0, 4)} to ${fmt.dayMonth(s.to)} ${s.to.slice(0, 4)}: mean ${num(st.mean, 1)}, σ ${num(st.sd, 1)}; ${share(st.latest && st.latest.pct_below)} of closes were below the latest.`;
    $('drVixFit').innerHTML = table(['MCX revenue against', 'Elasticity (β)', 'R² the index adds', 'Sessions'],
      keys.map(x => { const f = doc.series[x].fit; return [`${esc(doc.series[x].short)}, previous US close`, f ? num(f.beta, 2) : '—', f ? `${num(f.r2_vix * 100, 1)}%` : '—', f ? num(f.n, 0) : '—']; }));
    const pr = s.projection || [];
    $('drVixProj').innerHTML = pr.length ? table([`${esc(s.short)}`, 'Against its 45-session average', 'Average daily revenue, ₹ Cr', 'Against the last 45 sessions'],
      pr.map(r => ({ cls: r.latest ? 'row-picked' : r.outside ? 'row-sub' : '',
        cells: [`${num(r.vix, r.latest ? 2 : 0)}${r.latest ? ' <small>latest close</small>' : r.outside ? ' <small>outside the fitted range</small>' : ''}`,
          signedPct(r.vs_v45_pct), cr(r.adr), signedPct(r.adr_pct)] }))) : '<p class="muted">Not enough sessions to fit yet.</p>';
    $('drVixLow').innerHTML = table(['', 'Latest session', 'Sessions flagged', 'Next 45 against last 45: flagged', 'Other sessions', 'Higher after: flagged', 'Other sessions'],
      keys.map(x => {
        const t = doc.series[x].low_rising;
        if (!t || !t.now) return [esc(doc.series[x].short), '—', '—', '—', '—', '—', '—'];
        return [esc(doc.series[x].short),
          `${t.now.flag ? '<span class="up">Low and rising</span>' : 'No'}<small>${esc(fmt.dayMonth(t.now.date))}: z ${zText(t.now.z)}, ADR20 ${signedPct(t.now.gap * 100)} on ADR45</small>`,
          `${num(t.flagged, 0)} of ${num(t.n, 0)}`, `${fwd(t.fwd_flag)} <small>${num(t.n_fwd_flag, 0)} sessions</small>`,
          `${fwd(t.fwd_other)} <small>${num(t.n_fwd_other, 0)} sessions</small>`, share(t.up_flag), share(t.up_other)];
      }));
    $('drVixNote').textContent = `MCX trades to 23:30 IST, into the US session, so each session is paired with the previous US close. Elasticity: ln(revenue ÷ its 45-session average) on ln(index ÷ its 45-session average) with weekday dummies, sessions from ${fmt.dayMonth(doc.fit_from)} ${doc.fit_from.slice(0, 4)}; the projection is the last 45 sessions' ₹${num(doc.adr45, 2)} Cr × (index ÷ its 45-session average)^β. Low and rising: the index below its 10-year mean that day and the 20-session average at least 5% above the 45-session one; then the next 45 sessions against the 45 to that one. Descriptive, not a backtest: z uses today's 10-year mean and σ, and the 45-session windows overlap. As ExchangesDash's commodity VIX panel works them out.`;
  }

  function loadVix() {
    fetchRanged(vixUrl).then(d => {
      if (!d.success) throw new Error(d.error || 'No data');
      S.vix = d;
      renderVix(v0);
    }).catch(e => { $('drVix').hidden = false; MCX.ui.fail($('drVixPanel'), 'OVX and GVZ', e, loadVix); });
  }

  function controls() {
    seg($('drGrain'), Object.entries(GRAIN_LABEL), S.grain, k => { S.grain = k; S.pick = null; load(); });
    seg($('drCmp'), Object.entries(CMP_LABEL), S.cmp, k => { S.cmp = k; S.pick = null; controls(); render(); });
    seg($('drHist'), HIST.map(([n, l]) => [n === null ? 'all' : n, l]), S.hist === null ? 'all' : S.hist, k => { S.hist = k === 'all' ? null : +k; controls(); render(); });
  }

  function load() {
    controls();
    const g = S.grain;
    fetchRanged(url(g)).then(d => {
      if (!d.success) throw new Error(d.error || 'No data');
      S.data[g] = d;
      if (g === S.grain) render();
    }).catch(e => MCX.ui.failPage('dr', { title: 'What moved revenue', box: $('drWaterfall'), what: 'the revenue drivers', err: e, retry: load }));
  }

  let resizeBound = false;
  function mount() {
    load();
    loadVix();
    if (!resizeBound && window.ResizeObserver) {
      resizeBound = true;
      let w = 0, queued = false;
      new ResizeObserver(() => {
        if (queued) return; queued = true;
        requestAnimationFrame(() => { queued = false; const el = $('drWaterfall'); if (el && Math.abs(el.clientWidth - w) > 2) { w = el.clientWidth; render(); } });
      }).observe($('drWaterfall'));
    }
  }

  MCX.revenue = MCX.revenue || {};
  MCX.revenue.drivers = { mount, render, state: S };
})();

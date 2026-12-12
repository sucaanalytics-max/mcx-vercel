/* MCX Revenue Monitor: Revenue > Competition, NSE's share of India's commodity derivatives
   against MCX per underlying, and the MCX revenue it puts at risk.
   Data: /api/commodity_dashboard?view=competition (lib/competition.py, a port of ExchangesDash's
   competition tab: dashboard/js/19-mcx-competition.js). Every figure is worked out on the
   server for each window; the page only applies the substitution shares a reader sets
   (kept in this browser) and the valuation inputs to the window's split.
   Charts are SVG coloured by CSS variables (v2.css). */
(function () {
  'use strict';
  const fmt = MCX.fmt, num = fmt.num, V = MCX.svg, esc = V.esc;
  const MINUS = '−';

  // ════════════════════════════════════════════════════════════════════════
  //  Model: pure functions (scripts/test_competition_js.js)
  // ════════════════════════════════════════════════════════════════════════
  const METRICS = [['prem', 'Options premium'], ['onot', 'Options notional'], ['fut', 'Futures notional']];
  const SUB_KEY = 'mcx.competition.subs';

  const isNum = v => typeof v === 'number' && isFinite(v);
  // ₹ Cr with as many decimals as small figures need (ccCr)
  const crText = v => {
    if (!isNum(v)) return '—';
    if (v === 0) return '₹0';
    const a = Math.abs(v), dp = a >= 1000 ? 0 : a >= 10 ? 1 : a >= 1 ? 2 : a >= 0.01 ? 3 : 4;
    return `${v < 0 ? MINUS : ''}₹${num(a, dp)}`;
  };
  // A share 0–1 as a per cent, one decimal under 10 %
  const pctText = s => (isNum(s) ? `${s < 0 ? MINUS : ''}${num(Math.abs(s) * 100, Math.abs(s) < 0.1 ? 1 : 0)}%` : '—');
  // The change between two shares, in percentage points
  const ppText = (cur, prev) => {
    if (!isNum(cur) || !isNum(prev)) return '—';
    const d = (cur - prev) * 100;
    if (Math.abs(d) < 0.05) return '0.0 pp';
    return `${d > 0 ? '+' : MINUS}${num(Math.abs(d), Math.abs(d) < 10 ? 1 : 0)} pp`;
  };
  const signedPct = f => (isNum(f) ? `${f > 0 ? '+' : f < 0 ? MINUS : ''}${num(Math.abs(f) * 100, 1)}%` : '—');

  // Substitution shares: the server's defaults overridden by this browser's, each 0–100
  function subs(defaults, saved) {
    const out = { ord: defaults.ord, exp: defaults.exp };
    if (saved && typeof saved === 'object') {
      for (const k of ['ord', 'exp']) if (isNum(saved[k]) && saved[k] >= 0 && saved[k] <= 100) out[k] = saved[k];
    }
    return out;
  }

  // ccRiskLoss: the estimated loss over the window's sessions, null when the split is unknown
  const riskLoss = (t, sub) => (!t || t.ord === null || t.ord === undefined ? null : t.ord * sub.ord / 100 + t.exp * sub.exp / 100);

  // ccRiskYear: a year of a per-session loss at MCX's sessions, PAT margin, shares and P/E
  function riskYear(perDay, inp) {
    const rev = perDay * inp.sessions, pat = rev * inp.pat_margin_pct / 100;
    const eps = inp.shares_cr > 0 ? pat / inp.shares_cr : null;
    return { rev, pat, eps, value: eps === null ? null : eps * inp.pe_base };
  }

  // The window's revenue at risk, per session and as a share of MCX's revenue, with the year
  function risk(w, sub, inp) {
    const t = w && w.risk;
    if (!t || !t.days) return null;
    const n = t.days, frac = x => (t.mcx > 0 && isNum(x) ? x / t.mcx : null);
    const loss = riskLoss(t, sub);
    const p = w.prev_risk && w.prev_risk.days && w.prev_risk.mcx > 0 ? w.prev_risk : null;
    const lossPrev = p ? riskLoss(p, sub) : null;
    return {
      days: n, unknown: t.unknown, mcx: t.mcx / n,
      ceil: t.ceil / n, ceilFrac: frac(t.ceil), ceilPrev: p ? p.ceil / p.mcx : null,
      ord: isNum(t.ord) ? t.ord / n : null, ordFrac: frac(t.ord),
      exp: isNum(t.exp) ? t.exp / n : null, expFrac: frac(t.exp),
      loss: isNum(loss) ? loss / n : null, lossFrac: frac(loss), lossPrev: isNum(lossPrev) ? lossPrev / p.mcx : null,
      year: isNum(loss) ? riskYear(loss / n, inp) : null,
      yearShare: isNum(loss) && t.mcx > 0 ? loss / t.mcx : null,
      // MCX's realised options rate, Rs per crore of premium a side
      mcxOptRate: t.mcx_prem > 0 ? t.mcx_opt / t.mcx_prem * 1e7 / 2 : null,
    };
  }

  // The headline and deck for a window
  function lede(w, r, sub) {
    if (!w) return { head: 'No session has both exchanges’ figures yet.', deck: '' };
    const sh = w.prem_share;
    const head = `NSE took ${pctText(sh)} of commodity options premium ${w.label.endsWith('to date') ? `in ${w.label}` : `over ${w.label}`}.`;
    if (!r) return { head, deck: 'MCX’s revenue for these sessions has not loaded, so the revenue at risk is not worked out.' };
    let deck = `At MCX’s own fees the same volume would be ${crText(r.ceil)} Cr a day, ${pctText(r.ceilFrac)} of MCX’s revenue.`;
    if (r.loss !== null) deck += ` If ${sub.ord}% of NSE’s ordinary-day volume and ${sub.exp}% of its expiry-window volume would otherwise trade on MCX, MCX loses about ${crText(r.loss)} Cr a day (${pctText(r.lossFrac)}).`;
    else deck += ` The split between NSE’s expiry window and ordinary days is known once ${r.unknown} session${r.unknown === 1 ? ' is' : 's are'} re-read with NSE’s expiries.`;
    return { head, deck };
  }

  // Monthly series for the share chart: [{month, v}] (v: NSE's share 0–1 or null)
  const shareSeries = (d, und, metric) => (d.monthly || []).map(m => ({ month: m.month, days: m.days, v: m.share && m.share[und] ? m.share[und][metric] : null }));

  // Monthly revenue at risk as shares of MCX's revenue: [{month, ord, exp, unknown, loss}]
  function riskSeries(d, sub) {
    return (d.monthly || []).filter(m => m.risk && m.risk.days > 0 && m.risk.mcx > 0).map(m => {
      const t = m.risk, f = x => (isNum(x) ? x / t.mcx : null), loss = riskLoss(t, sub);
      return { month: m.month, days: t.days, ord: f(t.ord), exp: f(t.exp), unknown: t.ord === null ? f(t.ceil) : null,
        loss: f(loss), mcx: t.mcx / t.days };
    });
  }

  MCX.competitionModel = { subs, riskLoss, riskYear, risk, lede, shareSeries, riskSeries, crText, pctText, ppText, signedPct };
  if (window.MCX_TEST) return;

  // ════════════════════════════════════════════════════════════════════════
  //  View
  // ════════════════════════════════════════════════════════════════════════
  const $ = id => document.getElementById(id);
  const S = { data: null, win: '20d', und: 'all', metric: 'prem', grow: 'prem', sub: null };
  const URL = '/api/commodity_dashboard?view=competition';
  const WIN_LABEL = { day: 'Latest day', '20d': '20 sessions', mtd: 'Month', qtd: 'Quarter', fytd: 'FY' };
  const monthShort = ym => { const [y, m] = ym.split('-'); return `${['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'][+m - 1]} ’${y.slice(2)}`; };
  const monthLong = ym => { const [y, m] = ym.split('-'); return `${['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'][+m - 1]} ${y}`; };

  function savedSubs() {
    try { return JSON.parse(MCX.storage.get(SUB_KEY, 'null')); } catch (e) { return null; }
  }
  function saveSubs(sub, def) {
    const o = {};
    for (const k of ['ord', 'exp']) if (sub[k] !== def[k]) o[k] = sub[k];
    MCX.storage.set(SUB_KEY, Object.keys(o).length ? JSON.stringify(o) : 'null');
  }
  const subDefaults = d => ({ ord: d.inputs.sub_ordinary_pct, exp: d.inputs.sub_expiry_pct });

  function coverTicks(hi, lo) {
    const t = V.niceTicks(hi, 4, lo);
    const step = t.length > 1 ? t[1] - t[0] : Math.max(Math.abs(hi), 1);
    while (t[0] > lo + 1e-9) t.unshift(+(t[0] - step).toFixed(6));
    while (t[t.length - 1] < hi - 1e-9) t.push(+(t[t.length - 1] + step).toFixed(6));
    return t;
  }
  function table(head, rows, opts) {
    const o = opts || {};
    return `<div class="table-scroll"><table class="v2-table">${o.thead || `<thead><tr>${head.map(h => `<th scope="col">${h}</th>`).join('')}</tr></thead>`}<tbody>`
      + rows.map(r => `<tr${r.cls ? ` class="${r.cls}"` : ''}>${(r.cells || r).map(c => `<td>${c}</td>`).join('')}</tr>`).join('')
      + '</tbody></table></div>';
  }
  function seg(el, items, cur, onPick) {
    el.innerHTML = items.map(([k, label]) => `<button type="button" data-k="${esc(String(k))}" aria-pressed="${String(k) === String(cur)}">${esc(label)}</button>`).join('');
    el.onclick = e => { const b = e.target.closest('button'); if (b) onPick(b.dataset.k); };
  }
  const stat = (label, value, sub, cls) => `<div class="stat"><div class="stat-label">${label}</div><div class="stat-value${cls ? ' ' + cls : ''}">${value}</div>${sub ? `<div class="stat-sub">${sub}</div>` : ''}</div>`;
  // NSE gaining share is MCX losing it: a rise is shown red, a fall green, under 0.05 pp plain
  const ppSpan = (cur, prev) => { const t = ppText(cur, prev); return t === '—' || t === '0.0 pp' ? t : `<span class="${cur > prev ? 'down' : 'up'}">${t}</span>`; };

  // Bars by month, stacked, with an optional dot series; values are shares 0–1
  function barsSvg(w, rows, stacks, dotKey, aria) {
    const h = 240, pad = [44, 12, 12, 30];
    const tops = rows.map(r => stacks.reduce((s, [k]) => s + (isNum(r[k]) ? r[k] : 0), 0));
    const dots = dotKey ? rows.map(r => r[dotKey]).filter(isNum) : [];
    const vmax = Math.max(0.01, ...tops, ...dots);
    const ticks = coverTicks(vmax * 100, 0).map(t => t / 100);
    const f = V.frame(w, h, ticks[ticks.length - 1], pad, 0);
    const bw = f.iw / Math.max(rows.length, 1), bwid = Math.max(2, Math.min(26, bw * 0.7));
    const s = [V.open(w, h, aria), V.grid(f, ticks, v => `${num(v * 100, v * 100 < 10 && v > 0 && !Number.isInteger(+(v * 100).toFixed(6)) ? 1 : 0)}%`)];
    const xs = [], every = Math.ceil(rows.length / Math.max(1, Math.floor(f.iw / 56)));
    rows.forEach((r, i) => {
      const x = f.pl + bw * i + (bw - bwid) / 2, cx = x + bwid / 2;
      xs.push(cx);
      let base = 0;
      stacks.forEach(([k, cls]) => {
        const v = r[k];
        if (!isNum(v) || v <= 0) return;
        const y0 = f.y(base + v), y1 = f.y(base);
        s.push(`<rect x="${x.toFixed(1)}" y="${y0.toFixed(1)}" width="${bwid.toFixed(1)}" height="${Math.max(0.5, y1 - y0).toFixed(1)}" class="${cls}${r.partial ? ' cc-partial' : ''}"/>`);
        base += v;
      });
      if (dotKey && isNum(r[dotKey])) s.push(`<circle cx="${cx.toFixed(1)}" cy="${f.y(r[dotKey]).toFixed(1)}" r="3" class="c-dot c-dot--now"/>`);
      if (i % every === 0 || i === rows.length - 1) s.push(V.text(cx, h - 10, 'c-tick', esc(monthShort(r.month)), 'middle'));
    });
    s.push('</svg>');
    return { svg: s.join(''), f, xs };
  }

  function render() {
    const d = S.data;
    if (!d) return;
    const def = subDefaults(d), inp = d.inputs;
    if (!S.sub) S.sub = subs(def, savedSubs());
    const w = d.windows[S.win] || d.windows['20d'];
    const r = risk(w, S.sub, inp);
    MCX.fresh.kicker($('ccKicker'), 'NSE competition', 'nse_commodity', d.last_date);
    const l = lede(w, r, S.sub);
    $('ccHead').textContent = l.head;
    let deck = l.deck;
    if (d.pending_mcx && d.pending_mcx.length)
      deck += ` NSE’s ${d.pending_mcx.map(x => fmt.dayMonth(x)).join(', ')} ${d.pending_mcx.length === 1 ? 'session waits' : 'sessions wait'} for MCX’s commodity report (it lands 05:30–07:00 IST).`;
    $('ccDeck').textContent = deck;
    seg($('ccWin'), d.window_order.map(k => [k, WIN_LABEL[k] || k]), S.win, k => { S.win = k; render(); });
    $('ccWinNote').textContent = `${w.label} · ${num(w.days, 0)} session${w.days === 1 ? '' : 's'}${w.prev_label ? ` · compared with ${w.prev_label}` : ''}`;

    const all = w.table.find(t => t.key === 'all') || {};
    $('ccStats').innerHTML = [
      stat('NSE share, options premium', pctText(w.prem_share), `${ppSpan(w.prem_share, all.prem && all.prem.prev)} on ${esc(w.prev_label || 'the window before')}`),
      stat('NSE volume at MCX’s fees', r ? `${crText(r.ceil)} Cr` : '—', r ? `a day · ${pctText(r.ceilFrac)} of MCX’s ${crText(r.mcx)} Cr` : 'needs MCX’s revenue'),
      stat('In NSE’s expiry window', r && r.exp !== null ? `${crText(r.exp)} Cr` : '—', r && r.exp !== null ? `a day · ${pctText(r.expFrac)} of MCX’s revenue` : 'split not known yet'),
      stat('Estimated loss', r && r.loss !== null ? `${crText(r.loss)} Cr` : '—', r && r.loss !== null ? `a day · ${pctText(r.lossFrac)} at ${S.sub.ord}% / ${S.sub.exp}%` : 'split not known yet', 'down'),
    ].join('');

    renderRisk(d, w, r, inp, def);
    renderTable(w);
    renderShare(d);
    renderGrow(d, w);
    renderEvents(d);
  }

  function renderRisk(d, w, r, inp, def) {
    const box = $('ccSubs');
    if (!box.dataset.bound) {
      box.dataset.bound = '1';
      box.innerHTML = `<div class="hin"><label for="ccSubOrd">Of NSE’s ordinary-day volume, would trade on MCX</label><span class="hin-box"><input type="number" id="ccSubOrd" min="0" max="100" step="5" inputmode="decimal"><small>%</small></span></div>`
        + `<div class="hin"><label for="ccSubExp">Of its expiry-window volume</label><span class="hin-box"><input type="number" id="ccSubExp" min="0" max="100" step="5" inputmode="decimal"><small>%</small></span></div>`
        + '<div class="hin"><span id="ccSubSrc"></span><button type="button" class="link-btn" id="ccSubReset">Reset</button></div>';
      const onIn = () => {
        const o = +$('ccSubOrd').value, e = +$('ccSubExp').value;
        const okO = $('ccSubOrd').value !== '' && o >= 0 && o <= 100, okE = $('ccSubExp').value !== '' && e >= 0 && e <= 100;
        $('ccSubOrd').setAttribute('aria-invalid', String(!okO)); $('ccSubExp').setAttribute('aria-invalid', String(!okE));
        if (!okO || !okE) return;
        S.sub = { ord: o, exp: e };
        saveSubs(S.sub, subDefaults(S.data));
        render();
      };
      $('ccSubOrd').addEventListener('input', onIn);
      $('ccSubExp').addEventListener('input', onIn);
      $('ccSubReset').addEventListener('click', () => { S.sub = subDefaults(S.data); saveSubs(S.sub, S.sub); syncSubs(); render(); });
    }
    syncSubs();
    const edited = S.sub.ord !== def.ord || S.sub.exp !== def.exp;
    $('ccSubSrc').textContent = edited ? `Edited in this browser; the Tusk defaults are ${def.ord}% and ${def.exp}%` : `The Tusk defaults (${def.ord}% and ${def.exp}%)`;
    $('ccSubReset').hidden = !edited;

    const y = r && r.year;
    $('ccYear').innerHTML = [
      stat('Estimated loss a year', y ? `₹${num(y.rev, 0)} Cr` : '—', y ? `${num(inp.sessions, 0)} sessions · ${pctText(r.yearShare)} of MCX’s transaction revenue at this pace` : ''),
      stat('PAT a year', y ? `₹${num(y.pat, 0)} Cr` : '—', `at a ${num(inp.pat_margin_pct, 0)}% PAT margin`),
      stat('EPS', y && y.eps !== null ? `₹${num(y.eps, 2)}` : '—', `${num(inp.shares_cr, 2)} Cr shares`),
      stat('Value a share', y && y.value !== null ? `₹${num(y.value, 0)}` : '—', `EPS × base P/E ${num(inp.pe_base, 0)}, undiscounted`, 'down'),
    ].join('');
    const rate = r && r.mcxOptRate;
    $('ccRiskRead').textContent = r ? `${w.label}: ${num(r.days, 0)} sessions with MCX’s revenue. MCX earned about ₹${num(rate, 0)} per crore of options premium a side; its futures and options rates that session price NSE’s volume.` : '';

    const rows = riskSeries(d, S.sub);
    const last = rows[rows.length - 1];
    if (last && last.month === d.last_date.slice(0, 7)) last.partial = true;
    const box2 = $('ccRiskChart');
    const b = barsSvg(Math.round(box2.clientWidth) || 800, rows, [['ord', 'c-drv c-drv--fut'], ['exp', 'c-drv c-drv--vol'], ['unknown', 'c-drv c-drv--recon']], 'loss',
      'Each month: NSE volume at MCX fees as a share of MCX revenue, ordinary days and the expiry window, and the estimated loss');
    box2.innerHTML = b.svg;
    V.hover(box2, b.f, b.xs, i => {
      const m = rows[i];
      return `<strong>${esc(monthLong(m.month))}${m.partial ? ' to date' : ''}</strong> · ${num(m.days, 0)} sessions<br>`
        + (m.unknown !== null ? `NSE volume at MCX fees ${pctText(m.unknown)} (split not known)` : `Ordinary days ${pctText(m.ord)}<br>Expiry window ${pctText(m.exp)}`)
        + `<br><strong>Estimated loss ${pctText(m.loss)}</strong><br><span class="c-tip-sub">MCX revenue ${crText(m.mcx)} Cr a day</span>`;
    });
  }

  function syncSubs() {
    if (document.activeElement !== $('ccSubOrd')) $('ccSubOrd').value = S.sub.ord;
    if (document.activeElement !== $('ccSubExp')) $('ccSubExp').value = S.sub.exp;
    $('ccSubOrd').removeAttribute('aria-invalid'); $('ccSubExp').removeAttribute('aria-invalid');
  }

  function renderTable(w) {
    const thead = `<thead><tr><th scope="col" rowspan="2">Underlying</th><th scope="colgroup" colspan="4">Futures, notional ₹ Cr a day</th>`
      + `<th scope="colgroup" colspan="4">Options, premium ₹ Cr a day</th><th scope="col" rowspan="2">Options notional, NSE share</th></tr>`
      + `<tr><th scope="col">NSE</th><th scope="col">MCX</th><th scope="col">NSE share</th><th scope="col">vs before</th>`
      + `<th scope="col">NSE</th><th scope="col">MCX</th><th scope="col">NSE share</th><th scope="col">vs before</th></tr></thead>`;
    const rows = w.table.map(t => ({
      cls: t.key === 'all' ? 'total' : t.mcx_only ? 'row-sub' : '',
      cells: [`${esc(t.label)}${t.nse_only ? ' <small>NSE only</small>' : t.mcx_only ? ' <small>MCX only</small>' : ''}`,
        crText(t.fut.nse), crText(t.fut.mcx), `<strong>${pctText(t.fut.share)}</strong>`, ppSpan(t.fut.share, t.fut.prev),
        crText(t.prem.nse), crText(t.prem.mcx), `<strong>${pctText(t.prem.share)}</strong>`, ppSpan(t.prem.share, t.prem.prev),
        pctText(t.onot.share)],
    }));
    $('ccTable').innerHTML = table(null, rows, { thead });
  }

  function renderShare(d) {
    seg($('ccUnd'), d.chart_unds, S.und, k => { S.und = k; renderShare(d); });
    seg($('ccMetric'), METRICS, S.metric, k => { S.metric = k; renderShare(d); });
    const rows = shareSeries(d, S.und, S.metric).map(x => ({ month: x.month, days: x.days, v: x.v }));
    const last = rows[rows.length - 1];
    if (last && last.month === d.last_date.slice(0, 7)) last.partial = true;
    const box = $('ccShareChart');
    const b = barsSvg(Math.round(box.clientWidth) || 800, rows, [['v', 'c-bar']], null, 'NSE share by month');
    box.innerHTML = b.svg;
    const und = (d.chart_unds.find(u => u[0] === S.und) || [, S.und])[1], met = (METRICS.find(m => m[0] === S.metric) || [, S.metric])[1];
    V.hover(box, b.f, b.xs, i => `<strong>${esc(monthLong(rows[i].month))}${rows[i].partial ? ' to date' : ''}</strong><br>NSE share ${pctText(rows[i].v)}<br><span class="c-tip-sub">${esc(und)}, ${esc(met.toLowerCase())}; ${num(rows[i].days, 0)} sessions</span>`);
    $('ccShareCap').textContent = `${und}, ${met.toLowerCase()}: NSE ÷ (NSE + MCX) in ₹ each month`;
  }

  function renderGrow(d, w) {
    seg($('ccGrow'), d.grow_measures, S.grow, k => { S.grow = k; renderGrow(d, d.windows[S.win]); });
    const label = (d.grow_measures.find(m => m[0] === S.grow) || [, ''])[1];
    const ss = w.shift && w.shift[S.grow];
    if (!ss) {
      $('ccGrowStats').innerHTML = stat('Market (NSE + MCX)', '—', 'needs a window before this one');
    } else {
      const g = (x, b) => (b > 0 ? x / b : null), mkt = ss.M1 - ss.M0, nseGain = ss.n1 - ss.n0;
      $('ccGrowStats').innerHTML = [
        stat('Market (NSE + MCX)', `${crText(ss.M1)} Cr`, `a day · ${signedPct(g(mkt, ss.M0))} on ${esc(w.prev_label)}`),
        stat('MCX', `${crText(ss.m1)} Cr`, `${signedPct(g(ss.m1 - ss.m0, ss.m0))} · NSE share ${pctText(ss.s0)} → ${pctText(ss.s1)}`),
        stat('From the market’s growth', `${ss.mkt >= 0 ? '+' : MINUS}${crText(Math.abs(ss.mkt))} Cr`, `${signedPct(g(ss.mkt, ss.m0))} of MCX’s level before`, ss.mkt >= 0 ? 'up' : 'down'),
        stat('From share NSE gained (at most)', `${ss.shr >= 0 ? '+' : MINUS}${crText(Math.abs(ss.shr))} Cr`, `${signedPct(g(ss.shr, ss.m0))} of MCX’s level before`, ss.shr >= 0 ? 'up' : 'down'),
        stat('NSE’s part of the market’s change', mkt > 0 ? pctText(nseGain / mkt) : '—', mkt > 0 ? `NSE ${crText(ss.n0)} → ${crText(ss.n1)} Cr a day` : 'the market did not grow'),
      ].join('');
    }
    $('ccGrowCap').textContent = `${label} · ${w.label}${w.prev_label ? ` against ${w.prev_label}` : ''}, per-session averages`;
    const yoy = (d.yoy && d.yoy[S.grow]) || [];
    const lastM = d.last_date.slice(0, 7);
    $('ccYoy').innerHTML = yoy.length ? table(['Month', 'Against', 'Market', 'MCX', 'From the market', 'From NSE’s share', 'NSE share'],
      yoy.slice().reverse().map(y => {
        const s = y.ss, g = x => signedPct(s.m0 > 0 ? x / s.m0 : null);
        return [`${esc(monthLong(y.month))}${y.month === lastM ? ' <small>to date</small>' : ''}`, esc(monthLong(y.base)), signedPct(s.M1 / s.M0 - 1),
          `<span class="${s.m1 >= s.m0 ? 'up' : 'down'}">${signedPct(s.m1 / s.m0 - 1)}</span>`, g(s.mkt), `<span class="${s.shr < 0 ? 'down' : ''}">${g(s.shr)}</span>`,
          `${pctText(s.s0)} → ${pctText(s.s1)}`];
      })) : '<p class="muted">Shown once a month has the same month a year earlier.</p>';
  }

  function renderEvents(d) {
    const ev = d.events || {}, rows = ev.rows || [];
    if (!rows.length) { $('ccEvents').innerHTML = '<p class="muted">Shown once NSE’s options expiries are in the data.</p>'; return; }
    const x = v => (isNum(v) ? `${num(v, 2)}×` : '—');
    const cls = v => (!isNum(v) ? '' : v < 0.9 ? 'down' : v > 1.1 ? 'up' : '');
    const c = v => `<span class="${cls(v)}">${x(v)}</span>`;
    const thead = `<thead><tr><th scope="col" rowspan="2">NSE crude expiry</th><th scope="colgroup" colspan="2">MCX crude premium, × nearby</th>`
      + `<th scope="colgroup" colspan="2">NSE crude premium, % of MCX’s nearby</th><th scope="colgroup" colspan="2">MCX gold premium, × nearby</th></tr>`
      + `<tr><th scope="col">Day before</th><th scope="col">Expiry day</th><th scope="col">Day before</th><th scope="col">Expiry day</th><th scope="col">Day before</th><th scope="col">Expiry day</th></tr></thead>`;
    const m = ev.median || {};
    $('ccEvents').innerHTML = table(null, rows.map(e => [esc(fmt.dayMonth(e.date)) + ` <small>${e.date.slice(0, 4)}</small>`, c(e.before.mcx), c(e.expiry.mcx),
      pctText(e.before.nse), pctText(e.expiry.nse), c(e.before.placebo), c(e.expiry.placebo)])
      .concat([{ cls: 'total', cells: ['Median, both days', x(m.mcx), '', pctText(m.nse), '', x(m.placebo), ''] }]), { thead });
  }

  function load() {
    fetchRanged(URL).then(d => {
      if (!d.success) {
        const e = new Error(d.error || 'No data');
        e.setup = !!d.setup;
        throw e;
      }
      S.data = d.model;
      render();
    }).catch(e => {
      if (e && e.setup) {
        $('ccKicker').textContent = 'NSE competition';
        $('ccHead').textContent = 'NSE’s commodity data is not connected yet.';
        $('ccDeck').textContent = 'ExchangesDash’s NSE commodity pipeline writes it to this project’s nse_commodity_daily once that table exists and the pipeline’s Supabase write is switched on (scripts/sql/create_nse_commodity_daily.sql says how).';
        return;
      }
      MCX.ui.failPage('cc', { title: 'NSE competition', box: $('ccTable'), what: 'NSE’s competition figures', err: e, retry: load });
    });
  }

  let resizeBound = false;
  function mount() {
    load();
    if (!resizeBound && window.ResizeObserver) {
      resizeBound = true;
      let w = 0, queued = false;
      new ResizeObserver(() => {
        if (queued) return; queued = true;
        requestAnimationFrame(() => { queued = false; const el = $('ccRiskChart'); if (el && Math.abs(el.clientWidth - w) > 2) { w = el.clientWidth; render(); } });
      }).observe($('ccRiskChart'));
    }
  }

  MCX.revenue = MCX.revenue || {};
  MCX.revenue.competition = { mount, render, state: S };
})();

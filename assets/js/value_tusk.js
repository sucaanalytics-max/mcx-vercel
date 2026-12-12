/* MCX Revenue Monitor: the Tusk model on the Fair value page. ExchangesDash's Valuation Model
   for MCX (Regression / Ratio / ADR model, blended by weight), served by /api/valuation as `tusk`
   (lib/tusk_valuation.py, inputs lib.mcx_config.TUSK_INPUTS = ExchangesDash's
   valuation_inputs.json). The pure functions below mirror the Python line for line, so an edit
   to an input re-prices the tables in the browser (scripts/test_value_js.js checks both agree).
   Edits stay in this browser (mcx.tusk.inputs) and are dropped when the shared inputs change.
   value.js calls MCX.tuskView.render() and MCX.tuskView.footballRows(). */
(function () {
  'use strict';
  const CASES = ['bear', 'base', 'bull'];

  // ── Model: pure functions ────────────────────────────────────────────────
  // "Q3 FY 2027" → { q: 3, fy: 2027 }
  function parseQuarter(label) {
    const m = /^Q([1-4]) FY (\d{4})$/.exec(label || '');
    return m ? { q: +m[1], fy: +m[2] } : null;
  }
  // The start quarter's ADR grown g % a quarter to Q4 of the next FY; that FY's average
  function adrPath(start, startAdr, g) {
    const path = [];
    let { q, fy } = start, adr = startAdr;
    while (fy <= start.fy + 1) {
      path.push({ label: `Q${q} FY${String(fy).slice(-2)}`, fy, adr });
      adr *= 1 + g / 100;
      if (++q > 4) { q = 1; fy++; }
    }
    const next = path.filter(p => p.fy === start.fy + 1);
    return { path, fy: start.fy + 1, adr: next.reduce((s, p) => s + p.adr, 0) / next.length };
  }
  // next-FY ADR × sessions + other income → × margin ÷ shares → EPS × P/E → ÷ (1 + d1) → ÷ (1 + d2)
  function adrModel(v, adrFY, shares) {
    const txn = adrFY * v.sessions, total = txn + v.other_income_cr, pat = total * v.pat_margin_pct / 100;
    const eps = shares > 0 ? pat / shares : null;
    const pe = CASES.map(c => v.pe[c]);
    const fwd = pe.map(p => (eps != null ? eps * p : null));
    const mid = fwd.map(f => (f != null ? f / (1 + v.d1 / 100) : null));
    const now = mid.map(f => (f != null ? f / (1 + v.d2 / 100) : null));
    return { adrFY, txn, oi: v.other_income_cr, total, pat, eps, pe, fwd, mid, now };
  }
  function regression(fit, adr, band) {
    if (!fit || fit.se == null || adr == null) return null;
    const base = fit.intercept + fit.slope * adr;
    if (band === 'pct' && fit.ab_mean != null && fit.ab_sd != null) return [base * (fit.ab_mean - fit.ab_sd), base, base * (fit.ab_mean + fit.ab_sd)];
    return [base - fit.se, base, base + fit.se];
  }
  function ratioVals(ratio, adr) {
    if (!ratio || adr == null) return null;
    return [ratio.mean - ratio.sd, ratio.mean, ratio.mean + ratio.sd].map(k => k * adr);
  }
  const METHODS = [['reg', 'Regression'], ['ratio', 'Ratio'], ['adr', 'ADR model']];
  function triangulate(vals, w) {
    const ms = METHODS.map(([k], i) => ({ k, w: w[i], vals: vals[k] }));
    const used = ms.filter(m => m.vals && m.w > 0), wUsed = used.reduce((s, m) => s + m.w, 0);
    return { avg: wUsed > 0 ? [0, 1, 2].map(i => used.reduce((s, m) => s + m.w * m.vals[i], 0) / wUsed) : null,
             used: used.map(m => m.k), dropped: ms.filter(m => !m.vals && m.w > 0).map(m => m.k), wUsed, wTotal: w.reduce((s, x) => s + x, 0) };
  }
  // TUSK_INPUTS (or edits, same keys) → what the model reads (lib/tusk_valuation.model_inputs)
  function modelInputs(c) {
    return { adr: c.adr_estimate_cr == null ? null : c.adr_estimate_cr, g: c.qoq_growth_pct, pe: Object.assign({}, c.pe),
             w: [c.weights_pct.regression, c.weights_pct.ratio, c.weights_pct.adr_model], other_income_cr: c.other_income_cr,
             pat_margin_pct: c.pat_margin_pct, sessions: c.sessions, d1: c.discount_to_fy_end_pct, d2: c.discount_to_today_pct,
             band: c.regression_band || 'pct' };
  }
  // Both tables from the served context t (/api/valuation's tusk) at inputs cfg
  function calc(t, cfg, shares) {
    const v = modelInputs(cfg), start = parseQuarter(t.quarter);
    if (!start) return null;
    const path = adrPath(start, t.adr45, v.g), am = adrModel(v, path.adr, shares);
    const estIsDma = v.adr == null;
    const pathEst = estIsDma ? path : adrPath(start, v.adr, v.g);
    const amEst = estIsDma ? am : adrModel(v, pathEst.adr, shares);
    const tri = (adr, a) => {
      const vals = { reg: regression(t.fit, adr, v.band), ratio: ratioVals(t.ratio, adr), adr: a.eps != null ? a.now : null };
      return Object.assign({ adr, vals }, triangulate(vals, v.w));
    };
    return { v, path, am, pathEst, amEst, estIsDma, dma: tri(t.adr45, am), est: tri(estIsDma ? t.adr45 : v.adr, amEst) };
  }

  MCX.tuskModel = { parseQuarter, adrPath, adrModel, regression, ratioVals, triangulate, modelInputs, calc };
  if (window.MCX_TEST) return;

  // ── View ─────────────────────────────────────────────────────────────────
  const num = MCX.fmt.num, esc = MCX.svg.esc, fmt = MCX.fmt;
  const $ = id => document.getElementById(id);
  const INFO = '<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="M12 11v5"/><path d="M12 8h.01"/></svg>';
  const rs = x => (x == null ? '—' : `₹${num(x, 0)}`);
  const pct = x => `${x >= 0 ? '+' : '−'}${num(Math.abs(x), 1)}%`;
  const up = (x, price) => (x == null || !price ? '—' : `<span class="${x >= price ? 'up' : 'down'}">${pct((x / price - 1) * 100)}</span>`);
  const clone = o => JSON.parse(JSON.stringify(o));
  const KEY = 'mcx.tusk.inputs';
  const S = { base: null, cfg: null, t: null, shares: null, price: null, onChange: null };

  function load(base) {
    try {
      const saved = JSON.parse(MCX.storage.get(KEY, 'null'));
      if (saved && JSON.stringify(saved.base) === JSON.stringify(base)) return saved.edits;
    } catch (e) { /* unreadable: the shared inputs */ }
    return clone(base);
  }
  const edited = () => JSON.stringify(S.cfg) !== JSON.stringify(S.base);
  const save = () => MCX.storage.set(KEY, edited() ? JSON.stringify({ base: S.base, edits: S.cfg }) : 'null');

  // [key, label, unit, step, decimals, blank allowed]
  const FIELDS = [
    ['adr_estimate_cr', 'ADR estimate, this quarter', '₹ Cr', 0.1, 2, true],
    ['qoq_growth_pct', 'ADR growth a quarter', '%', 0.5, 1],
    ['pe.bear', 'P/E, bear', '×', 1, 1], ['pe.base', 'P/E, base', '×', 1, 1], ['pe.bull', 'P/E, bull', '×', 1, 1],
    ['weights_pct.regression', 'Regression', '%', 5, 0], ['weights_pct.ratio', 'Ratio', '%', 5, 0], ['weights_pct.adr_model', 'ADR model', '%', 5, 0],
    ['discount_to_today_pct', 'Discount, FY27 end to today', '%', 0.25, 2],
  ];
  const getK = (o, k) => k.split('.').reduce((a, p) => a[p], o);
  const setK = (o, k, x) => { const ps = k.split('.'); ps.slice(0, -1).reduce((a, p) => a[p], o)[ps[ps.length - 1]] = x; };

  function renderInputs() {
    const row = ([k, lab, unit, step, dp, blank]) => {
      const x = getK(S.cfg, k);
      return `<label class="hin"><span>${lab}</span><span class="hin-box"><input type="number" inputmode="decimal" step="${step}" min="0" data-tk="${k}"${blank ? ' data-blank="1" placeholder="none"' : ''} value="${x == null ? '' : +(+x).toFixed(dp)}"><small>${unit}</small></span></label>`;
    };
    $('tkInputs').innerHTML = `<fieldset><legend>Revenue per day</legend>${FIELDS.slice(0, 2).map(row).join('')}</fieldset>`
      + `<fieldset><legend>Multiples, FY${String(S.cfg.fy).slice(-2)} EPS</legend>${FIELDS.slice(2, 5).map(row).join('')}</fieldset>`
      + `<fieldset><legend>Weights</legend>${FIELDS.slice(5, 8).map(row).join('')}</fieldset>`
      + `<fieldset><legend>Discounting</legend><p class="hin-note">FY${String(S.cfg.fy).slice(-2)} end to FY${String(S.cfg.fy - 1).slice(-2)} end: ${num(S.cfg.discount_to_fy_end_pct, 0)}%, fixed.</p>${row(FIELDS[8])}</fieldset>`
      + '<div class="hin-foot"><button type="button" class="more-btn" id="tkReset">Reset to the shared inputs</button><span id="tkEditNote"></span></div>';
  }

  function triTable(tb, cfg, price, title) {
    const w = [cfg.weights_pct.regression, cfg.weights_pct.ratio, cfg.weights_pct.adr_model];
    const rows = METHODS.map(([k, lab], i) => `<tr><td>${lab}${tb.dropped.includes(k) ? ' <small>no value: weight shared</small>' : ''}</td>`
      + [0, 1, 2].map(j => `<td>${tb.vals[k] ? rs(tb.vals[k][j]) : '—'}</td>`).join('') + `<td>${num(w[i], 0)}%</td></tr>`).join('');
    const avg = tb.avg || [null, null, null];
    return `<div class="table-scroll"><table class="v2-table house-sheet"><caption class="sr-only">${esc(title)}</caption><thead><tr><th scope="col">${title}</th>`
      + '<th scope="col">Bear</th><th scope="col">Base</th><th scope="col">Bull</th><th scope="col">Weight</th></tr></thead><tbody>' + rows
      + `<tr class="total"><td>Weighted average</td>${avg.map(x => `<td>${rs(x)}</td>`).join('')}<td>${num(tb.wTotal, 0)}%</td></tr>`
      + `<tr><td>Against the price</td>${avg.map(x => `<td>${up(x, price)}</td>`).join('')}<td></td></tr></tbody></table></div>`;
  }

  function adrTable(c, t, shares, price) {
    const fy = `FY${String(c.path.fy).slice(-2)}`, two = !c.estIsDma;
    const pathRows = c.path.path.map((p, i) => `<tr><td>${p.label}${i === 0 ? ' <small>start quarter</small>' : ''}</td><td>₹${num(p.adr, 2)}</td>${two ? `<td>₹${num(c.pathEst.path[i].adr, 2)}</td>` : ''}</tr>`).join('');
    const line = (lab, a, f) => `<tr><td>${lab}</td>${a.map(f).join('')}</tr>`;
    const am = c.am;
    const v = c.v;
    const head = `<thead><tr><th scope="col">ADR model, from the 45 DMA</th><th scope="col">Bear</th><th scope="col">Base</th><th scope="col">Bull</th></tr></thead>`;
    const body = [
      line(`${fy} ADR<small>average of its four quarters</small>`, [0, 1, 2], () => `<td>₹${num(am.adrFY, 2)}</td>`),
      line(`Transaction revenue<small>× ${num(v.sessions, 0)} sessions</small>`, [0, 1, 2], () => `<td>${num(am.txn, 0)}</td>`),
      line('Other income<small>other operating revenue and other income</small>', [0, 1, 2], () => `<td>${num(am.oi, 0)}</td>`),
      line(`PAT<small>${num(v.pat_margin_pct, 1)}% of the total</small>`, [0, 1, 2], () => `<td>${num(am.pat, 0)}</td>`),
      line(`EPS<small>÷ ${num(shares, 4)} Cr shares</small>`, [0, 1, 2], () => `<td>₹${num(am.eps, 2)}</td>`),
      line('P/E', [0, 1, 2], i => `<td>${num(am.pe[i], 0)}×</td>`),
      `<tr class="sub"><td>Target, ${fy} end</td>${am.fwd.map(x => `<td>${rs(x)}</td>`).join('')}</tr>`,
      line('Against the price', [0, 1, 2], i => `<td>${up(am.fwd[i], price)}</td>`),
      line(`÷ ${num(1 + v.d1 / 100, 2)} to FY${String(c.path.fy - 1).slice(-2)} end`, [0, 1, 2], i => `<td>${rs(am.mid[i])}</td>`),
      `<tr class="total"><td>Today<small>÷ ${num(1 + v.d2 / 100, 4)}</small></td>${am.now.map(x => `<td>${rs(x)}</td>`).join('')}</tr>`,
    ].join('');
    return `<div class="two-col tk-adr"><div class="table-scroll"><table class="v2-table house-sheet"><thead><tr><th scope="col">ADR path, ₹ Cr a day</th><th scope="col">45 DMA</th>${two ? '<th scope="col">Estimate</th>' : ''}</tr></thead><tbody>${pathRows}</tbody></table></div>`
      + `<div class="table-scroll"><table class="v2-table house-sheet">${head}<tbody>${body}</tbody></table></div></div>`;
  }

  // notify: an edit here, so value.js redraws what depends on it (never on its own render: no loop)
  function renderTables(notify) {
    const t = S.t, c = calc(t, S.cfg, S.shares), price = S.price;
    S.calc = c;
    $('tkTables').innerHTML = triTable(c.dma, S.cfg, price, `45 DMA · ADR ₹${num(t.adr45, 2)} Cr`)
      + (c.estIsDma ? '<p class="muted tk-noest">No ADR estimate set: the 45 DMA table only.</p>' : triTable(c.est, S.cfg, price, `Estimate · ADR ₹${num(c.v.adr, 2)} Cr`));
    $('tkAdr').innerHTML = adrTable(c, t, S.shares, price);
    const ed = edited();
    $('tkEditNote').textContent = ed ? 'Your edits, kept in this browser only.' : `The shared inputs (ExchangesDash, ${fmt.dayMonth(S.base.as_of)} ${S.base.as_of.slice(0, 4)}).`;
    $('tkReset').disabled = !ed;
    $('tkEdited').innerHTML = ed ? '<span class="pill pill--caution"><span aria-hidden="true">!</span>Edited inputs</span>' : '';
    const f = t.fit, w = t.window;
    const fitTxt = f && w.first_point ? `price ≈ ${num(f.intercept, 0)} + ${num(f.slope, 1)} × the 45-session MA up to the session before (R² ${num(f.r2, 2)}, Newey-West t ${num(f.t_nw, 1)}, ${f.n} sessions from ${fmt.dayMonth(w.first_point)} ${w.first_point.slice(0, 4)}); bear and bull × the actual ÷ fitted mean ${num(f.ab_mean, 3)} ∓ σ ${num(f.ab_sd, 3)}`
      : `no regression (${esc(t.fit_why || 'no fit')}), so its weight is shared by the others`;
    const ratioTxt = t.ratio ? `price ÷ MA averaged ${num(t.ratio.mean, 1)} (σ ${num(t.ratio.sd, 1)}) over the same sessions` : esc(t.ratio_why || 'no ratio');
    $('tkBasis').innerHTML = INFO + `<span>Data from ${fmt.dayMonth(w.from)} ${w.from.slice(0, 4)}, as the workbook: the MA is built only from revenue since then. Regression: ${fitTxt}. Ratio: ${ratioTxt}. `
      + `ADR model: the quarter’s ADR grown ${num(c.v.g, 1)}% a quarter to FY${String(c.path.fy).slice(-2)}, revenue to ${esc(fmt.dayMonth(t.last_revenue_date))}. `
      + 'The weighted average divides by the weights of the methods with a value. Same model and inputs as ExchangesDash’s Valuation Model tab.</span>';
    if (notify && S.onChange) S.onChange();
  }

  function onInput(e) {
    const el = e.target.closest('input[data-tk]');
    if (!el) return;
    const k = el.dataset.tk, raw = el.value.trim();
    let x = raw === '' && el.dataset.blank ? null : parseFloat(raw);
    const ok = x === null || (isFinite(x) && (k.startsWith('pe.') || k === 'adr_estimate_cr' ? x > 0 : k === 'qoq_growth_pct' ? x > -100 : x >= 0));
    el.setAttribute('aria-invalid', String(!ok));
    if (!ok) return;
    setK(S.cfg, k, x);
    save(); renderTables(true);
  }

  // value.js calls this from renderHouse; t is /api/valuation's tusk, price the share price
  function render(t, shares, price, onChange) {
    const box = $('fvTusk');
    if (!box) return;
    if (!t) { $('tkTables').innerHTML = '<p class="muted">The Tusk model is not available right now.</p>'; return; }
    const first = !S.t;
    S.t = t; S.shares = shares; S.price = price; S.onChange = onChange || null;
    if (first || JSON.stringify(S.base) !== JSON.stringify(t.inputs)) {
      S.base = clone(t.inputs); S.cfg = load(S.base); renderInputs();
    }
    renderTables();
  }
  // Football-field rows for the Tusk tables (empty before the first render)
  function footballRows() {
    if (!S.calc) return [];
    const row = (tb, name, sub) => (tb && tb.avg ? { name, sub, lo: tb.avg[0], hi: tb.avg[2], mark: tb.avg[1], kind: 'blend',
      value: `${rs(tb.avg[1])} <tspan class="c-label2">(${num(tb.avg[0], 0)}–${num(tb.avg[2], 0)})</tspan>` } : null);
    const w = S.cfg.weights_pct;
    return [{ group: 'Tusk model (ExchangesDash)' },
      row(S.calc.dma, 'Blend at the 45 DMA', `Regression / Ratio / ADR model ${w.regression} / ${w.ratio} / ${w.adr_model}%`),
      S.calc.estIsDma ? null : row(S.calc.est, 'Blend at the ADR estimate', `₹${num(S.calc.v.adr, 2)} Cr a day this quarter`)].filter(Boolean);
  }
  const base = () => (S.calc && S.calc.dma.avg ? { bear: S.calc.dma.avg[0], base: S.calc.dma.avg[1], bull: S.calc.dma.avg[2] } : null);

  document.addEventListener('DOMContentLoaded', () => {
    const form = $('tkInputs');
    if (!form) return;
    form.addEventListener('input', onInput);
    form.addEventListener('submit', e => e.preventDefault());
    form.addEventListener('click', e => {
      if (e.target.closest('#tkReset') && S.base) { S.cfg = clone(S.base); save(); renderInputs(); renderTables(true); }
    });
  });
  MCX.tuskView = { render, footballRows, base };
})();

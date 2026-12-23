/* MCX Revenue Monitor: shared helpers on window.MCX.
   A plain script loaded before the page scripts, so every page can use it. */
(function () {
  'use strict';
  const MCX = window.MCX = window.MCX || {};

  // ── Formatting ───────────────────────────────────────────────────────────
  const MINUS = '−';
  function num(v, dp = 0) {
    const n = Number(v);
    if (v === null || v === undefined || v === '' || !Number.isFinite(n)) return '—';
    const s = Math.abs(n).toLocaleString('en-IN', { minimumFractionDigits: dp, maximumFractionDigits: dp });
    return (n < 0 && s.replace(/[0.,]/g, '') !== '' ? MINUS : '') + s;
  }
  MCX.fmt = {
    num,
    eps: v => num(v, 2),          // ₹ per share, always two decimals
  };

  // ── Dates: ISO 'YYYY-MM-DD' strings in, labels out (no time zone involved) ──
  const DOW = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
  const DOW_LONG = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];
  const MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  const MON_LONG = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
  function dparts(iso) {
    const [y, m, d] = String(iso).split('-').map(Number);
    const dow = new Date(Date.UTC(y, m - 1, d)).getUTCDay();
    // null / '' / garbage: callers print '—' instead of "NaN undefined"
    if (!Number.isFinite(dow) || !(m >= 1 && m <= 12)) return null;
    return { y, m, d, dow };
  }
  const NO_DATE = '—';
  Object.assign(MCX.fmt, {
    weekday: iso => { const p = dparts(iso); return p ? DOW[p.dow] : NO_DATE; },                // Mon
    weekdayLong: iso => { const p = dparts(iso); return p ? DOW_LONG[p.dow] : NO_DATE; },       // Monday
    dayMonth: iso => { const p = dparts(iso); return p ? p.d + ' ' + MON[p.m - 1] : NO_DATE; }, // 28 Sep
    day: iso => { const p = dparts(iso); return p ? DOW[p.dow] + ' ' + p.d + ' ' + MON[p.m - 1] : NO_DATE; }, // Mon 28 Sep
    dateLong: iso => { const p = dparts(iso); return p ? `${DOW_LONG[p.dow]} ${p.d} ${MON_LONG[p.m - 1]} ${p.y}` : NO_DATE; },
    // 22–28 Sep · 1 Jul – 28 Sep · 12 Nov 2026 – 20 Jan 2027
    span(a, b) {
      const p = dparts(a), q = dparts(b);
      if (!p || !q) return NO_DATE;
      if (p.y !== q.y) return `${p.d} ${MON[p.m - 1]} ${p.y} – ${q.d} ${MON[q.m - 1]} ${q.y}`;
      if (p.m !== q.m) return `${p.d} ${MON[p.m - 1]} – ${q.d} ${MON[q.m - 1]}`;
      return p.d === q.d ? `${q.d} ${MON[q.m - 1]}` : `${p.d}–${q.d} ${MON[q.m - 1]}`;
    },
  });

  // ── JSON fetch ───────────────────────────────────────────────────────────
  // Every /api/* endpoint answers JSON, including {success:false} bodies on a
  // 4xx/5xx — those are returned for the caller to show. A non-JSON answer
  // (Vercel's HTML error page, a gateway timeout) becomes a readable error
  // instead of "Unexpected token '<' … is not valid JSON".
  // A request that never answers (a stalled connection, or the browser's HTTP
  // cache lock held by an earlier request that hung) used to leave a page on
  // "Loading…" for good with no Retry. After `timeout` ms (default 45 s, past
  // the slowest cold endpoint; Vercel cuts functions at 60 s) it is aborted —
  // which also releases that cache lock — and rejects like any other failure,
  // so the caller shows its usual error and Retry.
  MCX.FETCH_TIMEOUT_MS = 45000;
  MCX.getJSON = function (url, init) {
    const opts = Object.assign({}, init);
    const ms = opts.timeout != null ? opts.timeout : MCX.FETCH_TIMEOUT_MS;
    delete opts.timeout;
    const ctrl = typeof AbortController === 'function' && !opts.signal && ms > 0 ? new AbortController() : null;
    let timer = null, timedOut = false;
    if (ctrl) {
      opts.signal = ctrl.signal;
      timer = setTimeout(() => { timedOut = true; ctrl.abort(); }, ms);
    }
    const done = () => { if (timer) clearTimeout(timer); };
    return fetch(url, opts).then(r => {
      const ct = (r.headers && r.headers.get && r.headers.get('content-type')) || '';
      if (ct && !/json/i.test(ct)) {
        throw new Error(r.ok ? 'Unexpected response from the server' : 'Service unavailable (HTTP ' + r.status + ')');
      }
      return r.json().catch(e => {
        if (timedOut) throw e;
        throw new Error(r.ok ? 'Unreadable response from the server' : 'Service unavailable (HTTP ' + r.status + ')');
      });
    }).catch(e => {
      if (timedOut) throw new Error('The server took too long to answer (over ' + Math.round(ms / 1000) + ' s)');
      throw e;
    }).then(d => { done(); return d; }, e => { done(); throw e; });
  };

  // ── Timestamps ───────────────────────────────────────────────────────────
  // /api/refresh returns ISO 8601 on GET but "14:42 IST, 28 Sep 2026" after a
  // manual refresh (POST). new Date() can't read the second form.
  const MONTHS = { jan: 0, feb: 1, mar: 2, apr: 3, may: 4, jun: 5, jul: 6, aug: 7, sep: 8, oct: 9, nov: 10, dec: 11 };
  MCX.parseTs = function (s) {
    if (!s) return null;
    if (s instanceof Date) return isNaN(s) ? null : s;
    const m = /^\s*(\d{1,2}):(\d{2})\s*IST,\s*(\d{1,2})\s+([A-Za-z]{3})[A-Za-z]*\s+(\d{4})\s*$/.exec(String(s));
    if (m) {
      const mon = MONTHS[m[4].toLowerCase()];
      if (mon === undefined) return null;
      return new Date(Date.UTC(+m[5], mon, +m[3], +m[1], +m[2]) - 330 * 60000);   // IST is UTC+5:30
    }
    const d = new Date(s);
    return isNaN(d) ? null : d;
  };

  // ── Storage that can't throw (private windows, blocked site data) ───────
  MCX.storage = {
    get(key, fallback = null) {
      try { const v = window.localStorage.getItem(key); return v === null ? fallback : v; } catch (e) { return fallback; }
    },
    set(key, value) {
      try { window.localStorage.setItem(key, value); return true; } catch (e) { return false; }
    },
  };

  // ── Error state: message as text, never HTML, with an optional Retry ────
  MCX.ui = {
    error(el, message, retry) {
      if (typeof el === 'string') el = document.getElementById(el);
      if (!el) return;
      el.textContent = '';
      const box = document.createElement('div');
      box.className = 'mcx-error';
      box.setAttribute('role', 'alert');
      const msg = document.createElement('span');
      msg.textContent = message;
      box.appendChild(msg);
      if (retry) {
        const b = document.createElement('button');
        b.type = 'button';
        b.className = 'mcx-retry';
        b.textContent = 'Retry';
        b.addEventListener('click', retry);
        box.appendChild(b);
      }
      el.appendChild(box);
    },
    // What went wrong, in words for the reader rather than the developer. The technical
    // detail (HTTP status, Supabase's message, the browser's TypeError) goes to the console.
    plain(err) {
      const m = String((err && err.message) || err || '');
      if (/took too long/i.test(m)) return 'The server took too long to answer. Try again in a minute.';
      if (/failed to fetch|networkerror|load failed|network error|network request/i.test(m)) return 'Could not reach the server. Check your connection and try again.';
      if (/^No data$|no data yet|^No [a-z ]*data$/i.test(m)) return 'There is no data for this yet. Try again later.';
      return 'The server ran into a problem. Try again in a minute.';
    },
    // An error box for one section: "Could not load <what>. <plain reason>", with Retry
    fail(el, what, err, retry) {
      console.warn('Could not load ' + what + ':', err);
      MCX.ui.error(el, 'Could not load ' + what + '. ' + MCX.ui.plain(err), retry);
    },
    // A page whose main data failed: the kicker and headline say so (instead of "Loading…"),
    // and `box` gets the error with Retry. prefix: the page's element ids (trKicker, trHead, trDeck).
    failPage(prefix, o) {
      const k = document.getElementById(prefix + 'Kicker'), h = document.getElementById(prefix + 'Head'), d = document.getElementById(prefix + 'Deck');
      if (k) k.textContent = o.title;
      if (h) h.textContent = o.head || `${o.title} could not be loaded.`;
      if (d) d.textContent = '';
      MCX.ui.fail(o.box, o.what, o.err, o.retry);
    },
    // A row of question cards that are the tabs of one evidence panel (Signals, Commodities): click,
    // arrow keys, Home and End. ids: the cards; pick(id) must end in draw(). list, panel, flow: element ids
    // (--sel places the panel under its card on phones). draw(sel, body) writes the cards; body(id, i) is one card's HTML.
    tabCards(o) {
      const el = id => document.getElementById(id), list = el(o.list), n = o.ids.length;
      let sel = null;
      const focus = () => el(o.prefix + sel).focus({ preventScroll: true });
      const pick = id => { o.pick(id); focus(); };
      list.addEventListener('click', e => { const b = e.target.closest('[data-card]'); if (b) pick(b.dataset.card); });
      list.addEventListener('keydown', e => {
        const i = o.ids.indexOf(sel);
        const to = { ArrowRight: (i + 1) % n, ArrowDown: (i + 1) % n, ArrowLeft: (i + n - 1) % n, ArrowUp: (i + n - 1) % n, Home: 0, End: n - 1 }[e.key];
        if (to === undefined) return;
        e.preventDefault();
        pick(o.ids[to]);
      });
      return {
        draw(cur, body) {
          const had = list.contains(document.activeElement);
          sel = cur;
          list.innerHTML = o.ids.map((id, i) => `<button type="button" role="tab" class="sv-card" id="${o.prefix}${id}" data-card="${id}" aria-controls="${o.panel}" aria-selected="${id === sel}" tabindex="${id === sel || (!sel && !i) ? 0 : -1}" style="--i:${i}">${body(id, i)}</button>`).join('');
          el(o.flow).style.setProperty('--sel', o.ids.indexOf(sel));
          if (had && sel) focus();
        },
      };
    },
  };

  // ── The revenue trend: one rule for Signals and Revenue ──────────────────
  // rows: [{date, rev_cr, adr45, adr10}], oldest first. Rising: the 45-day average is above its level 20 sessions
  // earlier (the options book's rule). Cooling: rising, but the last 10 days run below the 45-day average.
  const TREND_LAG = 20, ADR_N = 45;
  const trendUp = (rows, i) => (i < TREND_LAG || !(rows[i].adr45 > 0) || !(rows[i - TREND_LAG].adr45 > 0) ? null : rows[i].adr45 > rows[i - TREND_LAG].adr45);
  function trendOf(rows) {
    const n = rows.length - 1, up = n < 0 ? null : trendUp(rows, n);
    if (up === null) return null;
    let i = n;
    while (trendUp(rows, i - 1) === up) i--;
    const t = rows[n], ratio = t.adr10 / t.adr45;
    return { up, chg: (t.adr45 / rows[n - TREND_LAG].adr45 - 1) * 100, ratio, days: n - i + 1, start: rows[i].date, capped: trendUp(rows, i - 1) === null,
             key: up ? (ratio < 1 ? 'COOLING' : 'RISING') : (ratio > 1 ? 'RECOVERING' : 'FALLING') };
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
  // Is profit growing? /api/quarterly's projection against the quarter before: the whole likely range has
  // to clear it. A finished quarter leads until its results are entered (`awaiting`), so 1 January does
  // not swap a finished quarter for one with two sessions in it. Signals and Quarter share the answer.
  // running: the quarter now trading instead; its comparison is then the finished quarter's estimate.
  function profitOf(d, running) {
    const aw = d && d.awaiting, v = aw && !running ? aw : d, cq = v && v.current_quarter;
    const num = x => typeof x === 'number' && isFinite(x), reported = ((d && d.actuals) || []).filter(a => num(a.pat_cr) && a.pat_cr > 0);
    const est = aw && running && { quarter: aw.current_quarter.quarter, pat_cr: (aw.non_fo || aw.current_quarter).pat_projected_cr, fo_revenue_cr: aw.current_quarter.revenue_actual_cr, estimated: true };
    const prev = est || reported[reported.length - 1];
    if (!cq || !prev) return null;
    const src = v.non_fo || cq, pat = src.pat_projected_cr, lo = src.pat_low_cr, hi = src.pat_high_cr;
    if (![pat, lo, hi].every(num)) return null;
    const ago = reported.find(a => a.q_num === cq.q_num && +String(a.fy).slice(2) === +String(cq.fy).slice(2) - 1) || null;
    // How often past projections called profit up or down on the quarter before, by share of the quarter done
    const at = {}, k = Object.fromEntries(reported.map((a, i) => [a.quarter, i]));
    ((d.runrate_backtest || {}).rows || []).forEach(r => {
      const before = reported[k[r.quarter] - 1];
      if (!before || typeof r.pat_projected_cr !== 'number' || typeof r.reported_pat_cr !== 'number') return;
      const c = at[r.point] = at[r.point] || { point: r.point, ok: 0, n: 0 };
      c.n++;
      if ((r.pat_projected_cr > before.pat_cr) === (r.reported_pat_cr > before.pat_cr)) c.ok++;
    });
    return { key: lo > prev.pat_cr ? 'YES' : hi < prev.pat_cr ? 'NO' : 'CLOSE', pat, lo, hi, quarter: cq.quarter, prev, ago,
             onPrev: (pat / prev.pat_cr - 1) * 100, onAgo: ago ? (pat / ago.pat_cr - 1) * 100 : null,
             left: cq.trading_days_total - cq.trading_days_elapsed, done: cq.completion_pct, booked: cq.revenue_actual_cr,
             due: aw && !running ? cq.results_due : null, record: Object.values(at).sort((a, b) => a.point - b.point) };
  }
  MCX.profit = { of: profitOf, ANSWER: { YES: 'Yes', CLOSE: 'Too close to call', NO: 'No' } };

  MCX.trend = { up: trendUp, of: trendOf, turnsIn, ANSWER: { RISING: 'Yes', COOLING: 'Yes, but cooling', RECOVERING: 'No, but picking up', FALLING: 'No' },
    // Sessions until the trend turns, in words: at the pace of the last 10 days, and of the last 45
    turnText: t => {
      const at = n => (n === null ? 'not within 60' : `about ${n}`);
      return t.a10 === null && t.a45 === null ? 'Not within 60 trading days at either pace'
        : `${t.a10 === null ? 'Not within 60' : `About ${t.a10}`} trading days at the 10-day pace, ${at(t.a45)} at the 45-day pace`;
    } };

  // ── Market hours (IST) ───────────────────────────────────────────────────
  function istNow(d) {
    const ist = new Date((d || new Date()).getTime() + 330 * 60000);
    return { dow: ist.getUTCDay(), min: ist.getUTCHours() * 60 + ist.getUTCMinutes(), iso: ist.toISOString().slice(0, 10) };
  }
  MCX.market = {
    // Today's date (iso), minutes since midnight and weekday, in IST
    ist: d => istNow(d),
    // NSE equity session, 09:15–15:30 IST on weekdays (exchange holidays not modelled)
    nseOpen(d) { const t = istNow(d); return t.dow >= 1 && t.dow <= 5 && t.min >= 555 && t.min <= 930; },
    // The share price's label, from /api/mcxprice: "live, 14:45 IST" only while NSE is trading and the
    // price was set in that day's session (market_time), else "close 8 Dec": the date of the session it
    // comes from. Without a market_time, the latest weekday session that has ended (holidays unknown).
    priceLabel(p) {
      if (!p || !(p.market_time || p.fetched_at)) return 'latest';
      const at = new Date(p.market_time || p.fetched_at), got = new Date(p.fetched_at || p.market_time);
      if (isNaN(at) || isNaN(got)) return 'latest';
      const ta = istNow(at), tg = istNow(got);
      if (MCX.market.nseOpen(got) && ta.iso === tg.iso) {
        const hm = n => String(n).padStart(2, '0');
        return `live, ${hm(Math.floor(ta.min / 60))}:${hm(ta.min % 60)} IST`;
      }
      let iso = ta.iso;
      if (!p.market_time) {
        let t = got.getTime() + 330 * 60000;
        const ended = tg.dow >= 1 && tg.dow <= 5 && tg.min > 930;
        if (!ended) do { t -= 86400000; } while ([0, 6].includes(new Date(t).getUTCDay()));
        iso = new Date(t).toISOString().slice(0, 10);
      }
      return `close ${MCX.fmt.dayMonth(iso)}`;
    },
    // MCX close for a trading date ('YYYY-MM-DD'), minutes since midnight IST: 23:55 while the US
    // is on standard time (Monday after the 1st Sunday of November to the Friday before the 2nd
    // Sunday of March), else 23:30. Mirrors session_end() in lib/mcx_config.py.
    closeMin(iso) {
      const [y, m, d] = iso.split('-').map(Number), t = Date.UTC(y, m - 1, d);
      const sunday = (mo, n) => { const f = new Date(Date.UTC(y, mo, 1)); return Date.UTC(y, mo, 1 + (7 - f.getUTCDay()) % 7 + 7 * (n - 1)); };
      return t >= sunday(2, 2) && t < sunday(10, 1) ? 1410 : 1435;
    },
    // Session length in minutes after 09:00 (870, or 895 in US winter) and the close as 'HH:MM'
    sessionMin(iso) { return MCX.market.closeMin(iso) - 540; },
    // The live poll's window: weekdays from 08:55 until 30 minutes after that day's close, so an
    // open page sees the close and the final row. A winter close (23:55) carries it past midnight,
    // when it still belongs to the previous weekday's session. Holidays are not modelled: the
    // snapshot simply does not change.
    livePoll(d) {
      const now = d || new Date(), t = istNow(now);
      if (t.dow >= 1 && t.dow <= 5 && t.min >= 535 && t.min <= MCX.market.closeMin(t.iso) + 30) return true;
      const p = istNow(new Date(now.getTime() - 86400000));
      return p.dow >= 1 && p.dow <= 5 && t.min + 1440 <= MCX.market.closeMin(p.iso) + 30;
    },
    closeLabel(iso) { const c = MCX.market.closeMin(iso); return `${Math.floor(c / 60)}:${String(c % 60).padStart(2, '0')}`; },
  };

  // ── Freshness: "data to 8 Dec" on every page, amber when it is behind ───
  // Mirrors lib/freshness.py: the latest completed trading day (expected_trading_day), less each
  // domain's grace_days in trading days, is the oldest date that still counts as up to date.
  // GRACE must match grace_days in lib/freshness.py DOMAINS (scripts/test_core_js.js checks it);
  // `options` (the 15:10 paper trader on NSE days) is the frontend's own, not a scanned domain.
  // Trading days are weekdays that are not MCX full holidays; the holidays come with /api/refresh
  // (from lib/calendar.py), so until it answers a holiday counts as a trading day.
  // One difference from the scan: a session counts as complete 30 minutes after its close (the
  // live poll's window), the time the relay's final row takes to land, so a page that is on time
  // does not flash amber at the close.
  const GRACE = { revenue: 0, share_price: 1, valuation: 1, models: 1, momentum: 1, commodity: 1,
                  commodity_signals: 1, icomdex: 2, margins: 2, oi: 1, nse_commodity: 2, options: 1 };
  const SETTLE_MIN = 30;
  let holidays = new Set();
  const isoAdd = (iso, n) => { const [y, m, d] = iso.split('-').map(Number); return new Date(Date.UTC(y, m - 1, d + n)).toISOString().slice(0, 10); };
  const isTradingDay = iso => { const p = dparts(iso); return !!p && p.dow >= 1 && p.dow <= 5 && !holidays.has(iso); };
  function expectedDay(now) {
    const t = istNow(now), settled = (iso, min) => min >= MCX.market.closeMin(iso) + SETTLE_MIN;
    let cur = t.iso;
    if (!(isTradingDay(cur) && settled(cur, t.min))) {
      cur = isoAdd(cur, -1);
      // A winter close (23:55) settles after midnight: until 00:25 the session before it is the latest
      if (isTradingDay(cur) && !settled(cur, t.min + 1440)) cur = isoAdd(cur, -1);
    }
    for (let i = 0; i < 30 && !isTradingDay(cur); i++) cur = isoAdd(cur, -1);
    return cur;
  }
  function minusTradingDays(iso, n) {
    let cur = iso;
    for (let i = 0; n > 0 && i < 60; i++) { cur = isoAdd(cur, -1); if (isTradingDay(cur)) n--; }
    return cur;
  }
  // Trading days after `from` up to and including `to`
  function tradingDaysBetween(from, to) {
    let n = 0;
    for (let cur = isoAdd(from, 1), i = 0; cur <= to && i < 400; cur = isoAdd(cur, 1), i++) if (isTradingDay(cur)) n++;
    return n;
  }
  function freshStatus(domain, iso, now) {
    const date = String(iso || '').slice(0, 10);
    if (!dparts(date)) return null;
    const expected = expectedDay(now);
    const grace = GRACE[domain] !== undefined ? GRACE[domain] : 0, minOk = minusTradingDays(expected, grace);
    const stale = date < minOk;
    return { domain, date, expected, minOk, grace, stale, behind: stale ? tradingDaysBetween(date, expected) : 0 };
  }
  function freshText(s, now) {
    const year = istNow(now).iso.slice(0, 4);
    const day = MCX.fmt.dayMonth(s.date) + (s.date.slice(0, 4) === year ? '' : ' ' + s.date.slice(0, 4));
    return 'data to ' + day + (s.stale ? ` · ${s.behind} session${s.behind === 1 ? '' : 's'} behind` : '');
  }
  function freshTitle(s) {
    const lag = s.grace ? ` (this data can lag ${s.grace} trading day${s.grace === 1 ? '' : 's'})` : '';
    return `Latest data on this page: ${MCX.fmt.dateLong(s.date)}. `
      + (s.stale ? `Expected ${MCX.fmt.dateLong(s.minOk)} or later by now${lag}: this page has not been updated yet.`
                 : `Up to date${lag}.`);
  }
  function paint(el) {
    const s = freshStatus(el.dataset.domain, el.dataset.date);
    if (!s) { el.textContent = ''; el.removeAttribute('data-state'); el.removeAttribute('title'); return; }
    el.textContent = freshText(s) + (el.dataset.suffix || '');
    el.dataset.state = s.stale ? 'stale' : 'ok';
    el.title = freshTitle(s);
  }
  MCX.fresh = {
    GRACE,
    setHolidays(list) { holidays = new Set((list || []).filter(x => typeof x === 'string')); MCX.fresh.update(); },
    isTradingDay, expectedDay, minusTradingDays,
    status: freshStatus,
    text: (domain, iso, now) => { const s = freshStatus(domain, iso, now); return s ? freshText(s, now) : ''; },
    // A kicker: `text` then " · data to 8 Dec" as a span that turns amber when the date is behind.
    // opts.suffix follows the date inside the span (", 15:10 IST").
    kicker(el, text, domain, iso, opts) {
      if (typeof el === 'string') el = document.getElementById(el);
      if (!el) return;
      el.textContent = text || '';
      if (!dparts(String(iso || '').slice(0, 10))) return;
      if (text) el.appendChild(document.createTextNode(' · '));
      const s = document.createElement('span');
      s.className = 'fresh';
      s.dataset.domain = domain; s.dataset.date = String(iso).slice(0, 10);
      if (opts && opts.suffix) s.dataset.suffix = opts.suffix;
      paint(s);
      el.appendChild(s);
    },
    // Re-judge every label on the page (the clock moved, or the holidays arrived)
    update() { if (typeof document !== 'undefined') document.querySelectorAll('.fresh[data-domain]').forEach(paint); },
  };
  // Why there is no live snapshot (the refresh button's message), from the market's hours rather
  // than the server's words. Holidays as far as MCX.fresh knows them.
  MCX.market.noLiveText = function (now) {
    const t = istNow(now);
    if (!isTradingDay(t.iso)) return 'No live data today: MCX is closed.';
    if (t.min < 540) return 'No live data yet: MCX opens at 9:00.';
    if (t.min >= MCX.market.closeMin(t.iso)) return 'No live data right now: MCX is closed.';
    return 'No live data yet today: the live feed has not reported. Try again in a few minutes.';
  };
  const freshTimer = setInterval(() => MCX.fresh.update(), 60 * 1000);
  if (freshTimer && freshTimer.unref) freshTimer.unref();       // node tests: don't keep the process alive

  // ── Poll scheduler: run fn every ms, but only while when() holds ────────
  const polls = {};
  MCX.poll = {
    every(name, fn, ms, when) {
      if (polls[name]) clearInterval(polls[name].timer);
      const p = polls[name] = { fn, ms, when: when || (() => true), last: 0 };
      p.timer = setInterval(() => MCX.poll.kick(name), ms);
      return p;
    },
    // Run now if the condition holds and the last run is at least one interval old.
    kick(name) {
      const p = polls[name];
      if (!p || !p.when() || Date.now() - p.last < p.ms * 0.9) return;
      p.last = Date.now();
      p.fn();
    },
  };
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) Object.keys(polls).forEach(n => MCX.poll.kick(n));
  });

  // ── Store: shared values with change listeners ───────────────────────────
  const state = {}, subs = {};
  function safeCall(fn, v) { try { fn(v); } catch (e) { console.error(e); } }
  MCX.store = {
    get: key => state[key],
    set(key, value) { state[key] = value; (subs[key] || []).forEach(fn => safeCall(fn, value)); },
    // Calls fn now if the key already has a value, then on every change.
    on(key, fn) { (subs[key] = subs[key] || []).push(fn); if (key in state) safeCall(fn, state[key]); },
  };

  // ── Theme: light, dark or system, stored under mcxTheme ─────────────────
  // Applies html.dark, which the page CSS and chart code read.
  const THEMES = ['light', 'dark', 'system'];
  const darkQuery = window.matchMedia ? window.matchMedia('(prefers-color-scheme: dark)') : null;
  const themeSubs = [];
  let themeMode = null;                        // in-memory copy, for when storage is blocked
  MCX.theme = {
    mode() {
      const m = themeMode || MCX.storage.get('mcxTheme', 'system');
      return THEMES.includes(m) ? m : 'system';
    },
    isDark() { const m = MCX.theme.mode(); return m === 'dark' || (m === 'system' && !!darkQuery && darkQuery.matches); },
    next() { return THEMES[(THEMES.indexOf(MCX.theme.mode()) + 1) % THEMES.length]; },
    set(m) { themeMode = THEMES.includes(m) ? m : 'system'; MCX.storage.set('mcxTheme', themeMode); applyTheme(); },
    cycle() { MCX.theme.set(MCX.theme.next()); },
    // fn(isDark) runs when the resolved theme flips between light and dark
    onChange(fn) { themeSubs.push(fn); },
  };
  function applyTheme() {
    const root = document.documentElement;
    const dark = MCX.theme.isDark(), was = root.classList.contains('dark');
    root.classList.toggle('dark', dark);
    root.dataset.theme = MCX.theme.mode();
    if (dark !== was) themeSubs.forEach(fn => safeCall(fn, dark));
  }
  if (darkQuery) {
    const onSystem = () => { if (MCX.theme.mode() === 'system') applyTheme(); };
    if (darkQuery.addEventListener) darkQuery.addEventListener('change', onSystem); else darkQuery.addListener(onSystem);
  }
  applyTheme();

  // ── Router: #/section/page hashes ────────────────────────────────────────
  // Each route: { id, path, section, title, pages: [element ids], mount(), retheme() }.
  // mount runs every time the route is shown. retheme redraws charts after a
  // theme change; without one, mount is expected to redraw them.
  // A route with parent: '<id>' is a "Go deeper" section: its parent page is shown (and mounted)
  // with the section open below it, one section at a time (shell.js places it).
  const routes = {}, byPath = {}, routeSubs = [], scrollMemo = {};
  const chain = r => (r.parent && routes[r.parent] ? [routes[r.parent], r] : [r]);
  let current = null, legacyMap = {}, fallbackId = null, userNav = false;
  MCX.router = {
    register(r) { routes[r.id] = r; byPath[r.path] = r; return r; },
    get: id => routes[id],
    all: () => Object.keys(routes).map(id => routes[id]),
    current: () => current,
    // Is this page on screen: the route itself, or the page its open section belongs to
    showing: id => !!current && chain(routes[current]).some(r => r.id === id),
    children: id => MCX.router.all().filter(r => r.parent === id),
    // Where a hash leads: { id, replace } where replace is the canonical hash to
    // swap in without a history entry (old tab ids, unknown routes), or null.
    resolve(hash) {
      const h = String(hash || '').replace(/^#/, '');
      if (h === '' || h === '/') return { id: fallbackId, replace: null };
      if (legacyMap[h]) return { id: byPath[legacyMap[h]] ? byPath[legacyMap[h]].id : fallbackId, replace: '#' + legacyMap[h] };
      const path = h.split('?')[0].replace(/\/+$/, '');
      if (byPath[path]) return { id: byPath[path].id, replace: null };
      return { id: fallbackId, replace: fallbackId ? '#' + routes[fallbackId].path : null };
    },
    go(path) { userNav = true; if (location.hash === '#' + path) show(byPath[path]); else location.hash = path; },
    onChange(fn) { routeSubs.push(fn); },
    start(opts) {
      legacyMap = opts.legacy || {};
      fallbackId = opts.fallback;
      // The router keeps each page's scroll position; the browser's would carry one page's offset to another.
      if ('scrollRestoration' in history) history.scrollRestoration = 'manual';
      window.addEventListener('hashchange', route);
      // Links into the app count as the user's own navigation: scroll to top and move focus.
      document.addEventListener('click', e => {
        const a = e.target.closest && e.target.closest('a[href^="#/"]');
        if (a && !e.defaultPrevented && e.button === 0 && !e.metaKey && !e.ctrlKey && !e.shiftKey
            && a.getAttribute('href') !== location.hash) userNav = true;
      });
      route();
    },
    // After a theme change: redraw the page on screen now, the others when next shown.
    retheme() {
      const on = current ? chain(routes[current]) : [];
      Object.keys(routes).forEach(id => { routes[id].dirty = !on.includes(routes[id]); });
      on.forEach(r => run(r.retheme || r.mount, r.id));
    },
    // After a refresh ({ manual, dropped: URLs the refresh cleared }): redraw the page on screen
    // from the new data. A route's onRefresh(info) decides for itself; any other route is mounted
    // again when the refresh dropped a view it reads (mount re-reads only what was dropped).
    // Other pages read afresh when next shown, as before.
    refreshed(info) {
      if (!routes[current]) return;
      // Views are recorded under the route on screen, so an open section and its page share them
      const reads = MCX.range.readsAny(current, info && info.dropped);
      chain(routes[current]).forEach(r => {
        if (r.onRefresh) run(() => r.onRefresh(info), r.id);
        else if (reads) run(r.mount, r.id);
      });
    },
  };
  // Bring an open section to the top of the window and hold it there while the page above it loads
  // and grows, until the user scrolls, types or clicks (or 8 seconds have passed).
  let holdOff = null;
  function reveal(el) {
    if (holdOff) holdOff();
    if (!el || !el.scrollIntoView) return;
    const go = () => el.scrollIntoView({ block: 'start' });
    go();
    if (!window.ResizeObserver) return;
    const ro = new ResizeObserver(go), stops = ['wheel', 'touchstart', 'keydown', 'mousedown'];
    const timer = setTimeout(() => holdOff && holdOff(), 8000);
    holdOff = () => { ro.disconnect(); clearTimeout(timer); stops.forEach(e => window.removeEventListener(e, holdOff)); holdOff = null; };
    stops.forEach(e => window.addEventListener(e, holdOff, { passive: true }));
    ro.observe(document.getElementById('main'));
  }
  function run(fn, id) { if (!fn) return; try { fn(); } catch (e) { console.error('Route ' + id + ':', e); } }
  function route() {
    const res = MCX.router.resolve(location.hash);
    if (res.replace && res.replace !== location.hash) history.replaceState(history.state, '', location.pathname + location.search + res.replace);
    show(routes[res.id]);
  }
  function show(r) {
    if (!r) return;
    const prev = current, byUser = userNav;
    userNav = false;
    if (prev && prev !== r.id) scrollMemo[prev] = window.scrollY;
    const on = chain(r), ids = on.flatMap(x => x.pages);
    document.querySelectorAll('.page').forEach(el => { el.hidden = !ids.includes(el.id); });
    current = r.id;
    if (holdOff) holdOff();
    routeSubs.forEach(fn => safeCall(fn, r));
    // An open section: its own top, on a click or a first visit; Back returns to where the reader was
    const section = r.parent && (byUser || scrollMemo[r.id] === undefined) ? document.getElementById(r.pages[0]) : null;
    if (prev !== r.id) {
      if (!section) window.scrollTo(0, byUser ? 0 : (scrollMemo[r.id] || 0));
      if (byUser) {
        const to = section || document.getElementById('main');
        if (to) { if (section) to.tabIndex = -1; to.focus({ preventScroll: true }); }
      }
    }
    on.forEach(x => {
      if (x.dirty) { x.dirty = false; if (x.retheme) run(x.retheme, x.id); }
      run(x.mount, x.id);
    });
    if (section) reveal(section);
  }

  // ── SVG charts: small string builders shared by the v2 pages ────────────
  // Colours come from CSS classes (v2.css), so charts follow the theme without redrawing.
  const esc = s => String(s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  function niceStep(span, n) {
    const raw = span / Math.max(n, 1), mag = Math.pow(10, Math.floor(Math.log10(raw)));
    const f = raw / mag;
    return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 2.5 ? 2.5 : f <= 5 ? 5 : 10) * mag;
  }
  MCX.svg = {
    esc,
    // pad: [left, right, top, bottom]; y() maps a value in [vmin, vmax] to pixels
    frame(w, h, vmax, pad, vmin = 0) {
      const f = { w, h, pl: pad[0], pr: pad[1], pt: pad[2], pb: pad[3], vmin, vmax };
      f.iw = w - f.pl - f.pr; f.ih = h - f.pt - f.pb;
      f.y = v => f.pt + f.ih * (1 - (v - vmin) / (vmax - vmin));
      return f;
    },
    niceTicks(vmax, n, vmin = 0) {
      const step = niceStep(vmax - vmin, n), out = [];
      for (let v = Math.ceil(vmin / step) * step; v <= vmax + 1e-9; v += step) out.push(+v.toFixed(6));
      return out;
    },
    // A bar with rounded top corners, anchored at yBot
    barPath(x, yTop, yBot, w, r) {
      const hgt = yBot - yTop;
      if (hgt <= 0) return '';
      r = Math.min(r, hgt, w / 2);
      const f = v => v.toFixed(1);
      return `M${f(x)},${f(yBot)}L${f(x)},${f(yTop + r)}Q${f(x)},${f(yTop)} ${f(x + r)},${f(yTop)}`
           + `L${f(x + w - r)},${f(yTop)}Q${f(x + w)},${f(yTop)} ${f(x + w)},${f(yTop + r)}L${f(x + w)},${f(yBot)}Z`;
    },
    hatch: id => `<pattern id="${id}" width="5" height="5" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><line x1="0" y1="0" x2="0" y2="5" class="c-hatch-line"/></pattern>`,
    text: (x, y, cls, s, anchor, halo) => `<text x="${x.toFixed(1)}" y="${y.toFixed(1)}" class="${cls}${halo ? ' c-halo' : ''}"${anchor ? ` text-anchor="${anchor}"` : ''}>${s}</text>`,
    open: (w, h, label) => `<svg width="${w}" height="${h}" viewBox="0 0 ${w} ${h}" role="img" aria-label="${esc(label)}">`,
    // Horizontal gridlines with ₹/% tick labels on the left
    grid(f, ticks, label) {
      return ticks.map(v => {
        const y = f.y(v);
        return `<line x1="${f.pl}" x2="${f.w - f.pr}" y1="${y.toFixed(1)}" y2="${y.toFixed(1)}" class="${v === f.vmin ? 'c-axis' : 'c-grid'}"/>`
             + MCX.svg.text(f.pl - 8, y + 4, 'c-tick', label(v), 'end');
      }).join('');
    },
    // Push labels apart so none sit closer than `gap` px, staying inside [top, bottom]
    spread(items, gap, top, bottom) {
      const out = items.map(x => ({ ...x })).sort((a, b) => a.y - b.y);
      for (let i = 1; i < out.length; i++) if (out[i].y - out[i - 1].y < gap) out[i].y = out[i - 1].y + gap;
      const over = out.length ? out[out.length - 1].y - bottom : 0;
      if (over > 0) out.forEach(x => { x.y -= over; });
      for (let i = out.length - 2; i >= 0; i--) if (out[i + 1].y - out[i].y < gap) out[i].y = out[i + 1].y - gap;
      if (out.length && out[0].y < top) { const d = top - out[0].y; out.forEach(x => { x.y += d; }); }
      return out;
    },
    // Crosshair + tooltip for time-series charts. xs: pixel x of each point; tip(i) returns HTML (escaped by the caller).
    hover(box, f, xs, tip) {
      const svg = box.querySelector('svg');
      if (!svg || !xs.length) return;
      let tt = box.querySelector('.c-tip');
      if (!tt) { tt = document.createElement('div'); tt.className = 'c-tip'; tt.hidden = true; box.appendChild(tt); }
      const line = document.createElementNS('http://www.w3.org/2000/svg', 'line');
      line.setAttribute('class', 'c-cross'); line.setAttribute('y1', f.pt); line.setAttribute('y2', f.h - f.pb); line.style.display = 'none';
      svg.appendChild(line);
      const hit = document.createElementNS('http://www.w3.org/2000/svg', 'rect');
      hit.setAttribute('x', f.pl); hit.setAttribute('y', f.pt); hit.setAttribute('width', f.iw); hit.setAttribute('height', f.ih);
      hit.setAttribute('fill', 'transparent');
      svg.appendChild(hit);
      const move = e => {
        const r = svg.getBoundingClientRect();
        const x = (e.touches ? e.touches[0].clientX : e.clientX) - r.left;
        let i = 0, best = Infinity;
        xs.forEach((px, k) => { const d = Math.abs(px - x); if (d < best) { best = d; i = k; } });
        line.setAttribute('x1', xs[i]); line.setAttribute('x2', xs[i]); line.style.display = '';
        tt.innerHTML = tip(i); tt.hidden = false;
        const left = xs[i] + 12 + tt.offsetWidth > box.clientWidth ? xs[i] - 12 - tt.offsetWidth : xs[i] + 12;
        tt.style.left = Math.max(0, left) + 'px'; tt.style.top = f.pt + 'px';
      };
      const leave = () => { line.style.display = 'none'; tt.hidden = true; };
      hit.addEventListener('mousemove', move); hit.addEventListener('touchstart', move, { passive: true });
      hit.addEventListener('touchmove', move, { passive: true });
      hit.addEventListener('mouseleave', leave); hit.addEventListener('touchend', leave);
    },
  };

  // ── Time ranges and cached fetches, shared by every page ────────────────
  // Page scripts use these as globals: makeRangeToggle, fetchRanged, rangeState, RANGE_TRADING_DAYS.
  const RANGE_TRADING_DAYS = { '30D': 30, '60D': 60, 'Q': 63, '1Y': 252, '2Y': 504, 'Max': null };
  const RANGE_LABELS = { '30D': '(30 days)', '60D': '(60 days)', 'Q': '(quarter)', '1Y': '(1 year)', '2Y': '(2 years)', 'Max': '(all history)' };
  const RANGE_LONG = { '30D': '30 days', '60D': '60 days', 'Q': 'quarter', '1Y': '1 year', '2Y': '2 years', 'Max': 'all history',
                       '4Q': '4 quarters', '8Q': '8 quarters', '3M': '3 months', '6M': '6 months', '12M': '12 months', '24M': '24 months' };
  const rangeState = {};          // control key -> selected range
  const fetchCache = {};          // URL -> promise of parsed JSON

  function updateRangeLabels(cfg, r) {
    (cfg.labelIds || []).forEach(id => { const el = document.getElementById(id); if (el) el.textContent = RANGE_LABELS[r] || `(${r})`; });
  }
  // A group of buttons choosing a time range; the choice is stored under mcx.range.<key>
  function makeRangeToggle(cfg) {
    const saved = MCX.storage.get('mcx.range.' + cfg.key);
    const initial = saved && cfg.ranges.indexOf(saved) !== -1 ? saved : cfg.defaultRange;
    rangeState[cfg.key] = initial;
    const el = document.getElementById(cfg.containerId);
    if (!el) return initial;
    el.classList.add('range-chips');
    el.setAttribute('role', 'group');
    if (!el.hasAttribute('aria-label')) el.setAttribute('aria-label', 'Time range');
    el.innerHTML = cfg.ranges.map(r => `<button type="button" class="margin-chip${r === initial ? ' active' : ''}" data-range="${r}" aria-pressed="${r === initial}"`
      + `${RANGE_LONG[r] ? ` title="${RANGE_LONG[r]}"` : ''}>${r}</button>`).join('');
    el.addEventListener('click', e => {
      const chip = e.target.closest('button[data-range]');
      if (!chip) return;
      const r = chip.dataset.range;
      if (rangeState[cfg.key] === r) return;
      rangeState[cfg.key] = r;
      MCX.storage.set('mcx.range.' + cfg.key, r);
      el.querySelectorAll('button[data-range]').forEach(c => { const on = c.dataset.range === r; c.classList.toggle('active', on); c.setAttribute('aria-pressed', String(on)); });
      updateRangeLabels(cfg, r);
      try {
        const ret = cfg.onChange(r);
        if (ret && typeof ret.catch === 'function') ret.catch(err => console.warn('[range] ' + cfg.key, err));
      } catch (err) { console.warn('[range] ' + cfg.key, err); }
    });
    updateRangeLabels(cfg, initial);
    return initial;
  }
  const fetchAt = {};              // URL -> when it was fetched
  const routeUrls = {};            // route id -> the URLs it has read (for the redraw after a refresh)
  // One request per URL until the cache is cleared (a refresh clears it).
  // A failed answer — network error, non-JSON page, or {success:false} — is not
  // kept, so the Retry buttons really retry instead of re-serving the error.
  function fetchRanged(url) {
    const cur = MCX.router.current();
    if (cur) (routeUrls[cur] = routeUrls[cur] || new Set()).add(url);
    if (!fetchCache[url]) {
      const p = MCX.getJSON(url).then(d => {
        if (!d || d.success === false) { if (fetchCache[url] === p) delete fetchCache[url]; }
        return d;
      }, e => { if (fetchCache[url] === p) delete fetchCache[url]; throw e; });
      fetchCache[url] = p;
      fetchAt[url] = Date.now();
    }
    return fetchCache[url];
  }
  // Views built on the relay's snapshots or on the row the close writes: the 2-minute
  // refresh drops these. Everything else (commodity, margins, positioning, signals,
  // valuation, analytics) is written once or twice a day, so it is kept for up to
  // DAILY_TTL instead of being refetched on every refresh.
  const LIVE_VIEW = /^\/api\/exchange_dashboard\b/;
  const DAILY_TTL = 30 * 60 * 1000;
  // clearRangedCache() drops everything; clearRangedCache({ liveOnly: true }) drops
  // the live views and any other view older than DAILY_TTL. Returns the URLs dropped.
  const clearRangedCache = opts => Object.keys(fetchCache).filter(k => {
    if (opts && opts.liveOnly && !LIVE_VIEW.test(k) && Date.now() - (fetchAt[k] || 0) < DAILY_TTL) return false;
    delete fetchCache[k]; delete fetchAt[k];
    return true;
  });
  // After a refresh: did it drop anything the route `id` reads?
  const readsAny = (id, urls) => !!routeUrls[id] && (urls || []).some(u => routeUrls[id].has(u));
  Object.assign(window, { RANGE_TRADING_DAYS, rangeState, makeRangeToggle, fetchRanged, clearRangedCache });
  MCX.range = { toggle: makeRangeToggle, fetch: fetchRanged, clear: clearRangedCache, state: rangeState, days: RANGE_TRADING_DAYS,
                readsAny, DAILY_TTL };

  // ── Tables that scroll sideways: reachable by keyboard, named after their section ──
  function markScrollables() {
    document.querySelectorAll('.table-scroll').forEach(el => {
      const over = el.scrollWidth > el.clientWidth + 1;
      if (over && !el.hasAttribute('tabindex')) {
        const cap = el.querySelector('caption'), sec = el.closest('section, figure, .td-card'), h = sec && sec.querySelector('h2, h3, figcaption strong');
        el.tabIndex = 0;
        el.setAttribute('role', 'region');
        el.setAttribute('aria-label', ((cap && cap.textContent) || (h && h.textContent) || 'Table').trim() + ' (scrolls sideways)');
      } else if (!over && el.hasAttribute('tabindex')) {
        el.removeAttribute('tabindex'); el.removeAttribute('role'); el.removeAttribute('aria-label');
      }
    });
  }
  if (window.MutationObserver && document.body) {
    let queued = null;
    const later = () => { clearTimeout(queued); queued = setTimeout(markScrollables, 120); };
    new MutationObserver(later).observe(document.body, { childList: true, subtree: true });
    window.addEventListener('resize', later);
  }

  // ── Pieces the question pages share: a card, an evidence table, the levels to watch ──
  // facts: [answer, key figure, compared with]
  MCX.ui.card = (Q, facts, err, loaded) => `<span class="sv-c-k">${Q.name}</span><span class="sv-c-q">${Q.q}</span>` + (facts
    ? `<span class="sv-c-a">${facts[0]}</span><span class="sv-c-f">${facts[1]}</span><span class="sv-c-s">${facts[2]}</span>`
    : `<span class="sv-c-a sv-c-a--none">${err ? 'Could not load' : loaded ? 'No reading yet' : 'Loading…'}</span>`);
  MCX.ui.evTable = (head, rows) => `<div class="table-scroll"><table class="v2-table sv-rec"><thead><tr>${head.map(h => `<th scope="col">${h}</th>`).join('')}</tr></thead><tbody>`
    + rows.map(r => `<tr${r.cls ? ` class="${r.cls}"` : ''}><th scope="row">${r.cells[0]}</th>${r.cells.slice(1).map(x => `<td>${x}</td>`).join('')}</tr>`).join('') + '</tbody></table></div>';
  MCX.ui.levels = lv => '<div class="table-scroll"><table class="v2-table sv-levels"><thead><tr><th scope="col">What would change</th><th scope="col">Now</th><th scope="col">Level</th></tr></thead><tbody>'
    + lv.map(r => `<tr><th scope="row">${MCX.svg.esc(r.what)}</th><td>${MCX.svg.esc(r.now)}</td><td>${MCX.svg.esc(r.level)}</td></tr>`).join('') + '</tbody></table></div>';

  // ── Toast: a short message that announces itself to screen readers ──────
  MCX.ui.toast = function (msg, kind) {
    let host = document.getElementById('toasts');
    if (!host) { host = document.createElement('div'); host.id = 'toasts'; host.setAttribute('role', 'status'); host.setAttribute('aria-live', 'polite'); document.body.appendChild(host); }
    const t = document.createElement('div');
    t.className = 'toast' + (kind ? ' toast--' + kind : '');
    t.textContent = msg;
    host.appendChild(t);
    setTimeout(() => t.remove(), 3200);
  };
})();

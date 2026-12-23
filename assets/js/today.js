/* MCX Revenue Monitor: the Today page.
   Data: /api/refresh (the live snapshot, via MCX.store 'refresh', published by shell.js's
   refresh) and /api/exchange_dashboard?view=home (completed days, averages, measured
   projection error, the next 7 days' dates). "The case for MCX" and "Worth a look" also read
   the Signals page's three feeds, and use its answers (MCX.signalsModel).
   Charts are SVG coloured by CSS variables, so they follow the theme without redrawing. */
(function () {
  'use strict';
  const fmt = MCX.fmt;
  const num = fmt.num;

  // ════════════════════════════════════════════════════════════════════════
  //  Model: pure functions (scripts/test_today_js.js)
  // ════════════════════════════════════════════════════════════════════════
  const RANKS = ['best', 'second-best', 'third-best', 'fourth-best', 'fifth-best'];
  const EVENING = 480;          // 17:00, minutes after 09:00
  const FIRST_RANGE_MIN = 30;   // no measured range before 09:30

  // live: a snapshot for today with the session open; closed: today's session is over;
  // pre: no snapshot for today (before the open, a holiday, or the relay hasn't reported)
  function sessionState(refresh, todayIso) {
    if (!refresh || !refresh.success || refresh.trading_date !== todayIso) return 'pre';
    return refresh.session_closed ? 'closed' : 'live';
  }

  // Re-read the completed days? Once when the session closes, then on every tick until they reach
  // the closed session: its final row lands a few minutes after the close and the summary is
  // CDN-cached, so the first read after the close usually still ends the day before.
  function homeBehind(refresh, home, wasClosed) {
    if (!refresh || !refresh.success || !refresh.session_closed) return false;
    if (!wasClosed) return true;
    return !!(home && refresh.trading_date && home.sessions_through < refresh.trading_date);
  }

  // Linear interpolation of a grid value at `min` minutes after 09:00; ends are held flat
  function gridAt(grid, min, key) {
    const pts = (grid || []).filter(g => g[key] !== null && g[key] !== undefined);
    if (!pts.length) return null;
    if (min <= pts[0].min) return pts[0][key];
    const last = pts[pts.length - 1];
    if (min >= last.min) return last[key];
    for (let i = 1; i < pts.length; i++) {
      if (min <= pts[i].min) {
        const a = pts[i - 1], b = pts[i];
        return a[key] + (b[key] - a[key]) * (min - a.min) / (b.min - a.min);
      }
    }
    return null;
  }

  // error = projection / final − 1. With q10/q90 the 10th and 90th percentiles of past
  // errors at this time of day, the final lay in [P/(1+q90), P/(1+q10)] on 8 days in 10.
  function likelyRange(P, q10pct, q90pct) {
    if (!(P > 0) || q10pct === null || q10pct === undefined || q90pct === null || q90pct === undefined) return null;
    const lo = 1 + q90pct / 100, hi = 1 + q10pct / 100;
    return { lo: P / lo, hi: hi > 0.05 ? P / hi : null, q10: q10pct, q90: q90pct };
  }

  // Where the final landed relative to the projection, in %: below (negative side) and above
  function finalBand(q10pct, q90pct) {
    return { below: (1 - 1 / (1 + q90pct / 100)) * 100, above: q10pct > -95 ? (1 / (1 + q10pct / 100) - 1) * 100 : null };
  }

  // A signed range, "−22% to +31%": both ends can fall on one side of zero early in the day
  const sg = v => `${v > 0.5 ? '+' : v < -0.5 ? '−' : ''}${num(Math.abs(v), 0)}%`;
  const rangePct = (lo, hi) => `${sg(lo)} to ${sg(hi)}`;
  // The same band in words, relative to the projection
  function bandWords(b) {
    const lo = -b.below, hi = b.above, n = v => num(Math.abs(v), 0);
    if (hi <= 0) return `between ${n(lo)}% and ${n(hi)}% below`;
    if (lo >= 0) return `between ${n(lo)}% and ${n(hi)}% above`;
    return `between ${n(lo)}% below and ${n(hi)}% above`;
  }

  const mean = xs => xs.reduce((a, b) => a + b, 0) / xs.length;
  const rankOf = (v, vals) => 1 + vals.filter(x => x > v).length;
  const pct = (a, b) => (a / b - 1) * 100;

  function headlineLive(P, range, avgs, elapsedPct, pending) {
    const vals = avgs.filter(a => a.value !== null).map(a => a.value);
    const p1 = `₹${num(P, 2)} Cr`;                                  // same precision as the card and chart
    if (pending) return `Today is tracking towards ${p1}.`;          // measured range still loading
    if (range && vals.length && range.lo > Math.max(...vals)) return `Today is on course for about ${p1}, above every recent average.`;
    if (range && range.hi !== null && vals.length && range.hi < Math.min(...vals)) return `Today is on course for about ${p1}, below every recent average.`;
    if (!range) return `Today is tracking towards ${p1}, but it is too early to say how far to trust that.`;
    const r = range.hi !== null ? `₹${num(range.lo, 1)} to ₹${num(range.hi, 1)} Cr` : `₹${num(range.lo, 1)} Cr or more`;
    return elapsedPct < 50 ? `Today is tracking towards ${p1}, but it is early: the likely range is ${r}.`
                           : `Today is tracking towards ${p1}; the likely range is ${r}.`;
  }

  // Where the rest of the projected day is expected to come from
  function bookedNote(P, B, min) {
    const rest = P - B;
    if (!(rest > 0.005)) return '';
    return min < EVENING
      ? `The other ₹${num(rest, 2)} Cr is expected later, mostly in the evening hours (17:00 to the close), when trading is usually heaviest.`
      : `The other ₹${num(rest, 2)} Cr is expected before the close.`;
  }

  // A figure against an average. firm: the average lies outside today's likely range, so the
  // comparison holds on 8 days in 10 (always firm for a final figure, which has no range).
  function vsAvg(value, avg, range) {
    if (!(value > 0) || !(avg > 0)) return null;
    const c = pct(value, avg);
    const firm = !range || avg < range.lo || (range.hi !== null && avg > range.hi);
    return { dir: Math.abs(c) < 0.5 ? 'level' : c > 0 ? 'up' : 'down', pct: Math.abs(c), firm };
  }

  const joinList = xs => xs.length < 2 ? xs.join('') : `${xs.slice(0, -1).join(', ')} and ${xs[xs.length - 1]}`;
  const avgName = a => a.key === 'qtd' || a.key === 'fytd' ? a.period : `${a.n}-day`;
  function avgGroup(list) {
    const soFar = list.some(a => a.key === 'qtd' || a.key === 'fytd') ? ' so far' : '';
    return `the ${joinList(list.map(avgName))} average${list.length > 1 ? 's' : ''}${soFar}`;
  }

  // One sentence on a figure against the six averages, and one on whether the likely range
  // could still flip any of those comparisons. subject: "Today’s projection of ₹11.41 Cr".
  function ladderTakeaway(subject, value, range, avgs, past) {
    const rows = avgs.filter(a => a.value !== null).map(a => ({ a, c: vsAvg(value, a.value, range) })).filter(x => x.c);
    if (!rows.length) return '';
    const is = past ? 'was' : 'is';
    const up = rows.filter(x => x.c.dir === 'up').map(x => x.a), down = rows.filter(x => x.c.dir === 'down').map(x => x.a);
    const level = rows.filter(x => x.c.dir === 'level').map(x => x.a);
    let s;
    if (up.length === rows.length) s = `${subject} ${is} above every average.`;
    else if (down.length === rows.length) s = `${subject} ${is} below every average.`;
    else {
      const parts = [];
      if (down.length) parts.push(`below ${avgGroup(down)}`);
      if (level.length) parts.push(`level with ${avgGroup(level)}`);
      if (up.length) parts.push(`above ${avgGroup(up)}`);
      s = `${subject} ${is} ${joinList(parts)}.`;
    }
    if (!range) return s;
    const r = range.hi !== null ? `₹${num(range.lo, 1)} to ₹${num(range.hi, 1)} Cr` : `₹${num(range.lo, 1)} Cr or more`;
    const soft = rows.filter(x => !x.c.firm).map(x => x.a);
    if (!soft.length) return `${s} That holds across its likely range of ${r}.`;
    if (soft.length === rows.length) return `${s} Its likely range (${r}) takes in all ${rows.length === 6 ? 'six' : rows.length}, so any of these comparisons could still go the other way by the close.`;
    return `${s} Its likely range (${r}) takes in ${avgGroup(soft)}, so ${soft.length === 1 ? 'that comparison' : 'those comparisons'} could still go the other way by the close.`;
  }

  // Compare a day with the 45 completed days before it: "14% above its previous 45-day average"
  function vsPrev45(value, prev45) {
    if (!prev45 || prev45.length < 45) return null;
    const avg = mean(prev45.map(r => r.total));
    const c = pct(value, avg);
    return { avg, pct: c, first: prev45[0].date, last: prev45[prev45.length - 1].date,
             text: Math.abs(c) < 0.5 ? 'level with its previous 45-day average'
                                     : `${Math.abs(c).toFixed(0)}% ${c > 0 ? 'above' : 'below'} its previous 45-day average` };
  }

  function rankText(value, last60) {
    const r = rankOf(value, last60);
    return r <= RANKS.length ? `the ${RANKS[r - 1]} day of the last ${last60.length}` : null;
  }

  // One sentence on the six averages; only claims an ordering the numbers show
  function takeaway(avgs) {
    const all = avgs.filter(a => a.value !== null);
    const fy = avgs.find(a => a.key === 'fytd');
    const short = avgs.filter(a => /^d\d+$/.test(a.key) && a.value !== null);
    if (!fy || fy.value === null || !short.length || all.length < 3) return '';
    const vals = all.map(a => a.value);
    const desc = vals.every((v, i) => i === 0 || vals[i - 1] >= v);
    const asc = vals.every((v, i) => i === 0 || vals[i - 1] <= v);
    const hi = short.reduce((m, a) => (a.value > m.value ? a : m));
    const lo = short.reduce((m, a) => (a.value < m.value ? a : m));
    const relHi = pct(hi.value, fy.value), relLo = pct(lo.value, fy.value);
    const f = a => `₹${num(a.value, 2)} Cr`;
    if (desc && relHi >= 0.5) return `The shorter the window, the higher the average: the last ${hi.n} days averaged ${f(hi)}, ${Math.abs(relHi).toFixed(0)}% above the ${fy.period} average so far.`;
    if (asc && relLo <= -0.5) return `The shorter the window, the lower the average: the last ${lo.n} days averaged ${f(lo)}, ${Math.abs(relLo).toFixed(0)}% below the ${fy.period} average so far.`;
    if (Math.abs(relHi) < 2 && Math.abs(relLo) < 2) return `Recent days are running close to the ${fy.period} average so far of ${f(fy)}.`;
    const up = Math.abs(relHi) >= Math.abs(relLo);
    const a = up ? hi : lo, rel = up ? relHi : relLo, dir = rel >= 0 ? 'above' : 'below';
    return `Recent days are running ${Math.abs(rel) > 20 ? 'well ' : ''}${dir} the longer averages: the last ${a.n} averaged ${f(a)}, ${Math.abs(rel).toFixed(0)}% ${dir} the ${fy.period} average so far.`;
  }

  // What a window is compared with, and by how much
  function change(a) {
    if (!a.prev || a.chg_pct === null || a.chg_pct === undefined || a.n < 5) return null;
    const vs = a.key === 'qtd' || a.key === 'fytd' ? `all of ${a.prev.label}` : `${a.n} days before`;
    if (Math.abs(a.chg_pct) < 0.5) return { dir: 'level', pct: 0, vs };
    return { dir: a.chg_pct > 0 ? 'up' : 'down', pct: Math.abs(a.chg_pct), vs };
  }

  const spread = MCX.svg.spread, niceTicks = MCX.svg.niceTicks;

  // Rolling mean of the last n totals ending at each row (null until n rows exist)
  // A special session (a ~1-hour Muhurat) keeps its bar but stays out of the averages:
  // the line carries the previous value across it.
  function rolling(rows, n) {
    const win = []; let sum = 0, last = null;
    return rows.map(r => {
      if (r.special) return last;
      win.push(r.total); sum += r.total;
      if (win.length > n) sum -= win.shift();
      last = win.length >= n ? sum / n : null;
      return last;
    });
  }

  // Session profile: each bucket's share of a day's turnover on the median day, scaled so the
  // buckets add to 100% (the raw medians need not), with the 10th–90th percentile days on the same scale.
  // shape: how the bucket's turnover builds up inside it (bucketShape), null for evenly.
  function profileShares(d) {
    const b = d.static_model.buckets, pc = d.percentiles || {};
    const med = pc.p50 || d.rolling_average.buckets.map(x => x.weight);
    const tot = med.reduce((a, x) => a + x, 0) || 1;
    return b.map((x, i) => ({ label: x.label, start: x.start_min - 540, end: x.end_min - 540, share: med[i] / tot * 100,
      p10: pc.p10 ? pc.p10[i] / tot * 100 : null, p90: pc.p90 ? pc.p90[i] / tot * 100 : null, fixed: x.weight * 100,
      shape: bucketShape(d.bucket_shape, i) }));
  }
  // Bucket i's within-bucket shape from the payload's bucket_shape (lib/intraday_curves._turnover_shape):
  // knots xs → shares ys, the opening bucket's first segment bent by alpha. As the projection does
  // (lib/mcx_config._bucket_progress): a season without a table keeps the bend and is linear elsewhere;
  // a payload without bucket_shape spreads the bucket evenly.
  function bucketShape(sh, i) {
    if (!sh) return null;
    const alpha = i === 0 ? sh.open_alpha : null;
    if (sh.buckets && sh.buckets[i]) return { xs: [0, ...sh.knots, 1], ys: [0, ...sh.buckets[i], 1], alpha };
    return alpha ? { xs: [0, 1], ys: [0, 1], alpha } : null;
  }
  // Share of a bucket's turnover done by fraction x (0–1) of its span
  function bucketProgress(shape, x) {
    if (!shape) return x;
    const { xs, ys, alpha } = shape;
    if (alpha && x < xs[1]) return ys[1] * Math.pow(x / xs[1], alpha);
    for (let j = 1; j < xs.length; j++) {
      if (x <= xs[j]) return ys[j - 1] + (ys[j] - ys[j - 1]) * (x - xs[j - 1]) / (xs[j] - xs[j - 1]);
    }
    return 1;
  }
  // The profile's text when no day qualifies (days_used 0), else null. Only full sessions that
  // reached the day's close count; 2-16 Nov 2026 stop at 23:30 (the relay ran old code).
  function profileEmptyNote(d) {
    const ra = (d && d.rolling_average) || {};
    if (ra.days_used > 0) return null;
    const close = d && d.session_end, other = close === '23:55' ? '23:30' : '23:55';
    const pl = (k, one, many) => `${k} ${k === 1 ? one : many}`;
    const why = [];
    if (ra.incomplete_days_excluded > 0) why.push(`${pl(ra.incomplete_days_excluded, 'session', 'sessions')} stopped before the close`);
    if (ra.other_season_days_excluded > 0) why.push(`${pl(ra.other_season_days_excluded, 'day', 'days')} on the ${other} hours left out`);
    if (ra.part_days_excluded > 0) why.push(`${pl(ra.part_days_excluded, 'part-day session', 'part-day sessions')} left out`);
    if (ra.us_holidays_excluded > 0) why.push(`${pl(ra.us_holidays_excluded, 'US market holiday', 'US market holidays')} left out`);
    return `Not enough days yet: the profile needs full sessions that ran to ${close ? `the ${close} close` : "the day's close"}, and none in this window did`
      + (why.length ? ` (${why.join('; ')}).` : '.');
  }
  // Share of the day's turnover done by minute m (after 09:00), following each bucket's shape
  function doneBy(buckets, m) {
    let acc = 0;
    for (const b of buckets) {
      if (m >= b.end) { acc += b.share; continue; }
      if (m > b.start) acc += b.share * bucketProgress(b.shape, (m - b.start) / (b.end - b.start));
      break;
    }
    return Math.min(acc, 100);
  }
  // Minutes to draw the cumulative line at: every bucket edge and knot, and a few more along the
  // opening bend, so the line is the curve doneBy reads the "Now" figure from
  function doneByPoints(buckets) {
    const pts = [0];
    for (const b of buckets) {
      const s = b.shape, xs = s ? s.xs.slice(1) : [1];
      const bend = s && s.alpha ? [0.1, 0.25, 0.5, 0.75].map(f => f * s.xs[1]) : [];
      for (const x of bend.concat(xs)) pts.push(b.start + x * (b.end - b.start));
    }
    return pts;
  }

  // The days the headline compares: a special session (a ~1-hour Muhurat) keeps its chart
  // bar but is never "the last session" and never in the 45-day or rank comparisons.
  const typicalDays = daily => daily.filter(x => !x.special);

  // Which sessions the likely range comes from (lib/home_view.projection_accuracy). The band
  // describes the projection model now running once `min_sessions` of its sessions have closed
  // (basis "model"); until then it is the last sessions of any model (basis "all").
  // left: what was left out of the measurement ('4 part-day sessions'), or ''.
  function trustBasis(acc, left) {
    if (!acc || !acc.sessions) return '';
    const since = acc.model_since ? fmt.dayMonth(acc.model_since) : null;
    const s = `Measured on the last ${acc.sessions} normal trading days (${fmt.span(acc.first, acc.last)})` + (left ? `; ${left} left out.` : '.');
    if (acc.basis === 'model') return s + ` All ran on the projection model in use since the ${since} session.`;
    if (acc.basis !== 'all' || !since) return s;           // an older payload: no basis to report
    const k = acc.model_sessions || 0;
    const until = `the range will use only sessions from then on once ${acc.min_sessions} have closed`;
    return s + (k ? ` ${k} ran on the current projection model and the rest on earlier versions; it changed for the ${since} session, and ${until}.`
                  : ` All ran on earlier versions of the projection model, which changed for the ${since} session; ${until} (none yet).`);
  }

  // On a day type the range has no band of its own for (MEDIUM, HIGH, EXPIRY, AFTER_OPT_EXPIRY, BULLION_EXPIRY): how past days of
  // that type fared against it. min: minutes after 09:00 when live, for the figure at this time.
  const TYPE_NAME = { HIGH: 'high-event (major macro)', MEDIUM: 'medium-event', EXPIRY: 'CrudeOil expiry',
                      AFTER_OPT_EXPIRY: 'post-CrudeOil-options-expiry', BULLION_EXPIRY: 'gold / silver options expiry' };
  function dayTypeNote(acc, min) {
    const t = acc && acc.today_type;
    if (!t || !TYPE_NAME[t.day_type]) return null;
    const name = TYPE_NAME[t.day_type];
    let s = `Today is a ${name} day. The likely range is measured on every kind of day, as ${t.sessions === 0 ? 'no' : 'only ' + t.sessions} past ${name} day${t.sessions === 1 ? '' : 's'} could be measured`;
    if (t.share_pct === null || t.share_pct === undefined) return s + '.';
    s += `; on ${t.sessions === 1 ? 'that day' : 'those'}, the final landed outside the range ${num(t.share_pct, 0)}% of the time, against 20% if it holds on 8 days in 10`;
    const at = min === null || min === undefined ? null : (t.by_min || []).filter(x => x.min <= min && x.n).pop();
    if (at) s += ` (at ${String(Math.floor((540 + at.min) / 60)).padStart(2, '0')}:${String((540 + at.min) % 60).padStart(2, '0')}, ${at.out} of ${at.n})`;
    return s + '.';
  }

  // ── Worth a look: what changed, what is close, what is coming ─────────────
  // At most LOOK_MAX rows, in that order, one per date; the rest go in one line below. The rules are Signals' own
  // (an answer that differs within 5 trading days; a price within 2% of stretched, or of Value's next worse answer), plus the revenue trend turning
  // within TURN_SOON trading days at the last 10 days' pace (tested 23 Dec 2026: 50 of 56 such days turned within 10).
  const LOOK_MAX = 5, TURN_SOON = 5;
  const LOOK_PAGE = { revenue: '#/revenue/trends', profit: '#/value/quarter', value: '#/value/fair-value', price: '#/signals/overview' };
  const AHEAD = { closed: 'MCX is closed all day', evening_only: 'MCX opens at 17:00: the morning session is closed', morning_only: 'MCX closes at 17:00: no evening session',
                  us_holiday: 'US markets are closed, so the evening is usually quiet', quarter_end: 'Last trading day of the quarter' };
  const EXPIRY = { crude_expiry: 'crude oil', gold_expiry: 'gold', silver_expiry: 'silver' };
  function aheadText(x) {
    const ex = x.kinds.filter(k => EXPIRY[k]).map(k => EXPIRY[k]);
    const parts = x.kinds.filter(k => AHEAD[k]).map(k => AHEAD[k]);
    if (x.special) parts.unshift(`Special MCX session: ${x.special}`);
    if (ex.length) parts.push(`${joinList(ex).replace(/^./, c => c.toUpperCase())} options expire`);
    return parts.join('. ');
  }
  // c: the chain (MCX.signalsModel.chainOf); turn: sessions to a trend turn at the 10-day pace; ahead: view=home's
  function lookOf(c, turn, ahead, todayIso) {
    const rows = [], cap = t => t[0].toUpperCase() + t.slice(1), SM = MCX.signalsModel;
    const v = c && c.by.value, vn = v && v.key ? SM.valueNear(v.d) : null;
    ((c && c.links) || []).filter(l => l.was).forEach(l => rows.push({ kind: 'changed', tag: `${SM.LINK[l.id].name} changed`, href: LOOK_PAGE[l.id],
      q: SM.LINK[l.id].q, text: `Now “${l.answer}”, was “${l.was.answer}” on ${fmt.dayMonth(l.was.date)}`
        + (l.id === 'value' && vn ? `. Turns to “${vn.next}” above ₹${num(vn.level, 0)}, ${num(vn.room, 1)}% away` : '') }));
    if (vn && !v.was) rows.push({ kind: 'close', tag: 'Value', href: LOOK_PAGE.value, text: `The price is ${num(vn.room, 1)}% below ₹${num(vn.level, 0)}; above that the answer turns to “${vn.next}”` });
    const x = c && c.by.price, t = c && c.by.revenue;
    if (x && x.key === 'NEAR' && !x.was) rows.push({ kind: 'close', tag: 'Price', href: LOOK_PAGE.price, text: `${num(x.d.room, 1)}% below ₹${num(x.d.level, 0)}, where it counts as stretched` });
    if (t && t.key && turn !== null && turn !== undefined && turn <= TURN_SOON) {
      rows.push({ kind: 'close', tag: 'Revenue', href: LOOK_PAGE.revenue, text: `The 45-day trend turns ${t.d.up ? 'down' : 'up'} in about ${turn} trading day${turn === 1 ? '' : 's'} at the pace of the last 10` });
    }
    const gap = ahead && ahead.uncovered_year ? [{ kind: 'gap', tag: 'Calendar', href: null, text: `MCX’s ${ahead.uncovered_year} holidays are not loaded yet, so a closure could be missing here` }] : [];
    const dates = ((ahead && ahead.dates) || []).map(d => ({ kind: 'date', tag: d.date === todayIso ? 'Today' : cap(fmt.day(d.date)), href: null, text: aheadText(d) }));
    const room = Math.max(0, LOOK_MAX - rows.length - gap.length);
    return { rows: rows.concat(dates.slice(0, room), gap), rest: dates.slice(room) };
  }

  MCX.todayModel = { lookOf, aheadText, LOOK_PAGE, trustBasis, dayTypeNote, profileShares, profileEmptyNote, bucketShape, bucketProgress, doneBy, doneByPoints, sessionState, homeBehind, gridAt, likelyRange, finalBand, rangePct, bandWords, headlineLive, bookedNote, vsAvg, ladderTakeaway,
                     vsPrev45, rankText, takeaway, change, spread, niceTicks, rolling, typicalDays };
  if (window.MCX_TEST) return;

  // ════════════════════════════════════════════════════════════════════════
  //  Page
  // ════════════════════════════════════════════════════════════════════════
  const $ = id => document.getElementById(id);
  const esc = MCX.svg.esc;
  const INFO = '<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="M12 11v5"/><path d="M12 8h.01"/></svg>';
  const HOME_TTL = 10 * 60 * 1000;
  const GROUPS = [
    ['Gold', ['GOLD', 'GOLDM', 'GOLDTEN', 'GOLDPETAL', 'GOLDGUINEA']],
    ['Silver', ['SILVER', 'SILVERM', 'SILVERMIC', 'SILVER100']],
    ['Crude oil', ['CRUDEOIL', 'CRUDEOILM']],
    ['Natural gas', ['NATURALGAS', 'NATGASMINI']],
    ['Base metals', ['COPPER', 'ZINC', 'ALUMINIUM', 'LEAD', 'NICKEL', 'ZINCMINI', 'LEADMINI', 'ALUMINI']],
  ];
  const S = { refresh: undefined, home: null, homeAt: 0, homeErr: null, kind: 'options', present: false, width: 0 };
  let loadingHome = null;
  const PF = { data: null, loading: false };      // session profile

  function loadHome(force) {
    if (!force && S.home && Date.now() - S.homeAt < HOME_TTL) return Promise.resolve();
    if (loadingHome) return loadingHome;
    loadingHome = MCX.getJSON('/api/exchange_dashboard?view=home').then(d => {
      if (!d.success) throw new Error(d.error || 'No data');
      S.home = d; S.homeAt = Date.now(); S.homeErr = null;
    }).catch(e => { S.homeErr = e.message || String(e); }).finally(() => { loadingHome = null; render(); });
    return loadingHome;
  }
  // The case: the Signals page's three feeds, the bands one at 60 days (all the four answers need, a tenth of the size)
  const CASE = { data: {}, err: {}, done: false, chain: null };
  const CASE_FEEDS = { bands: '/api/models?view=bands&range=60D', quarterly: '/api/quarterly', valuation: '/api/valuation' };
  function loadCase() {
    const jobs = Object.entries(CASE_FEEDS).map(([k, url]) => fetchRanged(url).then(d => {
      if (!d.success) throw new Error(d.error || 'No data');
      CASE.data[k] = d; delete CASE.err[k];
    }).catch(e => { delete CASE.data[k]; CASE.err[k] = e.message || String(e); }).then(renderCase));
    return Promise.all(jobs).then(() => { CASE.done = true; renderCase(); });
  }

  // Everything the sections need, from the snapshot and the completed days
  function derive() {
    const ist = MCX.market.ist();
    const r = S.refresh, h = S.home;
    const state = sessionState(r, ist.iso);
    const d = { ist, state, r, h, avgs: (h && h.averages) || [], daily: (h && h.daily) || [] };
    const grid = h && h.accuracy ? h.accuracy.grid : [];
    // Where the final landed relative to the projection made at `min`, on 8 days in 10
    d.band = min => {
      const a = gridAt(grid, min, 'q10_pct'), b = gridAt(grid, min, 'q90_pct');
      return a === null || b === null ? null : finalBand(a, b);
    };
    d.bandAt = key => { const g = grid.find(x => x.min === key); return g && g.q10_pct !== null ? finalBand(g.q10_pct, g.q90_pct) : null; };
    if (state === 'live') {
      d.P = r.proj_rev_cr; d.B = r.booked_rev_cr; d.min = r.elapsed_min;
      // range_min = minutes traded: on a part-day session the range is read there, not at the clock
      const rmin = r.range_min != null ? r.range_min : d.min;
      const early = rmin < FIRST_RANGE_MIN;
      d.pending = !early && !(h && h.accuracy) && !S.homeErr;     // the measured error hasn't loaded yet
      d.rangeErr = !early && !(h && h.accuracy) && !!S.homeErr;   // ...and its request failed or timed out
      d.q10 = early ? null : gridAt(grid, rmin, 'q10_pct');
      d.q90 = early ? null : gridAt(grid, rmin, 'q90_pct');
      d.range = likelyRange(d.P, d.q10, d.q90);
      d.nowBand = d.range ? finalBand(d.q10, d.q90) : null;
      d.clock = clock(d.min);
    }
    if (state === 'closed' || state === 'pre') {
      const todayFinal = h && h.today_final;
      if (state === 'closed' && !todayFinal) {
        d.last = { date: ist.iso, fut: r.proj_fut_rev_cr, opt: r.proj_opt_rev_cr, total: r.proj_rev_cr, provisional: true };
        d.before = typicalDays(d.daily);
      } else if (d.daily.length) {
        const days = typicalDays(d.daily);
        d.last = days[days.length - 1];
        d.before = days.slice(0, -1);
      }
      if (d.last) {
        d.vs45 = vsPrev45(d.last.total, d.before.slice(-45));
        d.rank = rankText(d.last.total, d.before.slice(-59).map(x => x.total).concat(d.last.total));
      }
    }
    return d;
  }

  const clock = m => { const t = 540 + m; return `${String(Math.floor(t / 60)).padStart(2, '0')}:${String(t % 60).padStart(2, '0')}`; };
  const cr = (v, dp = 2) => `₹${num(v, dp)}`;
  const nb = s => s.replace(/ /g, '&nbsp;');

  // ── Headline, the panel's figures and its notes ──────────────────────────
  function lede(d) {
    const date = fmt.dateLong(d.ist.iso);
    let kicker, head;
    const notes = [];
    if (d.state === 'live') {
      kicker = `${date} · live session, ${Math.round(d.r.elapsed_pct)}% of trading hours gone`;
      head = headlineLive(d.P, d.range, d.avgs, d.r.elapsed_pct, d.pending || d.rangeErr);
      if (d.h && d.h.today_us_holiday) notes.push('US markets are closed today; evenings are usually quieter on such days, so the projection may run high.');
      const typeNote = d.range ? dayTypeNote(d.h && d.h.accuracy, null) : null;
      if (typeNote) notes.push(typeNote);
      if (d.r.opening_artifact) notes.push('The first snapshot of the day looks stale, so treat this projection with care until the next update.');
    } else if (d.last) {
      if (d.state === 'closed') {
        kicker = `${date} · session closed`;
        head = `Closed at ${cr(d.last.total)} Cr` + (d.vs45 ? `, ${d.vs45.text}` : '');
      } else {
        kicker = `${date} · ${d.h && !d.h.today_is_session ? 'no trading today' : d.ist.min < 540 ? 'before the open' : 'waiting for today’s first snapshot'}`;
        head = `${lastWhen(d)} closed at ${cr(d.last.total)} Cr` + (d.rank ? `, ${d.rank}` : d.vs45 ? `, ${d.vs45.text}` : '');
      }
      if (d.last.provisional) notes.push('This is the last projection of the session; the end-of-day record usually confirms it by 23:45.');
      if (d.state === 'pre') {
        notes.push(d.h && !d.h.today_is_session ? 'MCX is closed today. The next session’s projection appears after its first snapshot.'
                   : d.ist.min < 540 ? 'The live projection appears after the first snapshot, shortly after 09:00.'
                   : 'The live feed has not reported today yet. The projection appears with its first snapshot.');
      }
    } else {
      kicker = fmt.dateLong(d.ist.iso);
      head = S.homeErr ? 'Today’s figures could not be loaded.' : 'Loading today’s revenue…';
    }
    $('tdKicker').textContent = kicker;
    $('tdHeadline').textContent = head;
    const note = $('tdNote');
    note.hidden = !notes.length;
    note.innerHTML = notes.length ? INFO + '<span>' + esc(notes.join(' ')) + '</span>' : '';
    return { kicker, head };
  }

  function daysBetween(a, b) { return Math.round((Date.parse(b) - Date.parse(a)) / 86400000); }
  const lastWhen = d => daysBetween(d.last.date, d.ist.iso) <= 6 ? fmt.weekdayLong(d.last.date) : fmt.dayMonth(d.last.date);

  const rangeText = (rg, pending, err) => pending ? 'Loading the measured range…'
    : err ? 'Measured range unavailable (the past days did not load; Retry is below)'
    : !rg ? 'Too early for a measured range: the first check is at 09:30'
    : rg.hi !== null ? `Likely range ${nb(`${cr(rg.lo, 1)} to ${cr(rg.hi, 1)} Cr`)} (held on 8&nbsp;in&nbsp;10 past&nbsp;days)`
    : `Likely ${cr(rg.lo, 1)} Cr or more (held on 8&nbsp;in&nbsp;10 past&nbsp;days)`;
  const arrow = c => c.dir === 'up' ? '▲' : c.dir === 'down' ? '▼' : '';
  // Direction colour only where the comparison is firm; grey where the likely range could flip it
  const cmpSpan = c => c.dir === 'level' ? '<span class="muted">level</span>'
    : `<span class="${c.firm ? c.dir : 'soft'}">${arrow(c)} ${c.pct.toFixed(0)}%</span>`;

  // Futures and options booked (solid) against the whole day (the rest hatched when projected)
  function splitBar(fut, opt, whole, label) {
    const w = v => Math.max(0, Math.min(100, v / whole * 100)).toFixed(1);
    const rest = whole - fut - opt;
    return `<div class="split" role="img" aria-label="${esc(label)}"><i class="split-fut" style="width:${w(fut)}%"></i>`
      + `<i class="split-opt" style="width:${w(opt)}%"></i>${rest > 0.005 ? '<i class="split-rest"></i>' : ''}</div>`;
  }

  function panelStats(d) {
    const ma = d.h ? d.h.ma45 : null;
    if (d.state === 'live') {
      const c = vsAvg(d.P, ma, d.range);
      return `<div class="stat stat--lead"><div class="stat-label">Projected revenue today</div><div class="stat-value">${cr(d.P)}<small>Cr</small></div>`
        + `<div class="stat-sub">${rangeText(d.range, d.pending, d.rangeErr)}</div></div>`
        + `<div class="td-booked">${splitBar(d.r.booked_fut_rev_cr, d.r.booked_opt_rev_cr, d.P, `₹${num(d.B, 2)} crore booked of ₹${num(d.P, 2)} crore projected`)}`
        + `<div class="td-booked-cap"><strong>${cr(d.B)} Cr booked</strong> by ${d.clock}</div>`
        + `<div class="td-booked-note">${esc(bookedNote(d.P, d.B, d.min))}</div></div>`
        + `<div class="td-cmp">${!c ? '45-day average not available'
          : c.dir === 'level' ? `Level with the 45-day average of ${cr(ma)} Cr`
          : `${cmpSpan(c)} ${c.dir === 'up' ? 'above' : 'below'} the 45-day average of ${nb(cr(ma) + ' Cr')}${c.firm ? '' : ', which lies inside today’s likely range'}`}</div>`;
    }
    if (d.last) {
      const L = d.last, opt = L.opt / L.total * 100;
      const lab = d.state === 'closed' ? 'Today’s revenue' : `Last session, ${fmt.day(L.date)}`;
      const c = d.vs45 ? vsAvg(L.total, d.vs45.avg, null) : null;
      return `<div class="stat stat--lead"><div class="stat-label">${lab}</div><div class="stat-value">${cr(L.total)}<small>Cr</small></div>`
        + `<div class="stat-sub">${L.provisional ? 'Last projection of the session; the final record is due by 23:45' : 'Final'}</div></div>`
        + `<div class="td-booked">${splitBar(L.fut, L.opt, L.total, `Futures ₹${num(L.fut, 2)} crore, options ₹${num(L.opt, 2)} crore`)}`
        + `<div class="td-booked-cap">Futures <strong>${cr(L.fut)}</strong> + options <strong>${cr(L.opt)}</strong></div>`
        + `<div class="td-booked-note">Options were ${opt.toFixed(0)}% of the day.</div></div>`
        + `<div class="td-cmp">${!c ? 'Previous 45-day average not available'
          : `${c.dir === 'level' ? 'Level with' : `${cmpSpan(c)} ${c.dir === 'up' ? 'above' : 'below'}`} the previous 45-day average of ${nb(cr(d.vs45.avg) + ' Cr')} (${fmt.span(d.vs45.first, d.vs45.last)})`
            + (d.rank ? `. The ${d.rank}.` : '')}</div>`;
    }
    return '<div class="stat stat--lead"><div class="stat-label">&nbsp;</div><div class="stat-value"><span class="skel"></span></div></div>';
  }

  // ── SVG helpers (core.js) ────────────────────────────────────────────────
  const V = MCX.svg, { frame, barPath, hatch, open: svgOpen } = V;
  const txt = MCX.svg.text;

  // Revenue per day for the last completed days, then today (booked, projected rest, likely range)
  function sessionsSvg(o) {
    const { w, rows, live, ma45, uid } = o;
    const sc = o.scale || 1, fs = px => Math.round(px * sc);
    const compact = w < 520;
    const n = rows.length + (live ? 1 : 0);
    const h = o.h || (compact ? 210 : Math.round(380 * sc));
    const liveTop = live ? (live.range ? (live.range.hi !== null ? live.range.hi : live.P * 1.35) : live.P) : 0;
    const vmax = Math.max(...rows.map(r => r.total), liveTop, ma45 || 0) * (live ? 1.08 : 1.2);
    const f = frame(w, h, vmax, compact ? [40, 8, 22, 42] : [fs(54), live ? fs(150) : fs(24), fs(26), fs(46)]);
    const bw = f.iw / n, bwid = Math.min(bw * (compact ? 0.62 : 0.56), 72 * sc);
    const x0 = i => f.pl + bw * i + (bw - bwid) / 2;
    const base = f.y(0), y45 = ma45 ? f.y(ma45) : null;
    let desc = rows.map(r => `${fmt.day(r.date)} ₹${num(r.total, 2)} crore`).join(', ');
    if (live) desc += `; today ₹${num(live.B, 2)} crore booked so far and ₹${num(live.P, 2)} crore projected`
      + (live.range ? (live.range.hi !== null ? `, likely range ₹${num(live.range.lo, 1)} to ₹${num(live.range.hi, 1)} crore` : `, likely ₹${num(live.range.lo, 1)} crore or more`) : '');
    if (ma45) desc += `; 45-day average ₹${num(ma45, 2)} crore`;
    const s = [svgOpen(w, h, 'Revenue per trading day: ' + desc), `<defs>${hatch('sh-' + uid)}</defs>`];
    for (const v of niceTicks(vmax, compact ? 3 : 6)) {
      const y = f.y(v);
      s.push(`<line x1="${f.pl}" x2="${f.w - f.pr}" y1="${y.toFixed(1)}" y2="${y.toFixed(1)}" class="${v ? 'c-grid' : 'c-axis'}"/>`);
      s.push(txt(f.pl - 8, y + 4, 'c-tick', `₹${num(v, 0)}`, 'end'));
    }
    if (live && live.range) {
      const xa = x0(n - 1), yTop = live.range.hi !== null ? f.y(live.range.hi) : f.pt;
      s.push(`<rect x="${(xa - 6).toFixed(1)}" y="${yTop.toFixed(1)}" width="${(bwid + 12).toFixed(1)}" height="${(f.y(live.range.lo) - yTop).toFixed(1)}" rx="3" class="c-band"/>`);
    }
    if (y45 !== null) {
      const x45 = live && !compact ? x0(n - 1) + bwid + 8 : f.w - f.pr;
      s.push(`<line x1="${f.pl}" x2="${x45.toFixed(1)}" y1="${y45.toFixed(1)}" y2="${y45.toFixed(1)}" class="c-typical"/>`);
    }
    const stack = (i, fut, opt, title) => {
      const xa = x0(i), yf = f.y(fut);
      s.push(`<g><title>${esc(title)}</title><rect x="${xa.toFixed(1)}" y="${yf.toFixed(1)}" width="${bwid.toFixed(1)}" height="${Math.max(base - yf, 0).toFixed(1)}" class="c-fut"/>`
           + `<path d="${barPath(xa, f.y(fut + opt), yf - 2, bwid, 3)}" class="c-opt"/></g>`);
    };
    const valueLabel = (cx, v, text) => {
      let yl = f.y(v) - 7;
      if (y45 !== null && yl - fs(10) < y45 && y45 < yl + 3) yl = y45 - 5;      // keep the average line out of the label
      s.push(txt(cx, yl, 'c-label', text, 'middle', true));
    };
    rows.forEach((r, i) => {
      stack(i, r.fut, r.opt, `${fmt.day(r.date)}: ₹${num(r.total, 2)} Cr (futures ₹${num(r.fut, 2)}, options ₹${num(r.opt, 2)})${r.provisional ? ', last projection' : ''}`);
      valueLabel(x0(i) + bwid / 2, r.total, `₹${num(r.total, 2)}`);
    });
    if (live) {
      const i = n - 1, xa = x0(i), cx = xa + bwid / 2, yb = f.y(live.B);
      stack(i, live.bFut, live.bOpt, `Today so far: ₹${num(live.B, 2)} Cr booked (futures ₹${num(live.bFut, 2)}, options ₹${num(live.bOpt, 2)})`);
      s.push(`<g><title>${esc(`Today, projected: ₹${num(live.P, 2)} Cr`)}</title><path d="${barPath(xa, f.y(live.P), yb - 2, bwid, 3)}" fill="url(#sh-${uid})" class="c-proj"/></g>`);
      if (compact) {
        s.push(txt(cx, f.y(live.P) - 6, 'c-label2', `≈₹${num(live.P, 1)}`, 'middle', true));
      } else {
        const xl = xa + bwid + 14;
        const items = [{ y: f.y(live.P) + 5, s: `₹${num(live.P, 2)} projected`, cls: 'c-label' },
                       { y: f.y(live.B / 2) + 4, s: `₹${num(live.B, 2)} booked so far`, cls: 'c-label2' }];
        if (live.range) {
          items.push({ y: f.y(live.range.lo) + 4, s: `low ₹${num(live.range.lo, 1)}`, cls: 'c-label2' });
          items.push({ y: (live.range.hi !== null ? f.y(live.range.hi) : f.pt) + 4, s: live.range.hi !== null ? `high ₹${num(live.range.hi, 1)}` : 'no upper bound yet', cls: 'c-label2' });
        }
        spread(items, fs(15), f.pt + 4, base - 2).forEach(it => s.push(txt(xl, it.y, it.cls, it.s)));
      }
    }
    const labels = rows.map(r => r.date === o.todayIso ? ['Today', r.provisional ? 'last projection' : (compact ? fmt.dayMonth(r.date) : fmt.day(r.date)), true]
                                                        : [fmt.weekday(r.date), fmt.dayMonth(r.date), false]);
    if (live) labels.push(['Today', compact ? fmt.dayMonth(o.todayIso) : fmt.day(o.todayIso), true]);
    labels.forEach(([a, b, today], i) => {
      const cx = x0(i) + bwid / 2;
      s.push(txt(cx, base + (compact ? 17 : fs(20)), 'c-label', a, 'middle'));
      s.push(txt(cx, base + (compact ? 32 : fs(37)), today ? 'c-label2' : 'c-label3', b, 'middle'));
    });
    s.push('</svg>');
    return s.join('');
  }

  function sessionsLegend(live, compact) {
    const items = ['<span><i class="sw sw--fut"></i>Futures</span>', '<span><i class="sw sw--opt"></i>Options</span>'];
    if (live) {
      items.push(`<span><i class="sw sw--hatch"></i>${compact ? 'Rest of today (projected)' : 'Rest of today, projected'}</span>`);
      if (live.range) items.push(`<span><i class="sw sw--band"></i>${compact ? 'Likely range' : 'Likely range for today (held on 8 in 10 past days)'}</span>`);
    }
    items.push('<span><i class="sw sw--typical"></i>45-day average</span>');
    return items.join('');
  }

  // Where past finals landed relative to the projection made at each time of day (8 days in 10),
  // with the median as a line: a lean below zero means projections have run high.
  function trustSvg(w, grid, nowMin, nowBand) {
    const compact = w < 520;
    const pts = grid.filter(g => g.q10_pct !== null).map(g => {
      const b = finalBand(g.q10_pct, g.q90_pct);
      return { min: g.min, time: g.time, n: g.n, lo: -b.below, hi: b.above, med: (1 / (1 + g.median_pct / 100) - 1) * 100 };
    }).filter(p => p.hi !== null);
    if (!pts.length) return '';
    const hiMax = Math.min(100, Math.max(...pts.map(p => p.hi))), loMin = Math.max(-100, Math.min(...pts.map(p => p.lo)));
    const top = Math.ceil(hiMax / 10) * 10, bot = Math.floor(loMin / 10) * 10;
    const h = compact ? 190 : 220;
    const f = frame(w, h, top, [52, compact ? 10 : 16, 18, 30], bot);
    const iso = MCX.market.ist().iso, span = MCX.market.sessionMin(iso);   // 870, or 895 in US winter
    const X = m => f.pl + f.iw * m / span, Y = v => f.y(Math.max(bot, Math.min(top, v)));
    const s = [svgOpen(w, h, 'Where the final landed relative to the projection made at each time of day, on 8 of 10 past days: '
      + pts.map(p => `${p.time} ${rangePct(p.lo, p.hi)}`).join(', '))];
    s.push(MCX.svg.grid(f, niceTicks(top, compact ? 4 : 6, bot), v => (v > 0 ? '+' : '') + num(v, 0) + '%'));
    const zero = f.y(0);
    s.push(`<line x1="${f.pl}" x2="${f.w - f.pr}" y1="${zero.toFixed(1)}" y2="${zero.toFixed(1)}" class="c-axis"/>`);
    const up = pts.map(p => `${X(p.min).toFixed(1)},${Y(p.hi).toFixed(1)}`), dn = pts.map(p => `${X(p.min).toFixed(1)},${Y(p.lo).toFixed(1)}`).reverse();
    s.push(`<path d="M${up.join('L')}L${dn.join('L')}Z" class="c-band"/>`);
    s.push(`<path d="M${pts.map(p => `${X(p.min).toFixed(1)},${Y(p.med).toFixed(1)}`).join('L')}" class="c-line"/>`);
    pts.forEach(p => s.push(`<g><title>${p.time}: final ${rangePct(p.lo, p.hi)} of the projection; median ${sg(p.med)} (${p.n} days)</title>`
      + `<rect x="${(X(p.min) - 6).toFixed(1)}" y="${Y(p.hi).toFixed(1)}" width="12" height="${(Y(p.lo) - Y(p.hi)).toFixed(1)}" fill="transparent"/></g>`));
    if (nowMin !== null && nowBand && nowMin >= pts[0].min) {
      const xn = X(nowMin);
      s.push(`<line x1="${xn.toFixed(1)}" x2="${xn.toFixed(1)}" y1="${f.pt - 6}" y2="${(f.h - f.pb).toFixed(1)}" class="c-now"/>`);
      const right = xn < f.w - f.pr - 150;
      s.push(txt(xn + (right ? 8 : -8), f.pt + 8, 'c-label', `Now: ${rangePct(-nowBand.below, nowBand.above)}`, right ? null : 'end', true));
    }
    [[0, '09:00'], [180, '12:00'], [360, '15:00'], [540, '18:00'], [720, '21:00'], [span, MCX.market.closeLabel(iso)]].forEach(([m, lab]) => {
      if (compact && (m === 180 || m === 540)) return;
      s.push(txt(X(m), h - 8, 'c-tick', lab, m === 0 ? 'start' : m === span ? 'end' : 'middle'));
    });
    s.push('</svg>');
    return s.join('');
  }

  // Revenue per completed day over the chosen range: futures and options stacked (context),
  // a rolling 20-day average (the trend, solid) and a rolling 45-day average (typical, dashed);
  // today as booked + projected rest with a thin range marker.
  function dailySvg(w, all, n, today, uid) {
    const compact = w < 520;
    const r20 = rolling(all, 20), r45 = rolling(all, 45);
    const k0 = Math.max(0, all.length - n);
    const rows = all.slice(k0), a20 = r20.slice(k0), a45 = r45.slice(k0);
    const m = rows.length + (today ? 1 : 0);
    if (!m) return { svg: '' };
    const top = Math.max(...rows.map(r => r.total), today ? (today.hi || today.value) : 0);
    const vmax = top * 1.08, h = compact ? 170 : 220;
    const f = frame(w, h, vmax, [44, compact ? 8 : 156, 12, 26]);
    const bw = f.iw / m, gap = bw > 5 ? 1.5 : bw > 2.5 ? 0.6 : 0;
    const cx = i => f.pl + bw * i + bw / 2;
    const s = [svgOpen(w, h, `Revenue per trading day for the last ${rows.length} days, with rolling 20-day and 45-day averages`
      + (today ? `; today ₹${num(today.value, 2)} crore ${today.label}` : '')), `<defs>${hatch('dh-' + uid)}</defs>`];
    s.push(MCX.svg.grid(f, niceTicks(vmax, compact ? 3 : 5), v => `₹${num(v, 0)}`));
    const r = bw > 6 ? 2 : 0, bwid = Math.max(bw - gap, 0.6);
    rows.forEach((d, i) => {
      const x = f.pl + bw * i + gap / 2, yf = f.y(d.fut);
      s.push(`<g class="c-soft"><rect x="${x.toFixed(2)}" y="${yf.toFixed(1)}" width="${bwid.toFixed(2)}" height="${Math.max(f.y(0) - yf, 0).toFixed(1)}" class="c-fut"/>`
        + `<path d="${barPath(x, f.y(d.total), yf - (bw > 4 ? 1 : 0), bwid, r)}" class="c-opt"/></g>`);
    });
    const line = (vals, cls) => {
      const pts = vals.map((v, i) => v === null ? null : `${cx(i).toFixed(1)},${f.y(v).toFixed(1)}`).filter(Boolean);
      return pts.length > 1 ? `<path d="M${pts.join('L')}" class="${cls}"/>` : '';
    };
    s.push(line(a45, 'c-typical'), line(a20, 'c-line'));
    if (today) {
      const i = rows.length, x = f.pl + bw * i + gap / 2, xc = cx(i);
      if (today.booked !== undefined) {
        s.push(`<path d="${barPath(x, f.y(today.value), f.y(today.booked), bwid, r)}" fill="url(#dh-${uid})" class="c-proj"/>`);
        s.push(`<rect x="${x.toFixed(2)}" y="${f.y(today.booked).toFixed(1)}" width="${bwid.toFixed(2)}" height="${(f.y(0) - f.y(today.booked)).toFixed(1)}" class="c-bar"/>`);
      } else {
        s.push(`<path d="${barPath(x, f.y(today.value), f.y(0), bwid, r)}" fill="url(#dh-${uid})" class="c-proj"/>`);
      }
      if (today.lo) {
        const y1 = f.y(today.hi || vmax), y2 = f.y(today.lo);
        s.push(`<line x1="${xc.toFixed(1)}" x2="${xc.toFixed(1)}" y1="${y1.toFixed(1)}" y2="${y2.toFixed(1)}" class="c-whisker"/>`
          + (today.hi ? `<line x1="${(xc - 4).toFixed(1)}" x2="${(xc + 4).toFixed(1)}" y1="${y1.toFixed(1)}" y2="${y1.toFixed(1)}" class="c-whisker"/>` : '')
          + `<line x1="${(xc - 4).toFixed(1)}" x2="${(xc + 4).toFixed(1)}" y1="${y2.toFixed(1)}" y2="${y2.toFixed(1)}" class="c-whisker"/>`);
      }
    }
    if (!compact) {
      const last = rows.length - 1, items = [];
      if (today) items.push({ y: f.y(today.value) + 4, s: `Today ₹${num(today.value, 2)} ${today.label}`, cls: 'c-label' });
      if (today && today.hi) items.push({ y: f.y(today.hi) + 4, s: `range to ₹${num(today.hi, 1)}`, cls: 'c-label2' });
      if (a20[last] !== null) items.push({ y: f.y(a20[last]) + 4, s: `20-day avg ₹${num(a20[last], 2)}`, cls: 'c-label' });
      if (a45[last] !== null) items.push({ y: f.y(a45[last]) + 4, s: `45-day avg ₹${num(a45[last], 2)}`, cls: 'c-label2' });
      spread(items, 15, f.pt + 4, f.y(0)).forEach(it => s.push(txt(f.w - f.pr + 12, it.y, it.cls, it.s)));
    }
    if (rows.length) s.push(txt(f.pl, h - 8, 'c-tick', fmt.dayMonth(rows[0].date)));
    s.push(txt(f.w - f.pr, h - 8, 'c-tick', today ? 'Today' : fmt.dayMonth(rows[rows.length - 1].date), 'end'));
    s.push('</svg>');
    const xs = rows.map((_, i) => cx(i));
    const tip = i => `<strong>${fmt.day(rows[i].date)}</strong><br>₹${num(rows[i].total, 2)} Cr<span class="c-tip-sub"> · futures ₹${num(rows[i].fut, 2)}, options ₹${num(rows[i].opt, 2)}</span>`
      + (a20[i] !== null ? `<br><span class="c-tip-sub">20-day avg ₹${num(a20[i], 2)}${a45[i] !== null ? ` · 45-day ₹${num(a45[i], 2)}` : ''}</span>` : '');
    return { svg: s.join(''), f, xs, tip };
  }

  // ── Sections ─────────────────────────────────────────────────────────────
  function chartRows(d) {
    if (d.state === 'live') return { rows: d.daily.slice(-5), live: liveBar(d) };
    if (d.state === 'closed' && d.last && d.last.provisional) return { rows: d.daily.slice(-4).concat([d.last]), live: null };
    return { rows: d.daily.slice(-5), live: null };
  }
  function liveBar(d) {
    return { P: d.P, B: d.B, bFut: d.r.booked_fut_rev_cr, bOpt: d.r.booked_opt_rev_cr, range: d.range };
  }

  function renderSessions(d) {
    const box = $('tdSessions');
    if (!d.h) {
      if (S.homeErr) MCX.ui.fail(box, 'the last trading days', S.homeErr, () => loadHome(true));
      return;
    }
    const w = Math.round(box.clientWidth) || 700;
    const { rows, live } = chartRows(d);
    $('tdChartTitle').textContent = d.state === 'live' ? 'Today and the last five trading days'
      : d.state === 'closed' ? 'Today and the four trading days before it' : 'The last five trading days';
    box.innerHTML = sessionsSvg({ w, rows, live, ma45: d.h.ma45, uid: 's', todayIso: d.ist.iso, h: w < 520 ? null : 300 });
    $('tdSessionsLegend').innerHTML = sessionsLegend(live, w < 520);
    $('tdSessionsBasis').innerHTML = INFO + '<span>' + (live && live.range && d.nowBand && d.nowBand.above !== null
      ? `On 8 of 10 past days, the final landed ${bandWords(d.nowBand)} the projection made at this time of day.`
      : 'Futures and options transaction fees only. MCX’s reported revenue also includes other items.') + '</span>';
  }

  // The figure the six averages are read against: today's projection (with its likely range)
  // while live, today's figure once closed, otherwise the last session
  function ladderSubject(d) {
    if (d.state === 'live') return { value: d.P, range: d.pending ? null : d.range, past: false, short: 'Today',
      mark: `Today ${cr(d.P)} projected`, sub: d.range ? (d.range.hi !== null ? `likely ${cr(d.range.lo, 1)}–${num(d.range.hi, 1)}` : `likely ${cr(d.range.lo, 1)} or more`) : '',
      subject: `Today’s projection of ${cr(d.P)} Cr` };
    if (!d.last) return null;
    const v = d.last.total;
    if (d.state === 'closed') return { value: v, range: null, past: false, short: 'Today',
      mark: `Today ${cr(v)}${d.last.provisional ? ' last projection' : ''}`, sub: '',
      subject: d.last.provisional ? `Today’s last projection of ${cr(v)} Cr` : `Today’s ${cr(v)} Cr` };
    const when = lastWhen(d);
    return { value: v, range: null, past: true, short: fmt.weekday(d.last.date), mark: `${fmt.day(d.last.date)} ${cr(v)}`, sub: '',
      subject: /^\d/.test(when) ? `The ${when} session’s ${cr(v)} Cr` : `${when}’s ${cr(v)} Cr` };
  }

  function ladderHtml(avgs, t) {
    const vals = avgs.filter(a => a.value !== null).map(a => a.value);
    const top = Math.max(...vals, t ? t.value : 0, t && t.range && t.range.hi !== null ? t.range.hi : 0) * 1.04;
    const X = v => Math.max(0, Math.min(100, v / top * 100));
    const tPos = t ? X(t.value) : null;
    const band = t && t.range ? `<i class="ld-band" style="left:${X(t.range.lo).toFixed(2)}%;right:${(100 - (t.range.hi !== null ? X(t.range.hi) : 100)).toFixed(2)}%"></i>` : '';
    const line = t ? `<i class="ld-now" style="left:${tPos.toFixed(2)}%"></i>` : '';
    const anchor = tPos === null ? '' : tPos > 72 ? ' ld-mark--end' : tPos < 28 ? ' ld-mark--start' : '';
    let h = `<div class="ld-row ld-head" aria-hidden="true"><span class="ld-name"></span><span class="ld-track">${band}${line}`
      + (t ? `<span class="ld-mark${anchor}" style="left:${tPos.toFixed(2)}%"><strong>${esc(t.mark)}</strong>${t.sub ? `<small>${esc(t.sub)}</small>` : ''}</span>` : '')
      + `</span><span class="ld-val">Average</span><span class="ld-chg">${t ? `${esc(t.short)} vs average` : ''}</span></div>`;
    for (const a of avgs) {
      const c = t ? vsAvg(t.value, a.value, t.range) : null;
      const win = a.n === 0 ? 'Starts after today’s close'
        : (a.key === 'qtd' || a.key === 'fytd' ? `${a.n} day${a.n === 1 ? '' : 's'}, ` : '') + fmt.span(a.first, a.last);
      const k = change(a);
      const tip = k ? `${a.label}: ${cr(a.value)} Cr, ${k.dir === 'level' ? 'level with' : `${k.dir === 'up' ? '▲' : '▼'} ${k.pct.toFixed(0)}% vs`} ${k.vs} (${cr(a.prev.value)} Cr)` : a.label;
      h += `<div class="ld-row" title="${esc(tip)}"><span class="ld-name">${esc(a.label)}<small>${win}</small></span>`
        + `<span class="ld-track" aria-hidden="true">${band}${a.value !== null ? `<i class="ld-bar" style="width:${X(a.value).toFixed(2)}%"></i>` : ''}${line}</span>`
        + `<span class="ld-val">${a.value !== null ? cr(a.value) : '—'}</span>`
        + `<span class="ld-chg">${c ? cmpSpan(c) : ''}</span></div>`;
    }
    return h;
  }

  // Each average against the window before it (the detail behind the ladder)
  function changeTable(avgs) {
    const rows = [];
    for (const a of avgs) {
      const k = change(a);
      if (!k) continue;
      const cell = x => x.dir === 'level' ? 'level' : `<span class="${x.dir}">${arrow(x)} ${x.pct.toFixed(0)}%</span>`;
      const was = a.key === 'qtd' || a.key === 'fytd' ? `All of ${a.prev.label}` : fmt.span(a.prev.first, a.prev.last);
      rows.push([esc(a.label), cr(a.value), was, cr(a.prev.value), cell(k)]);
      const ss = a.same_stretch, sc = a.same_stretch_chg_pct;
      if (a.key === 'fytd' && ss && sc !== null && sc !== undefined) {
        rows.push([esc(a.label), cr(a.value), `${ss.label}, same stretch (${fmt.span(ss.first, ss.last)})`, cr(ss.value),
                   cell({ dir: Math.abs(sc) < 0.5 ? 'level' : sc > 0 ? 'up' : 'down', pct: Math.abs(sc) })]);
      }
    }
    if (!rows.length) return '';
    return `<div class="table-scroll"><table class="v2-table"><thead><tr><th scope="col">Window</th><th scope="col">Average ₹ Cr</th><th scope="col">Compared with</th><th scope="col">Then ₹ Cr</th><th scope="col">Change</th></tr></thead>`
      + `<tbody>${rows.map(r => `<tr>${r.map(x => `<td>${x}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`;
  }

  function renderAverages(d) {
    const box = $('tdAverages');
    if (!d.h) {
      if (S.homeErr) MCX.ui.fail(box, 'the averages', S.homeErr, () => loadHome(true));
      return;
    }
    const avgs = d.avgs, t = ladderSubject(d);
    $('tdTakeaway').textContent = t ? ladderTakeaway(t.subject, t.value, t.range, avgs, t.past) : '';
    box.innerHTML = ladderHtml(avgs, t);
    $('tdLadderLegend').innerHTML = '<span><i class="sw sw--bar"></i>Average of completed trading days</span>'
      + (t ? `<span><i class="sw sw--now"></i>${esc(t.mark)}</span>` : '')
      + (t && t.range ? '<span><i class="sw sw--band"></i>Likely range for today (8 in 10)</span>' : '')
      + (t && t.range ? '<span><span class="soft">▲▼</span>Grey where the average lies inside today’s likely range, so the comparison could still flip</span>' : '');
    $('tdTrend').textContent = takeaway(avgs);
    $('tdAvgTable').innerHTML = changeTable(avgs);
    const q = avgs.find(a => a.key === 'qtd'), y = avgs.find(a => a.key === 'fytd');
    const parts = [d.h.today_final ? 'Completed MCX trading days, including today’s final figure.' : 'Completed MCX trading days only, so today is not included.'];
    if (q && y) {
      // The averages leave out special sessions (an hour-long Muhurat), so name them:
      // otherwise the quarter's day count here is one short of the quarter bar below.
      const left = (d.h.daily || []).filter(r => r.special && y.first && r.date >= y.first && r.date <= y.last);
      const out = left.length ? `, leaving out the ${left.map(r => fmt.dayMonth(r.date)).join(' and ')} Muhurat session${left.length === 1 ? '' : 's'}` : '';
      parts.push(`${q.period} so far covers ${q.n} day${q.n === 1 ? '' : 's'} and ${y.period} so far ${y.n}${out}.`);
    }
    if (y && y.prev && y.same_stretch_chg_pct !== null && y.same_stretch_chg_pct !== undefined) {
      parts.push(`The quarter and year are compared with the whole previous quarter and year; against the same stretch of ${y.prev.label}, ${y.period} so far is ${y.same_stretch_chg_pct >= 0 ? 'up' : 'down'} ${Math.abs(y.same_stretch_chg_pct).toFixed(0)}%.`);
    }
    if (d.h.missing_sessions && d.h.missing_sessions.length) {
      parts.push(`No data for ${d.h.missing_sessions.map(fmt.dayMonth).join(', ')}, so windows spanning ${d.h.missing_sessions.length === 1 ? 'that day use' : 'those days use'} the days available.`);
    }
    $('tdAvgBasis').innerHTML = INFO + '<span>' + esc(parts.join(' ')) + '</span>';
  }

  const isOpen = id => $(id).open;
  function renderTrust(d) {
    const box = $('tdTrust'), side = $('tdTrustSide');
    const acc = d.h && d.h.accuracy, at = min => { const g = acc && acc.grid.find(x => x.min === min); return g && g.p90_abs_pct !== null ? num(g.p90_abs_pct, 0) + '%' : null; };
    $('tdFoldTrustSum').textContent = at(720) ? `By 21:00, within ${at(720)} of the final on 9 days in 10${at(180) ? `; at noon, ${at(180)}` : ''}` : 'Measured on past projections';
    if (!isOpen('tdFoldTrust')) return;
    $('tdTrustTable').textContent = ''; $('tdTrustBasis').textContent = '';
    if (!acc || !acc.grid.some(g => g.q10_pct !== null)) { box.innerHTML = ''; side.innerHTML = d.h ? '<p class="note">Not enough past projections to measure yet.</p>' : ''; return; }
    const w = Math.round(box.clientWidth) || 700;
    box.innerHTML = trustSvg(w, acc.grid, d.state === 'live' ? d.min : null, d.nowBand);
    const row = (a, b) => `<div class="kv-row"><span>${a}</span><strong>${b}</strong></div>`;
    const fb = b => !b || b.above === null ? '—' : rangePct(-b.below, b.above);
    let rows, lean;
    if (d.state === 'live' && d.nowBand) {
      rows = row(`Now, ${d.clock}`, fb(d.nowBand)) + (d.min < 600 ? row('By 19:00', fb(d.bandAt(600))) : '')
        + (d.min < 720 ? row('By 21:00', fb(d.bandAt(720))) : '') + row('By 23:00', fb(d.bandAt(840)));
      lean = gridAt(acc.grid, d.min, 'median_pct');
    } else {
      rows = row('At 11:00', fb(d.bandAt(120))) + row('At 15:00', fb(d.bandAt(360))) + row('At 19:00', fb(d.bandAt(600))) + row('At 21:00', fb(d.bandAt(720)));
      lean = null;
    }
    let note = 'Where the final figure landed relative to the projection, on 8 of 10 past days.';
    if (lean !== null) {
      const medFinal = (1 / (1 + lean / 100) - 1) * 100;       // the median final, relative to the projection
      note += Math.abs(medFinal) < 3 ? ' At this time of day the projection has shown no clear lean either way.'
        : ` At this time of day the projection has tended to run ${medFinal < 0 ? 'high' : 'low'}: the median final was ${num(Math.abs(medFinal), 0)}% ${medFinal < 0 ? 'below' : 'above'} it.`;
    } else {
      note += ' The range starts wide and narrows through the evening, as more of the day’s trading is booked.';
    }
    const left = [acc.excluded_part_day ? `${acc.excluded_part_day} part-day session${acc.excluded_part_day === 1 ? '' : 's'}` : '',
                  acc.excluded_us_holiday ? `${acc.excluded_us_holiday} US market holiday${acc.excluded_us_holiday === 1 ? '' : 's'}` : ''].filter(Boolean);
    const typeNote = dayTypeNote(acc, d.state === 'live' ? d.min : null);
    side.innerHTML = rows + `<p class="note">${note} ${esc(trustBasis(acc, left.join(' and ')))}`
      + (typeNote ? ' ' + esc(typeNote) : '') + '</p>';
    // By the time the projection was made (this table was in "Do the signals work?" until Dec 2026)
    const med = g => { const v = g.median_pct === null ? null : (1 / (1 + g.median_pct / 100) - 1) * 100; return v === null ? '—' : sg(v); };
    const heads = ['Projection made at', 'Days', 'Final against the projection, 8 days in 10', 'Median final', 'Within, 9 days in 10'];
    const every = acc.grid.filter(g => g.q10_pct !== null && (g.min % 60 === 30 || g.min === acc.grid[acc.grid.length - 1].min));
    $('tdTrustTable').innerHTML = `<div class="table-scroll"><table class="v2-table td-trust-table"><thead><tr>${heads.map(x => `<th scope="col">${x}</th>`).join('')}</tr></thead><tbody>`
      + every.map(g => `<tr>${[esc(g.time), num(g.n), fb(finalBand(g.q10_pct, g.q90_pct)), med(g), `±${num(g.p90_abs_pct, 0)}%`].map(x => `<td>${x}</td>`).join('')}</tr>`).join('') + '</tbody></table></div>';
    $('tdTrustBasis').innerHTML = INFO + '<span>The projections are the ones this page showed live, stored every 15 minutes, compared with each day’s final revenue. '
      + 'Error = projection ÷ final − 1; “final against the projection” turns that round, so −20% means the day closed 20% below what was projected.</span>';
  }

  function renderDaily(d) {
    const box = $('tdDaily'), avg = key => { const a = d.avgs.find(x => x.key === key); return a && a.value !== null ? cr(a.value) : null; };
    $('tdFoldDailySum').textContent = avg('d20') && avg('d45') ? `20-day average ${avg('d20')} Cr, 45-day ${avg('d45')} Cr` : 'Each day, with its 20- and 45-day averages';
    if (!d.h) { box.innerHTML = ''; return; }
    if (!isOpen('tdFoldDaily')) return;
    const n = RANGE_TRADING_DAYS[rangeState.spark || '60D'] || 60;
    let today = null;
    if (d.state === 'live') today = { value: d.P, booked: d.B, lo: d.range && d.range.lo, hi: d.range && d.range.hi, label: 'projected' };
    else if (d.state === 'closed' && d.last && d.last.provisional) today = { value: d.last.total, label: 'last projection' };
    const c = dailySvg(Math.round(box.clientWidth) || 900, d.daily, n, today, 'd');
    $('tdDailyTodayKey').hidden = !today;
    $('tdDailyRangeKey').hidden = !(today && today.lo);
    box.innerHTML = c.svg;
    if (c.f) MCX.svg.hover(box, c.f, c.xs, c.tip);
  }

  function renderDrivers(d) {
    const box = $('tdDrivers'), r = d.r;
    if (d.state === 'pre' || !r || !r.top_futures) {
      $('tdFoldDrvSum').textContent = 'Fills in after the day’s first snapshot';
      box.innerHTML = '<p class="note">Available once today’s first snapshot arrives.</p>';
      return;
    }
    const futPer = r.fut_notl_cr ? r.booked_fut_rev_cr / r.fut_notl_cr : 0;     // ₹ Cr of revenue per ₹ Cr of notional, from the backend
    const optPer = r.opt_prem_cr ? r.booked_opt_rev_cr / r.opt_prem_cr : 0;
    const group = sym => (GROUPS.find(([, ss]) => ss.includes(sym)) || ['Other'])[0];
    const by = {};
    (r.top_futures || []).forEach(c => { (by[group(c.sym)] = by[group(c.sym)] || [0, 0])[0] += c.notl * futPer; });
    (r.top_options || []).forEach(c => { (by[group(c.sym)] = by[group(c.sym)] || [0, 0])[1] += c.prem * optPer; });
    const rows = Object.entries(by).sort((a, b) => (b[1][0] + b[1][1]) - (a[1][0] + a[1][1]));
    const lead = rows.slice(0, 2).map(([g, v], i) => `${i ? g.toLowerCase() : g} ${cr(v[0] + v[1])} Cr`);
    $('tdFoldDrvSum').textContent = lead.length ? `${joinList(lead)} ${lead.length > 1 ? 'lead' : 'leads'}${d.state === 'closed' ? '' : ' so far'}` : 'No trades yet';
    const mx = Math.max(...rows.map(([, v]) => v[0] + v[1]), 1e-9);
    const covF = r.fut_notl_cr ? (r.top_futures || []).reduce((a, c) => a + c.notl, 0) / r.fut_notl_cr * 100 : 0;
    const covO = r.opt_prem_cr ? Math.min((r.top_options || []).reduce((a, c) => a + c.prem, 0) / r.opt_prem_cr * 100, 100) : 0;
    $('tdDrvSub').textContent = d.state === 'closed' ? 'Revenue booked today, by commodity' : 'Revenue booked so far today, by commodity';
    box.innerHTML = rows.map(([g, [fv, ov]]) =>
      `<div class="drv"><span class="drv-name">${esc(g)}</span><span class="drv-bar" role="img" aria-label="${esc(g)}: futures ₹${num(fv, 2)} crore, options ₹${num(ov, 2)} crore">`
      + `<i style="width:${(fv / mx * 100).toFixed(1)}%;background:var(--mcx-fut)"></i><i style="width:${(ov / mx * 100).toFixed(1)}%;background:var(--mcx-opt)"></i></span>`
      + `<span class="drv-val">${cr(fv + ov)}</span></div>`).join('')
      + `<div class="legend"><span><i class="sw sw--fut"></i>Futures</span><span><i class="sw sw--opt"></i>Options</span></div>`
      + `<p class="note">₹ crore, from the most active contracts, which cover ${covF.toFixed(0)}% of futures notional and ${covO.toFixed(0)}% of option premium. `
      + `So far: futures notional ${cr(r.fut_notl_cr, 0)} Cr; option premium ${cr(r.opt_prem_cr, 0)} Cr on ${cr(r.opt_notl_cr, 0)} Cr notional; `
      + `${num(r.active_futures)} futures and ${num(r.active_options)} option contracts traded.`
      + (r.day_type ? ` The projection treats today as a ${r.day_type === 'US_HOLIDAY' ? 'US market holiday' : r.day_type === 'AFTER_OPT_EXPIRY' ? 'post-CrudeOil-options-expiry day' : r.day_type === 'BULLION_EXPIRY' ? 'gold / silver options expiry day' : esc(String(r.day_type).toLowerCase()) + ' day'}${r.day_description ? ` (${esc(r.day_description.split('.')[0].replace(/\s*\(n=\d+\)/, ''))})` : ''}.` : '') + '</p>';
  }

  function renderContracts(d) {
    const box = $('tdContracts'), r = d.r;
    document.querySelectorAll('#tdCtrSeg button').forEach(b => {
      b.setAttribute('aria-selected', String(b.dataset.kind === S.kind));
      b.tabIndex = b.dataset.kind === S.kind ? 0 : -1;     // one tab stop; arrows move between them
    });
    if (d.state === 'pre' || !r || !r.top_options) { box.innerHTML = '<p class="note">Available once today’s first snapshot arrives.</p>'; return; }
    const futPer = r.fut_notl_cr ? r.booked_fut_rev_cr / r.fut_notl_cr : 0;
    const optPer = r.opt_prem_cr ? r.booked_opt_rev_cr / r.opt_prem_cr : 0;
    let head, body;
    if (S.kind === 'futures') {
      $('tdCtrSub').textContent = 'Ranked by futures notional traded today';
      head = ['Futures contract', 'Notional ₹ Cr', 'Share of futures', 'Booked ₹ Cr'];
      body = (r.top_futures || []).slice(0, 8).map(c => [esc(c.sym), num(c.notl, 0), r.fut_notl_cr ? `${num(c.notl / r.fut_notl_cr * 100, 1)}%` : '—', num(c.notl * futPer, 2)]);
    } else {
      $('tdCtrSub').textContent = 'Ranked by option premium traded today';
      head = ['Option contract', 'Premium ₹ Cr', 'Prem / notional', 'Booked ₹ Cr'];
      body = (r.top_options || []).slice(0, 8).map(c => [esc(c.sym), num(c.prem, 0), c.notl ? `${num(c.prem / c.notl * 100, 2)}%` : '—', num(c.prem * optPer, 2)]);
    }
    box.innerHTML = `<table class="v2-table"><thead><tr>${head.map(x => `<th scope="col">${x}</th>`).join('')}</tr></thead>`
      + `<tbody>${body.map(row => `<tr>${row.map(x => `<td>${x}</td>`).join('')}</tr>`).join('')}</tbody></table>`;
  }

  // ── The case for MCX and what is worth a look ─────────────────────────────
  // Each answer fills as its own feed arrives; the sentence and the list wait for all, so they are written once.
  function renderCase() {
    const SM = MCX.signalsModel, m = SM.mcxOf(CASE.data.bands), c = CASE.chain = SM.chainOf({ mcx: m, quarterly: CASE.data.quarterly, valuation: CASE.data.valuation });
    $('tdChain').innerHTML = c.links.map(l => {
      const L = SM.LINK[l.id], [cls, mark] = l.key ? SM.MARK[l.sev] : ['none', ''];
      const a = l.key ? l.answer : CASE.err[L.feed] ? 'Could not load' : CASE.data[L.feed] ? 'No reading yet' : 'Loading…';
      return `<a class="td-link" href="${LOOK_PAGE[l.id]}"><span class="td-link-w"><span class="td-link-k">${L.name}</span><span class="td-link-q">${L.q}</span></span>`
        + `<span class="sv-c-a sv-c-a--${cls}">${mark ? `<i aria-hidden="true">${mark}</i>` : ''}${a}</span></a>`;
    }).join('');
    const failed = CASE.done ? c.links.filter(l => CASE.err[SM.LINK[l.id].feed]) : [], err = $('tdCaseErr');
    if (failed.length) MCX.ui.fail(err, joinList(failed.map(l => SM.LINK[l.id].what)), CASE.err[SM.LINK[failed[0].id].feed], () => loadCase());
    else err.textContent = '';
    if (!CASE.done) return;
    $('tdCaseHead').textContent = failed.length === c.links.length ? 'The four answers could not be loaded.' : SM.chainLede(c).head;
    if (c.date) MCX.fresh.kicker($('tdCaseAt'), 'The same four questions as Signals, on closing prices', 'share_price', c.date);
    renderLook(c, m, failed.length > 0);
  }
  function renderLook(c, m, partial) {
    const h = S.home;
    if (!CASE.done || (!h && !S.homeErr)) return;
    const today = MCX.market.ist().iso, ahead = h && h.ahead;
    const l = lookOf(c, m && c.by.revenue.key ? MCX.trend.turnsIn(m.history, m.today.adr10) : null, ahead, today);
    const row = r => `<span class="td-look-k td-look-k--${r.kind}">${esc(r.tag)}</span><span class="td-look-t">${r.q ? `<span class="td-look-q">${esc(r.q)}</span> ` : ''}${esc(r.text)}</span>`;
    const none = partial || !ahead ? 'Nothing to flag from what did load.' : 'Nothing to flag: no answer has changed, no level is close, and the next 7 days have no closures or expiries.';
    $('tdLook').innerHTML = l.rows.length ? l.rows.map(r => `<li>${r.href ? `<a href="${r.href}">${row(r)}</a>` : `<span class="td-look-row">${row(r)}</span>`}</li>`).join('') : `<li class="muted">${none}</li>`;
    const notes = [];
    if (l.rest.length) notes.push(`Also: ${l.rest.map(r => `${r.tag}, ${r.text}`).join('; ')}.`);
    if (partial) notes.push('An answer that did not load could not be checked for changes.');
    if (!ahead) notes.push('The dates ahead could not be loaded.');
    $('tdLookNote').hidden = !notes.length;
    $('tdLookNote').textContent = notes.join(' ');
  }

  function renderFoot(d) {
    const r = d.r;
    let s = 'MCX market data via relay, every 15 minutes.';
    if (r && r.success && r.fut_notl_cr && r.opt_prem_cr && r.booked_fut_rev_cr) {
      const fr = r.booked_fut_rev_cr / r.fut_notl_cr * 1e7 / 2, or = r.booked_opt_rev_cr / r.opt_prem_cr * 1e7 / 2;
      s += ` Revenue = futures notional × ₹${num(fr, 0)}/cr + option premium × ₹${num(or, 0)}/cr, both sides.`;
    }
    $('tdFoot').textContent = s;
  }

  function publishStatus(d) {
    const label = d.state === 'live' ? 'Live' : d.state === 'closed' ? 'Session closed'
      : !d.h ? 'Loading' : !d.h.today_is_session ? 'No trading today' : d.ist.min < 540 ? 'Opens 09:00 IST' : 'Waiting for data';
    MCX.store.set('session', { state: d.state, label });
    // Off the Today page the completed days load only when the header needs them:
    // before the session opens, to say whether there is one today.
    if (d.state === 'pre' && !d.h && !S.homeErr) loadHome();
    if (d.state === 'pre' && d.h) {
      const meta = $('refreshMeta');
      if (meta) meta.textContent = `data through ${fmt.dayMonth(d.h.sessions_through)}`;
    }
  }

  function render() {
    if (S.refresh === undefined && !S.home) return;        // nothing to show yet
    const d = derive();
    if (S.refresh === undefined && d.state === 'pre' && d.ist.min >= 540) return;   // wait for the first refresh during the day
    // Each section on its own: one that throws on odd data is logged and keeps
    // its last content, instead of stopping every section after it.
    const safe = (name, fn) => { try { return fn(); } catch (e) { console.error('[today] ' + name, e); } };
    const l = safe('lede', () => lede(d));
    safe('stats', () => { $('tdStats').innerHTML = panelStats(d); });
    safe('sessions', () => renderSessions(d)); safe('averages', () => renderAverages(d));
    safe('trust', () => renderTrust(d)); safe('daily', () => renderDaily(d));
    safe('drivers', () => renderDrivers(d)); safe('contracts', () => renderContracts(d));
    safe('look', () => { if (CASE.done) renderCase(); }); safe('foot', () => renderFoot(d));
    safe('status', () => publishStatus(d));
    if (S.present) safe('present', () => renderPresent(d, l));
    if (PF.data) safe('profile', () => renderProfile());
    S.width = $('today').clientWidth;
  }

  // ── Present mode: headline, figures and the sessions chart, full screen ──
  function openPresent() {
    if (S.present) return;
    const el = document.createElement('div');
    el.className = 'present'; el.id = 'present';
    el.setAttribute('role', 'dialog'); el.setAttribute('aria-modal', 'true'); el.setAttribute('aria-label', 'Present mode');
    el.innerHTML = '<div class="present-in"><div class="present-top"><span class="present-brand">MCX Revenue Monitor<small>Tusk Invest</small></span>'
      + '<span style="display:flex;align-items:center;gap:12px"><span class="status" id="presentStatus"></span>'
      + '<button type="button" class="icon-btn" id="presentClose" aria-label="Leave present mode" title="Leave present mode (Esc)">'
      + '<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round"><path d="M6 6l12 12M18 6L6 18"/></svg></button></span></div>'
      + '<h1 class="headline" id="presentHead"></h1><div class="present-body"><div id="presentStats"></div>'
      + '<div><div class="chart-box" id="presentChart"></div><div class="legend" id="presentLegend"></div><p class="note" id="presentNote"></p></div></div>'
      + '<div class="present-foot">Press Esc to leave presentation mode</div></div>';
    document.body.appendChild(el);
    S.present = true;
    el.querySelector('#presentClose').addEventListener('click', closePresent);
    if (el.requestFullscreen) el.requestFullscreen().catch(() => {});
    render();
    el.querySelector('#presentClose').focus();
  }
  function closePresent() {
    const el = $('present');
    if (!el) return;
    if (document.fullscreenElement) document.exitFullscreen().catch(() => {});
    el.remove();
    S.present = false;
    const b = $('presentBtn'); if (b) b.focus();
  }
  function renderPresent(d, l) {
    const el = $('present');
    if (!el) return;
    const status = $('livePill');
    el.querySelector('#presentStatus').textContent = `${status ? status.textContent : ''} · ${fmt.day(d.ist.iso)}${d.state === 'live' ? ` · ${d.clock} IST` : ''}`;
    el.querySelector('#presentStatus').dataset.state = d.state === 'live' ? 'live' : 'final';
    el.querySelector('#presentHead').textContent = l.head;
    el.querySelector('#presentStats').innerHTML = panelStats(d);
    const box = el.querySelector('#presentChart');
    if (d.h) {
      const { rows, live } = chartRows(d);
      const w = Math.round(box.clientWidth) || 900;
      box.innerHTML = sessionsSvg({ w, rows, live, ma45: d.h.ma45, uid: 'p', todayIso: d.ist.iso, scale: 1.3, h: Math.max(320, Math.min(520, window.innerHeight - 360)) });
      el.querySelector('#presentLegend').innerHTML = sessionsLegend(live, false);
      el.querySelector('#presentNote').textContent = live && live.range
        ? 'The range is where the final landed on 8 of 10 past days, relative to the projection made at this time of day. It narrows through the evening.' : '';
    }
  }

  // ── Wiring ───────────────────────────────────────────────────────────────
  MCX.store.on('refresh', r => {
    const was = S.refresh && S.refresh.session_closed;
    S.refresh = r;
    // The day closed: pick up its final row when it lands (if the completed days are shown or loaded)
    if (homeBehind(r, S.home, was) && (S.home || MCX.router.current() === 'today')) loadHome(true);
    render();
  });
  makeRangeToggle({
    key: 'spark', containerId: 'tdDailyRange', ranges: ['30D', '60D', 'Q', '1Y'], defaultRange: '60D',
    labelIds: ['tdDailyRangeLabel'], onChange: () => { if (S.home) renderDaily(derive()); },
  });
  $('tdCtrSeg').addEventListener('click', e => {
    const b = e.target.closest('button[data-kind]');
    if (!b || b.dataset.kind === S.kind) return;
    S.kind = b.dataset.kind;
    renderContracts(derive());
  });
  $('tdCtrSeg').addEventListener('keydown', e => {           // arrow keys move between the two tabs
    if (e.key !== 'ArrowLeft' && e.key !== 'ArrowRight') return;
    S.kind = S.kind === 'options' ? 'futures' : 'options';
    renderContracts(derive());
    document.querySelector(`#tdCtrSeg button[data-kind="${S.kind}"]`).focus();
  });
  // ── Session profile: how a day's turnover is spread, over the last N days (loaded when opened) ──
  function loadProfile() {
    if (PF.loading) return;
    PF.loading = true;
    const days = RANGE_TRADING_DAYS[rangeState.intraday || '30D'] || 30;
    fetchRanged('/api/exchange_dashboard?view=intraday_curve&days=' + days).then(d => {
      if (!d.success) throw new Error(d.error || 'No data');
      PF.data = d; renderProfile();
    }).catch(e => MCX.ui.fail($('tdProfBuckets'), 'the session profile', e, loadProfile))
      .finally(() => { PF.loading = false; });
  }
  function renderProfile() {
    const d = PF.data;
    if (!d || !$('tdProfile').open || !$('tdProfCum').clientWidth) return;     // drawn when it is visible
    const empty = profileEmptyNote(d);
    if (empty) {                      // no qualifying day: say so instead of "the last —, 0%"
      $('tdProfLede').textContent = empty;
      $('tdProfBuckets').innerHTML = ''; $('tdProfCum').innerHTML = ''; $('tdProfLegend').innerHTML = '';
      return;
    }
    const bs = profileShares(d);
    if (!bs || !bs.length) {          // no buckets in the payload: say so instead of throwing on reduce()
      $('tdProfLede').textContent = 'No session profile is available for this period.';
      $('tdProfBuckets').innerHTML = ''; $('tdProfCum').innerHTML = '';
      return;
    }
    const evening = bs.filter(b => b.start >= 480).reduce((a, b) => a + b.share, 0);
    const top = bs.reduce((a, b) => (b.share / (b.end - b.start) > a.share / (a.end - a.start) ? b : a));
    const r = S.refresh, live = r && r.success && !r.session_closed && r.trading_date === MCX.market.ist().iso;
    const n = d.rolling_average.days_used;
    const span = bs[bs.length - 1].end, closeLab = bs[bs.length - 1].label.split('–')[1];   // 23:30, or 23:55 in US winter
    $('tdProfLede').textContent = `On the median day of the last ${n === 1 ? 'full session' : n + ' full sessions'}, ${num(evening, 0)}% of turnover came in the evening session (17:00–${closeLab}). `
      + `The busiest stretch per hour is ${top.label}.` + (live ? ` By ${clock(r.elapsed_min)} a typical day has done ${num(doneBy(bs, r.elapsed_min), 0)}% of its turnover.` : '');
    const mx = Math.max(...bs.map(b => Math.max(b.p90 || 0, b.share, b.fixed))) * 1.08;
    const X = v => (v / mx * 100).toFixed(2);
    $('tdProfBuckets').innerHTML = '<div class="prof-rows">' + bs.map(b => `<div class="prof-row" title="${esc(`${b.label}: ${num(b.share, 1)}% on the median day${b.p10 !== null ? `, ${num(b.p10, 0)}–${num(b.p90, 0)}% on 8 days in 10` : ''}; fixed weights ${num(b.fixed, 0)}%`)}">`
      + `<span class="prof-name">${esc(b.label)}</span><span class="prof-track" aria-hidden="true">`
      + (b.p10 !== null ? `<i class="prof-range" style="left:${X(b.p10)}%;width:${(X(b.p90) - X(b.p10)).toFixed(2)}%"></i>` : '')
      + `<i class="prof-bar" style="width:${X(b.share)}%"></i><i class="prof-fixed" style="left:${X(b.fixed)}%"></i></span>`
      + `<span class="prof-val">${num(b.share, 1)}%</span></div>`).join('') + '</div>';
    // Cumulative: share of the day done by each time
    const box = $('tdProfCum'), w = Math.round(box.clientWidth) || 420, h = 190;
    const f = V.frame(w, h, 100, [40, 8, 10, 26]);
    const Xm = m => f.pl + f.iw * m / span;
    const typical = doneByPoints(bs).map(m => `${Xm(m).toFixed(1)},${f.y(doneBy(bs, m)).toFixed(1)}`).join('L');
    let fixedAcc = 0;
    const fixed = [`${Xm(0).toFixed(1)},${f.y(0).toFixed(1)}`].concat(bs.map(b => { fixedAcc += b.fixed; return `${Xm(b.end).toFixed(1)},${f.y(Math.min(fixedAcc, 100)).toFixed(1)}`; })).join('L');
    const sv = [V.open(w, h, `Share of the day's turnover done by each time on the median day: ${bs.map(b => `${b.label.split('–')[1]} ${num(doneBy(bs, b.end), 0)}%`).join(', ')}`)];
    sv.push(V.grid(f, [0, 25, 50, 75, 100], v => `${v}%`));
    sv.push(`<path d="M${fixed}" class="c-typical"/>`, `<path d="M${typical}" class="c-line"/>`);
    if (live) {
      const xn = Xm(r.elapsed_min);
      sv.push(`<line x1="${xn.toFixed(1)}" x2="${xn.toFixed(1)}" y1="${f.pt}" y2="${(f.h - f.pb).toFixed(1)}" class="c-now"/>`);
      sv.push(txt(xn + (xn < w - 90 ? 6 : -6), f.pt + 10, 'c-label2', `Now ${num(doneBy(bs, r.elapsed_min), 0)}%`, xn < w - 90 ? null : 'end', true));
    }
    [[0, '09:00'], [360, '15:00'], [720, '21:00'], [span, closeLab]].forEach(([m, lab]) => sv.push(txt(Xm(m), h - 8, 'c-tick', lab, m === 0 ? 'start' : m === span ? 'end' : 'middle')));
    sv.push('</svg>');
    box.innerHTML = sv.join('');
    $('tdProfLegend').innerHTML = '<span><i class="sw sw--line"></i>Median day</span><span><i class="sw sw--typical"></i>Fixed weights (the engine’s fallback)</span>';
    $('tdProfBasis').innerHTML = INFO + `<span>Turnover here is futures notional plus option premium from the 15-minute snapshots, not revenue: futures earn ₹210 and options ₹4,180 per crore, so the shares differ from revenue shares. `
      + 'Medians, not averages, because a few days with a stale first snapshot inflate the opening bucket; the bars are scaled so the day adds to 100%. The grey band is the 10th to 90th percentile day; the tick is the fixed weight the projection falls back on. '
      + 'Inside each stretch the median-day line, and the share done by now, follow the measured within-stretch shape the projection uses (the open is a burst, 17:00–19:30 builds late, 19:30–22:00 starts fast).</span>';
  }
  $('tdProfile').addEventListener('toggle', e => { if (e.target.open) { if (PF.data) renderProfile(); else loadProfile(); } });
  makeRangeToggle({ key: 'intraday', containerId: 'tdProfRange', ranges: ['30D', '60D', 'Q'], defaultRange: '30D', labelIds: ['tdProfRangeLabel'],
                    onChange: () => { PF.data = null; if ($('tdProfile').open) loadProfile(); } });
  // The detail sits in rows that open one by one; which are open is remembered. They open in mount(), not at load,
  // so an open session profile is not fetched on a page that never shows it. Charts need a width, so a row draws as it opens.
  const FOLDS = ['tdFoldDrv', 'tdFoldTrust', 'tdFoldDaily', 'tdProfile'], FOLD_KEY = 'mcx.today.open';
  let foldsSet = false;
  function openFolds() {
    if (foldsSet) return;
    foldsSet = true;
    const was = MCX.storage.get(FOLD_KEY, '').split(',');
    FOLDS.forEach(id => {
      $(id).open = was.includes(id);
      $(id).addEventListener('toggle', () => { MCX.storage.set(FOLD_KEY, FOLDS.filter(isOpen).join(',')); if (isOpen(id)) render(); });
    });
  }
  document.addEventListener('click', e => { if (e.target.closest && e.target.closest('[data-action="present"]')) openPresent(); });
  document.addEventListener('keydown', e => { if (e.key === 'Escape' && S.present) closePresent(); });
  document.addEventListener('fullscreenchange', () => { if (!document.fullscreenElement && S.present) closePresent(); });
  MCX.router.onChange(r => { if (r.id !== 'today' && S.present) closePresent(); });
  if (window.ResizeObserver) {
    let queued = false;
    new ResizeObserver(() => {
      if (queued) return;
      queued = true;
      requestAnimationFrame(() => { queued = false; if (Math.abs($('today').clientWidth - S.width) > 2 && S.home) render(); });
    }).observe($('today'));
  }
  window.addEventListener('resize', () => { if (S.present) render(); });

  MCX.today = {
    mount() { openFolds(); loadHome(); loadCase(); render(); },
    // The case, when the refresh dropped one of its feeds (the refresh button, or a view over 30 minutes old)
    refresh(info) { if (((info && info.dropped) || []).some(u => Object.values(CASE_FEEDS).includes(u))) loadCase(); },
  };
  // No load here: Today's mount() loads the completed days, and publishStatus() loads them off
  // Today only before the open, when the header status needs them (Phase 4: this used to run on
  // every page load, a ~2-6 s cold request most pages never used).
})();

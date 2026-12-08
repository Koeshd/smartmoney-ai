(() => {
  'use strict';

  // 실제 체결 CVD: 저장된 캔들의 buy/sell(Bybit 선물 실제 체결, 테이커 매수·매도 수량)을 누적합니다.
  // - 체결 자료가 없는 봉(flow_ok=0)은 추정으로 채우지 않고 CVD를 그대로 두며 회색으로 그립니다.
  // - 진행 중인 봉은 그리지 않습니다. 다이버전스는 확정봉만 쓰고, 스윙 오른쪽 N봉이 확정된 봉에 표시합니다.
  // - 다이버전스는 두 스윙 사이 모든 봉에 실제 체결 자료가 있고, 같은 CVD 구간(초기화 단위)일 때만 표시합니다.

  const DEFAULTS = { pivot: 5, maxGap: 80, maxShown: 4, hidden: false, reset: 'day' };
  const UP = '#1ebba1', DOWN = '#ef6a85', GAP = '#5d6675', EMA = '#e9ae6e';

  function realDelta(row) {
    if (!row || row.forming || !row.flow_ok) return null;
    const buy = Number(row.buy), sell = Number(row.sell);
    return row.buy != null && row.sell != null && Number.isFinite(buy) && Number.isFinite(sell) ? buy - sell : null;
  }

  function segmentOf(stamp, reset) {
    if (reset === 'none') return 0;
    const span = reset === 'hour' ? 3600000 : 86400000; // 하루 = UTC 00:00 (KST 09:00), TradingView 일봉과 같은 기준
    return Math.floor(stamp / span);
  }

  function isPivot(rows, i, n, key, high) {
    if (i - n < 0 || i + n >= rows.length) return false;
    const v = rows[i][key];
    for (let j = i - n; j <= i + n; j++) {
      if (j === i) continue;
      const w = rows[j][key];
      if (high ? (j < i ? w >= v : w > v) : (j < i ? w <= v : w < v)) return false;
    }
    return true;
  }

  // rows: 시간순 확정·진행 캔들. step: 봉 길이(ms). 반환값은 그리기와 시험에 같이 씁니다.
  function compute(rows, step, options = {}) {
    const opt = { ...DEFAULTS, ...options };
    const bars = [];
    let cvd = 0, seg = null, segBars = 0, segReal = 0;
    for (const row of rows) {
      if (row.forming) continue;
      const s = segmentOf(row.s, opt.reset);
      if (s !== seg) { seg = s; cvd = 0; segBars = 0; segReal = 0; }
      const delta = realDelta(row);
      const open = cvd;
      if (delta != null) cvd += delta;
      segBars += 1; segReal += delta != null ? 1 : 0;
      bars.push({ s: row.s, seg, open, close: cvd, real: delta != null, h: Number(row.h), l: Number(row.l) });
    }

    const n = opt.pivot, divergences = [];
    // 연속(빈 봉 없음) 구간 안에서만 스윙을 찾습니다.
    const contiguous = i => {
      for (let j = Math.max(1, i - n); j <= Math.min(bars.length - 1, i + n); j++)
        if (bars[j].s - bars[j - 1].s !== step) return false;
      return i - n >= 0;
    };
    const allReal = (a, b) => {
      for (let j = a; j <= b; j++) if (!bars[j].real) return false;
      return true;
    };
    let lastHigh = null, lastLow = null;
    for (let i = n; i + n < bars.length; i++) {
      if (!contiguous(i)) continue;
      const confirm = i + n;
      for (const high of [true, false]) {
        if (!isPivot(bars, i, n, high ? 'h' : 'l', high)) continue;
        const point = { i, price: high ? bars[i].h : bars[i].l, cvd: bars[i].close, seg: bars[i].seg };
        const prev = high ? lastHigh : lastLow;
        if (prev && prev.seg === point.seg && i - prev.i <= opt.maxGap && bars[i].s - bars[prev.i].s === (i - prev.i) * step &&
            allReal(prev.i, i)) {
          const regular = high ? point.price > prev.price && point.cvd < prev.cvd : point.price < prev.price && point.cvd > prev.cvd;
          const hidden = opt.hidden && (high ? point.price < prev.price && point.cvd > prev.cvd : point.price > prev.price && point.cvd < prev.cvd);
          if (regular || hidden) divergences.push({
            side: high ? -1 : 1, kind: regular ? 'regular' : 'hidden',
            from: { s: bars[prev.i].s, price: prev.price, cvd: prev.cvd },
            to: { s: bars[i].s, price: point.price, cvd: point.cvd },
            confirmed: bars[confirm].s
          });
        }
        if (high) lastHigh = point; else lastLow = point;
      }
    }
    return { bars, divergences, coverage: segBars ? segReal / segBars : null, segBars, segReal };
  }

  function ema(values, length) {
    const k = 2 / (length + 1), out = [];
    let prev = null, seg = null;
    for (const v of values) {
      if (v.seg !== seg) { seg = v.seg; prev = null; }
      prev = prev == null ? v.close : prev + k * (v.close - prev);
      out.push(prev);
    }
    return out;
  }

  const view = { chart: null, candles: null, avg: null, lines: [], markers: null, key: '' };

  function detach() {
    if (!view.chart) return;
    try {
      for (const series of [view.candles, view.avg, ...view.lines]) if (series) view.chart.removeSeries(series);
    } catch (_) { /* 차트가 이미 사라진 경우 */ }
    Object.assign(view, { chart: null, candles: null, avg: null, lines: [], markers: null, key: '' });
  }

  function attach(chart, L) {
    if (view.chart === chart) return true;
    detach();
    if (!L?.CandlestickSeries || !L.LineSeries || !L.createSeriesMarkers) return false;
    const pane = 1;
    const common = { lastValueVisible: false, priceLineVisible: false, priceFormat: { type: 'volume' } };
    view.candles = chart.addSeries(L.CandlestickSeries, { ...common, upColor: UP, downColor: DOWN, borderVisible: false,
      wickVisible: false, lastValueVisible: true, title: 'CVD' }, pane);
    view.avg = chart.addSeries(L.LineSeries, { ...common, color: EMA, lineWidth: 1, crosshairMarkerVisible: false }, pane);
    for (let k = 0; k < DEFAULTS.maxShown; k++)
      view.lines.push(chart.addSeries(L.LineSeries, { ...common, lineWidth: 2, crosshairMarkerVisible: false, pointMarkersVisible: false }, pane));
    view.candles.priceScale().applyOptions({ scaleMargins: { top: 0.18, bottom: 0.08 } });
    view.markers = L.createSeriesMarkers(view.candles, []);
    view.chart = chart;
    try {
      const host = chart.chartElement?.() || null;
      const total = host?.clientHeight || 0;
      chart.panes()[pane]?.setHeight(Math.max(110, Math.round(total * 0.32)));
    } catch (_) { /* 높이 지정은 선택 사항 */ }
    return true;
  }

  // rows: 차트에 올라간 캔들(시간순). enabled=false면 창을 제거합니다.
  function update(chart, L, rows, tf, enabled, options = {}) {
    if (!enabled || !chart) { detach(); return null; }
    if (!attach(chart, L)) return null;
    const step = tf * 60000;
    const result = compute(rows, step, options);
    const key = JSON.stringify([tf, result.bars.length, result.bars.at(-1), result.bars[0]?.s, result.divergences.length,
      result.divergences.at(-1)?.confirmed]);
    if (key === view.key) return result;
    view.key = key;

    const candles = [], avg = [];
    const averages = ema(result.bars, 20);
    result.bars.forEach((b, i) => {
      const time = b.s / 1000;
      const color = !b.real ? GAP : b.close >= b.open ? UP : DOWN;
      candles.push({ time, open: b.open, high: Math.max(b.open, b.close), low: Math.min(b.open, b.close), close: b.close, color });
      avg.push({ time, value: averages[i] });
    });
    view.candles.setData(candles);
    view.avg.setData(avg);

    const shown = result.divergences.slice(-DEFAULTS.maxShown);
    view.lines.forEach((series, k) => {
      const d = shown[k];
      if (!d) { series.setData([]); return; }
      const color = d.side === 1 ? UP : DOWN;
      series.applyOptions({ color, lineStyle: d.kind === 'regular' ? 0 : 2 });
      series.setData([{ time: d.from.s / 1000, value: d.from.cvd }, { time: d.to.s / 1000, value: d.to.cvd }]);
    });
    const label = d => (d.kind === 'hidden' ? '숨은 ' : '') + (d.side === 1 ? '강세' : '약세');
    view.markers.setMarkers(shown.map(d => ({
      time: d.confirmed / 1000,
      position: d.side === 1 ? 'belowBar' : 'aboveBar',
      shape: d.side === 1 ? 'arrowUp' : 'arrowDown',
      color: d.side === 1 ? UP : DOWN,
      text: label(d)
    })).sort((a, b) => a.time - b.time));

    // 오늘 구간에서 실제 체결 자료가 있는 봉 비율. 전부 있으면 숨깁니다.
    const cover = result.coverage == null || result.coverage >= 0.995 ? '' : ` ${Math.round(result.coverage * 100)}%`;
    view.candles.applyOptions({ title: 'CVD' + cover });
    return result;
  }

  if (typeof window === 'object') window.smartMoneyCvd = { compute, update, detach };
  if (typeof module === 'object' && module.exports) module.exports = { compute };
})();

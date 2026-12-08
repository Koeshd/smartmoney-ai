(() => {
  'use strict';

  const storageKey = 'smc.knn.navigator.settings';
  const defaults = {
    price: 'hl2', target: 'price_action', price_period: 5, target_period: 5, neighbors: 3, smoothing: 50,
    line_up: '#42dbc1', line_down: '#ff7488', line_neutral: '#ffc26b', line_reference: '#78a9df',
    background: false, background_up: '#42dbc1', background_down: '#ff7488'
  };
  const modelKeys = ['price', 'target', 'price_period', 'target_period', 'neighbors', 'smoothing'];
  const averages = { sma: '단순 이동평균 (SMA)', wma: '가중 이동평균 (WMA)', ema: '지수 이동평균 (EMA)', hma: '헐 이동평균 (HMA)' };
  const priceOptions = { hl2: '고가·저가 평균 (HL2)', vwap: '거래량 가중 평균 (VWAP)', ...averages };
  const targetOptions = { price_action: '프라이스 액션 (Price Action)', vwap: '거래량 가중 평균 (VWAP)', volatility: '변동성 (ATR)', ...averages };
  const ranges = { price_period: [2, 200], target_period: [2, 200], neighbors: [2, 200], smoothing: [2, 500] };
  const directionLabels = { 1: '상승', '-1': '하락', 0: '중립' };
  const clock = new Intl.DateTimeFormat('ko-KR', {
    timeZone: 'Asia/Seoul', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hourCycle: 'h23'
  });
  const formatPrice = new Intl.NumberFormat('ko-KR', { maximumFractionDigits: 3 });
  const views = new WeakMap();

  function normalize(input) {
    const value = { ...defaults };
    if (!input || typeof input !== 'object') return value;
    if (Object.hasOwn(priceOptions, input.price)) value.price = input.price;
    if (Object.hasOwn(targetOptions, input.target)) value.target = input.target;
    for (const [key, [min, max]] of Object.entries(ranges)) {
      if (typeof input[key] === 'number' && Number.isFinite(input[key]))
        value[key] = Math.max(min, Math.min(max, Math.round(input[key])));
    }
    if (typeof input.background === 'boolean') value.background = input.background;
    for (const key of Object.keys(defaults).filter(key => key.startsWith('line_') || key.startsWith('background_'))) {
      if (typeof input[key] === 'string' && /^#[0-9a-f]{6}$/i.test(input[key])) value[key] = input[key].toLowerCase();
    }
    return value;
  }

  let prefs = { ...defaults };
  try {
    prefs = normalize(JSON.parse(localStorage.getItem(storageKey) || 'null'));
  } catch (_) {}

  function settings() {
    return Object.fromEntries(modelKeys.map(key => [key, prefs[key]]));
  }

  function select(key, choices) {
    return `<select name="${key}">${Object.entries(choices).map(([id, label]) => `<option value="${id}">${label}</option>`).join('')}</select>`;
  }

  function numberInput(key) {
    const [min, max] = ranges[key];
    return `<input name="${key}" type="number" min="${min}" max="${max}" step="1" inputmode="numeric">`;
  }

  function hue(kind) {
    return kind === 1 ? prefs.line_up : kind === -1 ? prefs.line_down : prefs.line_neutral;
  }

  function showValues(view) {
    const data = view.data, latest = data?.points?.at(-1);
    const canShowDirection = data?.status === 'ready' && Object.hasOwn(directionLabels, data.direction);
    const statusLabels = {
      warming: '설정에 필요한 확정봉 수집 중', waiting: '확정봉 수신 대기',
      gap: '최신 확정봉 수신 대기', unavailable: '지표 연결 대기'
    };
    view.status.textContent = canShowDirection
      ? 'KNN 선 ' + directionLabels[data.direction] : statusLabels[data?.status] || '계산 중';
    view.status.style.color = canShowDirection ? hue(data.direction) : '';
    view.values.hidden = !Number.isFinite(latest?.fast) && !Number.isFinite(latest?.slow);
    view.fast.textContent = Number.isFinite(latest?.fast) ? formatPrice.format(latest.fast) : '—';
    view.fast.style.color = hue(latest?.side);
    view.slow.textContent = Number.isFinite(latest?.slow) ? formatPrice.format(latest.slow) : '—';
    view.slow.style.color = prefs.line_reference;
    const last = Number.isSafeInteger(data?.s) && Number.isInteger(data?.tf) ? data.s + data.tf * 60000 : null;
    view.closeTime.textContent = last === null ? '' : `확정 ${clock.format(last)} KST`;
  }

  function syncFields(view) {
    for (const element of view.fields) {
      if (element.name === 'background') element.checked = prefs.background;
      else element.value = prefs[element.name];
    }
    view.pricePeriodLabel.textContent = prefs.price === 'vwap' ? '가격 VWAP 지연 (봉)' : '가격 평활 기간';
    view.targetPeriodLabel.textContent = prefs.target === 'volatility' ? '비교 기간 (ATR 14봉 고정)'
      : prefs.target === 'vwap' ? '비교 VWAP 지연 (봉)' : '비교 평활 기간';
    view.targetPeriod.disabled = prefs.target === 'volatility';
  }

  function update(panel, view, next) {
    const modelChanged = modelKeys.some(key => next[key] !== prefs[key]);
    const changed = Object.keys(defaults).some(key => next[key] !== prefs[key]);
    prefs = next;
    syncFields(view);
    if (!changed) return;
    try {
      localStorage.setItem(storageKey, JSON.stringify(prefs));
    } catch (_) {}
    showValues(view);
    panel.dispatchEvent(new CustomEvent('smartmoney-knn-settings', { bubbles: true, detail: { modelChanged } }));
  }

  function mount(panel) {
    if (!document.getElementById('knnNavigatorStyles')) {
      const style = document.createElement('style');
      style.id = 'knnNavigatorStyles';
      style.textContent = `
        #knnNavigatorPanel {
          border-bottom:1px solid var(--border,#30333a); padding:10px 12px;
          background:var(--panel,#181a1e); min-width:0; font-variant-numeric:tabular-nums;
        }
        #knnNavigatorPanel[hidden], #knnNavigatorPanel [hidden], #chart.full #knnNavigatorPanel { display:none; }
        .knn-nav-head, .knn-nav-values { display:flex; flex-wrap:wrap; align-items:baseline; gap:4px 12px; }
        .knn-nav-head { justify-content:space-between; }
        #knnNavigatorHeading { margin:0; font-size:13px; }
        .knn-nav-status { font-size:12px; font-weight:650; color:var(--mut,#9aabba); }
        .knn-nav-values { margin:5px 0; font-size:11px; color:var(--mut,#9aabba); }
        .knn-nav-values b { margin-inline-start:3px; font-size:12px; }
        .knn-nav-time { font-size:11px; }
        .knn-nav-settings summary { min-height:42px; align-content:center; cursor:pointer; font-size:12px; }
        .knn-nav-fields { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:8px 10px; }
        .knn-nav-fields label {
          display:grid; align-content:start; gap:4px; min-width:0; font-size:11px; color:var(--mut,#9aabba);
        }
        .knn-nav-method { grid-column:1/-1; }
        .knn-nav-fields input, .knn-nav-fields select {
          box-sizing:border-box; margin:0; width:100%; min-width:0; min-height:40px;
          padding:5px 7px; background:var(--bg,#10141b); color:var(--fg,#f0f2f4);
          border:1px solid var(--border,#30333a); border-radius:6px; font:inherit; font-size:16px;
        }
        .knn-nav-fields input[type=color] { cursor:pointer; padding:4px 6px; }
        .knn-nav-fields label.knn-nav-toggle {
          grid-column:1/-1; display:flex; gap:7px; align-items:center; min-height:42px;
        }
        .knn-nav-fields input[type=checkbox] { width:18px; height:18px; min-height:0; flex:none; }
        .knn-nav-fields input:disabled { opacity:.55; }
        .knn-nav-reset { margin:8px 0 0; min-height:40px; font-size:12px; }
        .knn-nav-credit { display:inline-block; margin:8px 0 0 8px; color:var(--mut,#9aabba); font-size:11px; }
      `;
      document.head.append(style);
    }
    panel.setAttribute('aria-labelledby', 'knnNavigatorHeading');
    panel.innerHTML = `
      <div class="knn-nav-head">
        <h2 id="knnNavigatorHeading">KNN 추세 내비게이터</h2>
        <span class="knn-nav-status" role="status"></span>
      </div>
      <p class="knn-nav-values" hidden>
        <span>KNN 선 <b class="knn-nav-fast"></b></span>
        <span>평균선 <b class="knn-nav-slow"></b></span>
        <small class="knn-nav-time"></small>
      </p>
      <details class="knn-nav-settings">
        <summary>KNN 추세 설정</summary>
        <div class="knn-nav-fields">
          <label class="knn-nav-method">가격 기준 ${select('price', priceOptions)}</label>
          <label class="knn-nav-method">비교 기준 ${select('target', targetOptions)}</label>
          <label><span class="knn-nav-price-period-label"></span>${numberInput('price_period')}</label>
          <label><span class="knn-nav-target-period-label"></span>${numberInput('target_period')}</label>
          <label>가까운 이웃 수 ${numberInput('neighbors')}</label>
          <label>추세 평활 기간 ${numberInput('smoothing')}</label>
          <label>상승선 색상 <input name="line_up" type="color"></label>
          <label>하락선 색상 <input name="line_down" type="color"></label>
          <label>중립선 색상 <input name="line_neutral" type="color"></label>
          <label>평균선 색상 <input name="line_reference" type="color"></label>
          <label class="knn-nav-toggle"><input name="background" type="checkbox"> 추세 배경 표시</label>
          <label>상승 배경 색상 <input name="background_up" type="color"></label>
          <label>하락 배경 색상 <input name="background_down" type="color"></label>
        </div>
        <button type="button" class="knn-nav-reset">기본값 복원</button>
        <a class="knn-nav-credit" href="https://www.zeiierman.com/indicators/ai-trend-navigator"
           target="_blank" rel="noopener noreferrer">참고 지표 · Zeiierman</a>
      </details>
    `;
    const view = {
      data: undefined,
      status: panel.querySelector('.knn-nav-status'),
      values: panel.querySelector('.knn-nav-values'),
      fast: panel.querySelector('.knn-nav-fast'),
      slow: panel.querySelector('.knn-nav-slow'),
      closeTime: panel.querySelector('.knn-nav-time'),
      pricePeriodLabel: panel.querySelector('.knn-nav-price-period-label'),
      targetPeriodLabel: panel.querySelector('.knn-nav-target-period-label'),
      targetPeriod: panel.querySelector('[name=target_period]'),
      fields: panel.querySelectorAll('.knn-nav-fields [name]')
    };
    syncFields(view);
    panel.querySelector('.knn-nav-fields').addEventListener('change', event => {
      const control = event.target;
      if (!Object.hasOwn(defaults, control.name)) return;
      const value = control.type === 'checkbox' ? control.checked : control.type === 'number' ? control.valueAsNumber : control.value;
      update(panel, view, normalize({ ...prefs, [control.name]: Number.isNaN(value) ? prefs[control.name] : value }));
    });
    panel.querySelector('.knn-nav-reset').addEventListener('click', () => update(panel, view, { ...defaults }));
    views.set(panel, view);
    return view;
  }

  function render(panel, data, enabled) {
    if (!panel) return;
    panel.hidden = !enabled;
    if (!enabled) return;

    const view = views.get(panel) || mount(panel);
    if (view.data !== data) {
      view.data = data;
      showValues(view);
    }
  }

  function clip(ctx, { left, right, top, bottom }) {
    ctx.save();
    ctx.beginPath();
    ctx.rect(left, top, right - left, bottom - top);
    ctx.clip();
  }

  function drawBackground(ctx, data, bounds) {
    if (!prefs.background || !data?.points?.length || data.tf <= 0 || bounds.right <= bounds.left || bounds.bottom <= bounds.top) return;
    const { x, left, right, top, bottom } = bounds;
    const step = data.tf * 60000;
    clip(ctx, bounds);
    ctx.globalAlpha = 0.13;
    for (const point of data.points) {
      if (point.prediction !== 1 && point.prediction !== -1) continue;
      const center = x(point.s);
      if (!Number.isFinite(center)) continue;
      const prior = x(point.s - step), next = x(point.s + step);
      const span = Number.isFinite(prior) ? center - prior : Number.isFinite(next) ? next - center : 0;
      if (span <= 0) continue;
      const start = Math.max(left, center - span / 2), end = Math.min(right, center + span / 2);
      if (end <= start) continue;
      ctx.fillStyle = point.prediction === 1 ? prefs.background_up : prefs.background_down;
      ctx.fillRect(start, top, end - start + 0.25, bottom - top);
    }
    ctx.restore();
  }

  function draw(ctx, data, bounds) {
    if (!data?.points?.length || data.tf <= 0 || bounds.right <= bounds.left || bounds.bottom <= bounds.top) return;
    const { x, y } = bounds;
    const step = data.tf * 60000;
    const paths = new Map();
    let previous = null;
    for (const point of data.points) {
      const horizontal = x(point.s);
      if (!Number.isFinite(horizontal)) {
        previous = null;
        continue;
      }
      const fast = Number.isFinite(point.fast) ? y(point.fast) : null;
      const slow = Number.isFinite(point.slow) ? y(point.slow) : null;
      if (previous && point.s - previous.s === step) {
        for (const [key, value, color] of [['slow', slow, prefs.line_reference], ['fast', fast, hue(point.side)]]) {
          if (!Number.isFinite(value) || !Number.isFinite(previous[key])) continue;
          const groupKey = `${key}-${color}`;
          if (!paths.has(groupKey)) paths.set(groupKey, { key, color, segments: [] });
          paths.get(groupKey).segments.push([previous.horizontal, previous[key], horizontal, value]);
        }
      }
      previous = { s: point.s, horizontal, fast, slow };
    }
    clip(ctx, bounds);
    ctx.lineCap = 'round';
    for (const key of ['slow', 'fast']) {
      ctx.lineWidth = key === 'fast' ? 2 : 1.3;
      for (const path of paths.values()) {
        if (path.key !== key) continue;
        ctx.beginPath();
        for (const [fromX, fromY, toX, toY] of path.segments) {
          ctx.moveTo(fromX, fromY);
          ctx.lineTo(toX, toY);
        }
        ctx.strokeStyle = path.color;
        ctx.stroke();
      }
    }
    ctx.restore();
  }

  window.smartMoneyKnnNavigator = { render, draw, drawBackground, settings };
  document.dispatchEvent(new Event('smartmoney-knn-navigator-ready'));
})();

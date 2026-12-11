(() => {
  'use strict';

  const panels = new WeakMap();
  const pointNames = ['X', 'A', 'B', 'C', 'D'];
  const patternNames = { gartley: '가틀리', bat: '박쥐', butterfly: '나비', crab: '크랩' };
  const outcomes = {
    pending: '결과 관찰 중', reversed: '반전 도달', failed: '반대 방향 먼저 도달',
    expired: '관찰 시간 종료', ambiguous: '도달 순서 미확인', unobserved: '결과 자료 부족'
  };
  const colors = { 1: '#66e6cf', '-1': '#ff9eb6' };
  const percent = new Intl.NumberFormat('ko-KR', { style: 'percent', maximumFractionDigits: 1 });
  const decimal = new Intl.NumberFormat('ko-KR', { minimumFractionDigits: 3, maximumFractionDigits: 3 });
  const clock = new Intl.DateTimeFormat('ko-KR', {
    timeZone: 'Asia/Seoul', month: '2-digit', day: '2-digit', hourCycle: 'h23',
    hour: '2-digit', minute: '2-digit'
  });

  function mount(panel) {
    if (!document.getElementById('harmonicDetectorStyles')) {
      const style = document.createElement('style');
      style.id = 'harmonicDetectorStyles';
      style.textContent = `
        #harmonicDetectorPanel {
          min-width:0; border-bottom:1px solid var(--border,#30333a); padding:10px 12px;
          background:var(--panel,#181a1e); font-variant-numeric:tabular-nums;
        }
        #harmonicDetectorPanel[hidden], #harmonicDetectorPanel [hidden],
        #chart.full #harmonicDetectorPanel { display:none; }
        .harmonic-detector-head, .harmonic-detector-candidate {
          display:flex; justify-content:space-between; align-items:baseline; flex-wrap:wrap; gap:2px 10px;
        }
        #harmonicDetectorHeading { margin:0; font-size:13px; }
        .harmonic-detector-status, .harmonic-detector-details { color:var(--mut,#a2a8b3); font-size:11px; }
        .harmonic-detector-candidate { margin:5px 0 0; font-size:12px; }
        .harmonic-detector-candidate[data-side="1"] b { color:#66e6cf; }
        .harmonic-detector-candidate[data-side="-1"] b { color:#ff9eb6; }
        .harmonic-detector-details { margin:3px 0 0; overflow-wrap:anywhere; }
        .harmonic-detector-forming { color:#ffd479; white-space:pre-line; }
        .harmonic-detector-observation {
          display:flex; justify-content:space-between; align-items:center; gap:6px 8px;
        }
        .harmonic-detector-jump {
          min-height:40px; flex-shrink:0; margin:2px 0; padding:0 9px;
          border:1px solid var(--border,#30333a); border-radius:6px;
          background:transparent; color:var(--fg,#f0f2f4); font-size:11px;
        }
      `;
      document.head.append(style);
    }
    panel.setAttribute('aria-labelledby', 'harmonicDetectorHeading');
    panel.innerHTML = `
      <div class="harmonic-detector-head">
        <h2 id="harmonicDetectorHeading">AI 하모닉 패턴</h2>
        <span class="harmonic-detector-status" role="status"></span>
      </div>
      <p class="harmonic-detector-details harmonic-detector-forming" hidden></p>
      <p class="harmonic-detector-candidate" hidden><b></b><span></span></p>
      <div class="harmonic-detector-observation" hidden>
        <p class="harmonic-detector-details harmonic-detector-confirmed"></p>
        <button class="harmonic-detector-jump" type="button" hidden>패턴 보기</button>
      </div>
      <p class="harmonic-detector-details harmonic-detector-validation" hidden></p>
    `;
    const view = {
      data: undefined,
      shown: undefined,
      showingOnChart: false,
      status: panel.querySelector('.harmonic-detector-status'),
      candidate: panel.querySelector('.harmonic-detector-candidate'),
      observation: panel.querySelector('.harmonic-detector-observation'),
      confirmed: panel.querySelector('.harmonic-detector-confirmed'),
      jump: panel.querySelector('.harmonic-detector-jump'),
      validation: panel.querySelector('.harmonic-detector-validation'),
      forming: panel.querySelector('.harmonic-detector-forming')
    };
    view.jump.addEventListener('click', () => {
      if (!view.shown || view.showingOnChart) return;
      panel.dispatchEvent(new CustomEvent('smartmoney-harmonic-jump', {
        bubbles: true,
        detail: { start: view.shown.points[0].s, end: view.shown.points[4].s, tf: view.data.tf }
      }));
    });
    panels.set(panel, view);
    return view;
  }

  function validPattern(pattern) {
    return pattern && Object.hasOwn(patternNames, pattern.type)
      && (pattern.side === 1 || pattern.side === -1)
      && Number.isFinite(pattern.score) && pattern.score >= 0 && pattern.score <= 1
      && Array.isArray(pattern.points) && pattern.points.length === pointNames.length
      && pattern.points.every((point, i) => point?.label === pointNames[i]
        && Number.isFinite(point.price) && Number.isFinite(point.s)
        && (i === 0 || point.s > pattern.points[i - 1].s))
      && Number.isFinite(pattern.confirmed_s) && pattern.confirmed_s >= pattern.points[4].s;
  }

  const price = new Intl.NumberFormat('ko-KR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const formingNames = ['X', 'A', 'B', 'C'];

  function validForming(item) {
    return item && Object.hasOwn(patternNames, item.type) && (item.side === 1 || item.side === -1)
      && Array.isArray(item.prz) && item.prz.length === 2 && item.prz.every(Number.isFinite)
      && Array.isArray(item.points) && item.points.length === formingNames.length
      && item.points.every((point, i) => point?.label === formingNames[i]
        && Number.isFinite(point.price) && Number.isFinite(point.s)
        && (i === 0 || point.s > item.points[i - 1].s));
  }

  function formingPatterns(data) {
    return Array.isArray(data?.forming) ? data.forming.filter(validForming) : [];
  }

  function waitText(item) {
    if (!item.touched) return 'D 구간 접근 중';
    if (Number.isInteger(item.d_wait) && item.d_wait > 0) return `D 확정 대기 · ${item.d_wait}봉 남음`;
    return 'D 확정 계산 중';
  }

  function formingText(item) {
    const direction = item.side === 1 ? '상승 반전' : '하락 반전';
    const zone = `${price.format(item.prz[0])}~${price.format(item.prz[1])}`;
    const wait = item.touched && Number.isInteger(item.d_wait) && item.d_wait > 0
      ? ` · 지금 D 구간 안 · 고점·저점 뒤 ${item.radius}봉 중 ${item.d_wait}봉 남음` : item.touched ? ' · 지금 D 구간 안' : '';
    return `형성 중 · ${patternNames[item.type]} ${direction} · D 예상 ${zone}${wait}`;
  }

  function scoredPatterns(data) {
    return Array.isArray(data?.patterns) ? data.patterns.filter(validPattern) : [];
  }

  function newestScored(patterns) {
    return patterns.reduce((latest, pattern) => !latest || pattern.confirmed_s > latest.confirmed_s
      || (pattern.confirmed_s === latest.confirmed_s && pattern.score > latest.score) ? pattern : latest, null);
  }

  function setText(node, value) {
    if (node.textContent !== value) node.textContent = value;
  }

  function showCandidate(view, pattern, showingOnChart) {
    if (view.shown === pattern && view.showingOnChart === showingOnChart) return;
    view.shown = pattern;
    view.showingOnChart = showingOnChart;
    view.candidate.hidden = view.observation.hidden = !pattern;
    view.jump.hidden = !pattern || showingOnChart;
    if (!pattern) return;

    const direction = pattern.side === 1 ? '상승 반전' : '하락 반전';
    view.candidate.dataset.side = String(pattern.side);
    setText(view.candidate.firstElementChild, `${patternNames[pattern.type]} · ${direction}`);
    setText(view.candidate.lastElementChild, `모델 점수 ${percent.format(pattern.score)}`);
    const description = [showingOnChart ? '차트 표시 후보' : '최근 평가 후보'];
    if (Number.isInteger(view.data?.tf) && view.data.tf > 0) {
      description.push(`확정 ${clock.format(pattern.confirmed_s + view.data.tf * 60000)} KST`);
    }
    if (Number.isInteger(pattern.samples) && pattern.samples > 0) description.push(`학습 ${pattern.samples}건`);
    if (Object.hasOwn(outcomes, pattern.outcome)) description.push(outcomes[pattern.outcome]);
    setText(view.confirmed, description.join(' · '));
  }

  function render(panel, data, enabled) {
    if (!panel) return;
    panel.hidden = !enabled;
    if (!enabled) return;

    const view = panels.get(panel) || mount(panel);
    if (view.data === data) return;
    view.data = data;
    view.scored = scoredPatterns(data);
    view.latest = newestScored(view.scored);
    view.shown = undefined;
    let ready = '확정봉 패턴 대기';
    if (view.scored.length) ready = '확정봉 연구';
    else if (data?.scored > 0) ready = '모델 기준 통과 대기';
    else if (data?.candidates > 0) ready = '후보 모델 평가 대기';
    const status = {
      ready,
      warming: data?.min_samples ? `학습 표본 ${data.samples ?? 0}/${data.min_samples}건` : '학습 표본 수집 중',
      gap: '최신 확정봉 누락',
      unavailable: '데이터 연결 대기'
    };
    setText(view.status, status[data?.status] || '확정봉 데이터 확인 중');
    showCandidate(view, view.latest, false);
    const forming = formingPatterns(data);
    view.forming.hidden = !forming.length;
    setText(view.forming, forming.map(formingText).join('\n'));

    const validation = data?.validation;
    const showValidation = validation?.count > 0 && Number.isFinite(validation.model_brier)
      && Number.isFinite(validation.baseline_brier);
    const details = [];
    if (Number.isInteger(data?.horizon) && data.horizon > 0) {
      details.push(`확정 뒤 ${data.horizon}봉 · ±1 ATR 중 먼저 닿은 방향으로 학습`);
    }
    if (showValidation) {
      details.push(`시간순 검증 ${validation.count}건 · 예측오차 ${decimal.format(validation.model_brier)} / 기준 ${decimal.format(validation.baseline_brier)}`);
    }
    view.validation.hidden = !details.length;
    setText(view.validation, details.join(' · '));
  }

  function visiblePattern(patterns, bounds) {
    let chosen = null;
    for (const pattern of patterns) {
      const end = pattern.points[4];
      const dx = bounds.x(end.s), dy = bounds.y(end.price);
      if (!Number.isFinite(dx) || !Number.isFinite(dy) || dx < bounds.left || dx > bounds.right
          || dy < bounds.top || dy > bounds.bottom) continue;
      if (chosen && (chosen.score > pattern.score
          || (chosen.score === pattern.score && chosen.confirmed_s >= pattern.confirmed_s))) continue;
      chosen = pattern;
    }
    return chosen;
  }

  function path(ctx, points) {
    ctx.beginPath();
    let previous = null;
    for (const point of points) {
      if (point) {
        if (previous) ctx.lineTo(point.x, point.y);
        else ctx.moveTo(point.x, point.y);
      }
      previous = point;
    }
  }

  function drawForming(ctx, data, bounds) {
    const { x, y, left, top, right, bottom } = bounds;
    for (const item of formingPatterns(data)) {
      const ink = colors[item.side];
      const points = item.points.map(({ label, s, price: p }) => {
        const px = x(s), py = y(p);
        return Number.isFinite(px) && Number.isFinite(py) ? { label, x: px, y: py } : null;
      });
      const c = points[3];
      const zoneTop = y(Math.max(...item.prz)), zoneBottom = y(Math.min(...item.prz));
      if (!c || !Number.isFinite(zoneTop) || !Number.isFinite(zoneBottom)) continue;

      ctx.save();
      ctx.beginPath();
      ctx.rect(left, top, right - left, bottom - top);
      ctx.clip();
      ctx.lineJoin = ctx.lineCap = 'round';
      ctx.setLineDash([5, 4]);
      path(ctx, points);
      ctx.strokeStyle = ink;
      ctx.globalAlpha = 0.85;
      ctx.lineWidth = 1.5;
      ctx.stroke();

      // D 예상 구간 (PRZ): C부터 오른쪽 끝까지
      const zoneLeft = Math.max(left, c.x);
      const zoneMid = (zoneTop + zoneBottom) / 2;
      ctx.globalAlpha = 0.16;
      ctx.fillStyle = ink;
      ctx.fillRect(zoneLeft, zoneTop, right - zoneLeft, Math.max(2, zoneBottom - zoneTop));
      ctx.globalAlpha = 0.6;
      ctx.beginPath();
      ctx.moveTo(c.x, c.y);
      ctx.lineTo(Math.min(right - 4, c.x + Math.max(30, (right - c.x) * 0.5)), zoneMid);
      ctx.stroke();
      ctx.setLineDash([]);

      ctx.globalAlpha = 1;
      ctx.font = '700 10px system-ui';
      ctx.textBaseline = 'middle';
      ctx.lineWidth = 3;
      ctx.strokeStyle = '#0e151d';
      ctx.fillStyle = ink;
      ctx.textAlign = 'center';
      for (let i = 0; i < points.length; i++) {
        const point = points[i];
        if (!point || point.x < left || point.x > right || point.y < top || point.y > bottom) continue;
        ctx.beginPath();
        ctx.arc(point.x, point.y, 2.2, 0, 2 * Math.PI);
        ctx.fill();
        const lower = item.points[i].price < item.points[i === 0 ? 1 : i - 1].price;
        const ty = Math.max(top + 7, Math.min(bottom - 7, point.y + (lower ? 11 : -11)));
        ctx.strokeText(point.label, point.x, ty);
        ctx.fillText(point.label, point.x, ty);
      }
      const label = `D? ${patternNames[item.type]} 형성 중 · ${waitText(item)}`;
      const ly = Math.max(top + 7, Math.min(bottom - 7, item.side === 1 ? zoneBottom + 9 : zoneTop - 9));
      ctx.textAlign = 'right';
      ctx.strokeText(label, right - 4, ly);
      ctx.fillText(label, right - 4, ly);
      ctx.restore();
    }
  }

  function draw(ctx, data, bounds) {
    if (!data || bounds.right <= bounds.left || bounds.bottom <= bounds.top) return;
    drawForming(ctx, data, bounds);
    const view = bounds.panel && panels.get(bounds.panel);
    const hasView = view && view.data === data;
    const chosen = visiblePattern(hasView ? view.scored : scoredPatterns(data), bounds);
    if (hasView) showCandidate(view, chosen || view.latest, Boolean(chosen));
    if (!chosen) return;

    const { x, y, left, top, right, bottom } = bounds;
    const ink = colors[chosen.side];
    const points = chosen.points.map(({ label, s, price }) => {
      const px = x(s), py = y(price);
      return Number.isFinite(px) && Number.isFinite(py) ? { label, x: px, y: py } : null;
    });

    ctx.save();
    ctx.beginPath();
    ctx.rect(left, top, right - left, bottom - top);
    ctx.clip();
    ctx.fillStyle = ink;
    ctx.globalAlpha = 0.1;
    for (const wing of [points.slice(0, 3), points.slice(2)]) {
      if (wing.every(Boolean)) {
        path(ctx, wing);
        ctx.closePath();
        ctx.fill();
      }
    }
    ctx.globalAlpha = 1;
    ctx.lineJoin = ctx.lineCap = 'round';
    path(ctx, points);
    ctx.strokeStyle = '#0e151d';
    ctx.lineWidth = 3.7;
    ctx.stroke();
    ctx.strokeStyle = ink;
    ctx.lineWidth = 1.8;
    ctx.stroke();

    ctx.font = '700 10px system-ui';
    ctx.textAlign = 'center';
    ctx.textBaseline = 'middle';
    const labels = [];
    for (let i = points.length - 1; i >= 0; i--) {
      const point = points[i];
      if (!point || point.x < left || point.x > right || point.y < top || point.y > bottom) continue;
      ctx.fillStyle = ink;
      ctx.beginPath();
      ctx.arc(point.x, point.y, i === 4 ? 3.2 : 2.2, 0, 2 * Math.PI);
      ctx.fill();

      const lower = chosen.points[i].price < chosen.points[i === 0 ? 1 : i - 1].price;
      const tx = Math.max(left + 7, Math.min(right - 7, point.x));
      const ty = Math.max(top + 7, Math.min(bottom - 7, point.y + (lower ? 11 : -11)));
      if (labels.some(label => Math.abs(label.x - tx) < 12 && Math.abs(label.y - ty) < 10)) continue;
      labels.push({ x: tx, y: ty });
      ctx.lineWidth = 3;
      ctx.strokeStyle = '#0e151d';
      ctx.strokeText(point.label, tx, ty);
      ctx.fillText(point.label, tx, ty);
    }
    ctx.restore();
  }

  window.smartMoneyHarmonic = { render, draw };
  document.dispatchEvent(new Event('smartmoney-harmonic-ready'));
})();

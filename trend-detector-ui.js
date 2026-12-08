(() => {
  'use strict';

  const views = new WeakMap();
  const historyLimit = 36;
  const scoreNames = { up: '상승', neutral: '중립', down: '하락' };
  const directions = { 1: 'up', 0: 'neutral', '-1': 'down' };
  const clock = new Intl.DateTimeFormat('ko-KR', {
    timeZone: 'Asia/Seoul', hourCycle: 'h23', hour: '2-digit', minute: '2-digit'
  });
  const percent = new Intl.NumberFormat('ko-KR', {
    style: 'percent', maximumFractionDigits: 1
  });

  function mount(panel) {
    if (!document.getElementById('trendDetectorStyles')) {
      const style = document.createElement('style');
      style.id = 'trendDetectorStyles';
      style.textContent = `
        #trendDetectorPanel {
          min-width:0; padding:10px 12px; border-bottom:1px solid var(--border,#30333a);
          background:var(--panel,#181a1e); font-variant-numeric:tabular-nums;
        }
        #trendDetectorPanel [hidden] { display:none; }
        #chart.full #trendDetectorPanel { display:none; }
        #trendDetectorPanel [data-direction=up] { --trend-color:var(--green,#55d9bc); }
        #trendDetectorPanel [data-direction=neutral] { --trend-color:var(--mut,#a2a8b3); }
        #trendDetectorPanel [data-direction=down] { --trend-color:var(--red,#ff7886); }
        .trend-detector-head, .trend-detector-scores > div {
          display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:4px 8px;
        }
        #trendDetectorHeading { margin:0; font-size:13px; }
        .trend-detector-verdict { font-size:12px; font-weight:750; color:var(--trend-color,var(--mut)); }
        .trend-detector-meta { margin:2px 0 8px; font-size:11px; color:var(--mut,#a2a8b3); }
        .trend-detector-scores {
          display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); gap:12px; margin:0 0 8px;
        }
        .trend-detector-scores > div { position:relative; padding-bottom:7px; font-size:11px; }
        .trend-detector-scores dt { color:var(--trend-color,var(--mut)); }
        .trend-detector-scores dd { margin:0; color:var(--fg,#f0f2f4); }
        .trend-detector-meter {
          display:block; position:absolute; inset:auto 0 0; height:3px; overflow:hidden;
          border-radius:3px; background:var(--border,#30333a);
        }
        .trend-detector-meter span {
          display:block; height:100%; width:var(--trend-score,0%); background:var(--trend-color);
        }
        .trend-detector-history { position:relative; display:flex; gap:2px; height:24px; }
        .trend-detector-history::before {
          position:absolute; content:""; left:0; right:0; top:50%; height:1px;
          background:var(--border,#30333a);
        }
        .trend-detector-bar { flex:1 1 0; position:relative; min-width:0; }
        .trend-detector-bar[data-direction]::before {
          position:absolute; content:""; left:0; right:0; height:var(--trend-size,2px);
          border-radius:1px; background:var(--trend-color); opacity:.84;
        }
        .trend-detector-bar[data-direction=up]::before { bottom:50%; }
        .trend-detector-bar[data-direction=neutral]::before { bottom:calc(50% - 1px); }
        .trend-detector-bar[data-direction=down]::before { top:50%; }
      `;
      document.head.append(style);
    }
    panel.setAttribute('aria-labelledby', 'trendDetectorHeading');
    panel.innerHTML = `
      <div class="trend-detector-head">
        <h2 id="trendDetectorHeading">AI 추세 감지기</h2>
        <span class="trend-detector-verdict" role="status"></span>
      </div>
      <p class="trend-detector-meta"></p>
      <dl class="trend-detector-scores" aria-label="방향별 모델 점수" hidden>
        ${Object.entries(scoreNames).map(([key, name]) => `
          <div data-direction="${key}">
            <dt>${name}</dt>
            <dd><span class="trend-detector-value"></span><span class="trend-detector-meter" aria-hidden="true"><span></span></span></dd>
          </div>
        `).join('')}
      </dl>
      <div class="trend-detector-history" role="img" aria-label="최근 확정봉의 추세 판정 흐름" hidden></div>
    `;
    const view = {
      verdict: panel.querySelector('.trend-detector-verdict'),
      meta: panel.querySelector('.trend-detector-meta'),
      scores: panel.querySelector('.trend-detector-scores'),
      history: panel.querySelector('.trend-detector-history'),
      last: undefined
    };
    views.set(panel, view);
    return view;
  }

  function validScores(scores) {
    return scores && Object.keys(scoreNames).every(key =>
      Number.isFinite(scores[key]) && scores[key] >= 0 && scores[key] <= 1);
  }

  function updateHistory(node, points, timeframe) {
    const step = timeframe * 60000;
    const valid = Array.isArray(points) && step > 0
      ? points.filter(point => Number.isFinite(point.s) && Object.hasOwn(directions, point.side) && validScores(point.scores))
      : [];
    node.hidden = !valid.length;
    if (!valid.length) {
      node.replaceChildren();
      return;
    }
    const pointsByTime = new Map(valid.map(point => [point.s, point]));
    const last = Math.max(...pointsByTime.keys());
    const first = Math.max(Math.min(...pointsByTime.keys()), last - (historyLimit - 1) * step);
    const bars = document.createDocumentFragment();
    for (let stamp = last - Math.floor((last - first) / step) * step; stamp <= last; stamp += step) {
      const bar = document.createElement('span');
      bar.className = 'trend-detector-bar';
      const point = pointsByTime.get(stamp);
      if (point) {
        const direction = directions[point.side];
        bar.dataset.direction = direction;
        const strength = Math.abs(point.scores.up - point.scores.down);
        bar.style.setProperty('--trend-size', `${direction === 'neutral' ? 2 : 2 + strength * 9}px`);
        bar.title = `${clock.format(stamp + step)} KST · ${scoreNames[direction]}`;
      }
      bars.append(bar);
    }
    node.replaceChildren(bars);
  }

  function render(panel, data, enabled) {
    if (!panel) return;
    panel.hidden = !enabled;
    if (!enabled) return;
    const view = views.get(panel) || mount(panel);
    if (view.last === data) return;
    view.last = data;

    const direction = directions[data?.side];
    const ready = data?.status === 'ready' && direction && validScores(data.scores);
    view.verdict.dataset.direction = ready ? direction : 'neutral';
    view.verdict.textContent = ready ? scoreNames[direction] : '대기';
    view.scores.hidden = !ready;

    if (ready) {
      const meta = [];
      if (Number.isInteger(data.horizon) && data.horizon > 0) meta.push(`다음 ${data.horizon}봉 방향 점수`);
      if (Number.isFinite(data.s) && Number.isInteger(data.tf)) meta.push(`확정 ${clock.format(data.s + data.tf * 60000)} KST`);
      view.meta.textContent = meta.join(' · ');
      for (const tile of view.scores.children) {
        const score = data.scores[tile.dataset.direction];
        tile.querySelector('.trend-detector-value').textContent = percent.format(score);
        tile.style.setProperty('--trend-score', `${score * 100}%`);
      }
    } else {
      const pending = {
        warming: data?.samples != null && data?.min_samples != null
          ? `학습 표본 수집 중 · ${data.samples}/${data.min_samples}건` : '학습 표본 수집 중',
        gap: '확정봉이 누락되어 자료 수신 대기 중',
        unavailable: '추세 감지 자료를 불러오지 못했습니다'
      };
      view.meta.textContent = data?.reason || pending[data?.status] || '확정봉 데이터 확인 중';
    }
    updateHistory(view.history, data?.points, data?.tf);
  }

  window.smartMoneyTrendDetector = { render };
  document.dispatchEvent(new Event('smartmoney-trend-detector-ready'));
})();

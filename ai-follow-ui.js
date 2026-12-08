(() => {
  'use strict';

  const clock = new Intl.DateTimeFormat('ko-KR', {
    timeZone: 'Asia/Seoul', hourCycle: 'h23', hour: '2-digit', minute: '2-digit'
  });
  const percent = new Intl.NumberFormat('ko-KR', { style: 'percent', maximumFractionDigits: 1 });
  const sideText = side => side === 1 ? 'LONG' : side === -1 ? 'SHORT' : '대기';

  function render(panel, data, enabled) {
    panel.hidden = !enabled;
    if (!enabled) return;
    const verdict = panel.querySelector('[role=status]');
    const side = data?.status === 'ready' ? data.side : 0;
    verdict.textContent = sideText(side);
    verdict.classList.toggle('pos', side === 1);
    verdict.classList.toggle('neg', side === -1);
    const detail = [];
    if (data?.status === 'ready') {
      detail.push(data.trend === 1 ? '상승 추세' : data.trend === -1 ? '하락 추세' : '추세 대기');
      if (data.trend) detail.push(data.model_side === data.trend ? 'AI 방향 일치' : 'AI 방향 확인 대기');
      if (side) detail.push('모델 점수 ' + percent.format(data.scores[side === 1 ? 'up' : 'down']));
      if (Number.isFinite(data.s)) detail.push(clock.format(data.s + data.tf * 60000) + ' KST 확정');
    } else {
      const reason = { gap: '최신 확정봉 수신 대기', warming: '모델 학습 표본 수집 중',
        unavailable: '지표 데이터 연결 대기' };
      detail.push(data?.reason || reason[data?.status] || '확정봉 확인 중');
    }
    panel.querySelector('small').textContent = detail.join(' · ');
  }

  function draw(ctx, data, { x, y, left, right, top, bottom }) {
    if (!data?.signals?.length) return;
    const visible = data.signals.map(signal => ({ ...signal, x: x(signal.s), y: y(signal.price) }))
      .filter(point => Number.isFinite(point.x) && Number.isFinite(point.y)
        && point.x >= left && point.x <= right && point.y >= top && point.y <= bottom);
    ctx.save();
    ctx.beginPath();
    ctx.rect(left, top, right - left, bottom - top);
    ctx.clip();
    ctx.font = 'bold 10px system-ui';
    ctx.textAlign = 'center';
    ctx.textBaseline = 'middle';
    let nextLeft = right;
    for (const point of visible.reverse()) {
      const text = sideText(point.side), width = ctx.measureText(text).width + 12;
      if (width > right - left) continue;
      const center = Math.max(left + width / 2, Math.min(right - width / 2, point.x));
      if (center + width / 2 > nextLeft) continue;
      const height = 16, preferred = point.y + (point.side === 1 ? 15 : -15);
      const labelY = Math.max(top + height / 2, Math.min(bottom - height / 2, preferred));
      ctx.fillStyle = point.side === 1 ? '#70e1bd' : '#ff96a8';
      ctx.fillRect(center - width / 2, labelY - height / 2, width, height);
      ctx.fillStyle = '#0e1a23';
      ctx.fillText(text, center, labelY);
      nextLeft = center - width / 2 - 4;
    }
    ctx.restore();
  }

  window.smartMoneyAiFollow = { render, draw };
  document.dispatchEvent(new Event('smartmoney-ai-follow-ready'));
})();

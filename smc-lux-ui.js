// Chart layer for the SMC structure study (port of 'Smart Money Concepts [LuxAlgo]', CC BY-NC-SA 4.0, non-commercial).
(() => {
  'use strict';

  const GREEN = '#22b8a0', RED = '#f0566a', GRAY = '#8b93a1';
  const blockFill = { 'swing:1': 'rgba(49,121,245,.26)', 'swing:-1': 'rgba(214,64,78,.26)',
    'internal:1': 'rgba(49,121,245,.13)', 'internal:-1': 'rgba(247,124,128,.13)' };
  const number = new Intl.NumberFormat('ko-KR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const trendText = bias => bias === 1 ? '상승 ▲' : bias === -1 ? '하락 ▼' : '판단 전';
  const trendClass = bias => bias === 1 ? 'pos' : bias === -1 ? 'neg' : '';

  // Off by default, as in the indicator's settings.
  const OPTIONS = [['zones', 'Premium/Discount 구역'], ['levels', '전일·전주·전월 고저'], ['swings', 'HH/HL/LH/LL'], ['candles', '추세 캔들 색']];
  const option = key => { try { return localStorage.getItem('smcLuxOpt:' + key) === '1'; } catch { return false; } };
  const pct = value => (value >= 0 ? '+' : '') + value.toFixed(2) + '%';
  const ROE = 50;

  function mount(panel) {
    if (panel.dataset.ready) return;
    panel.dataset.ready = '1';
    if (!document.getElementById('smcLuxStyles')) {
      const style = document.createElement('style');
      style.id = 'smcLuxStyles';
      style.textContent = `
        #smcLuxPanel { padding:10px 12px; border-bottom:1px solid var(--border,#30333a); background:var(--panel,#181a1e); font-size:12px; }
        #smcLuxPanel[hidden], #chart.full #smcLuxPanel { display:none; }
        #smcLuxPanel h2 { margin:0 0 6px; font-size:13px; display:flex; justify-content:space-between; gap:8px; }
        #smcLuxPanel h2 small { font-weight:400; }
        #smcLuxPanel dl { display:grid; grid-template-columns:auto 1fr; gap:3px 12px; margin:0; }
        #smcLuxPanel dt { color:var(--mut,#a2a8b3); }
        #smcLuxPanel dd { margin:0; }
        #smcLuxPanel p { margin:6px 0 0; line-height:1.45; }
        #smcLuxPanel .warn { color:#ffb454; }
        #smcLuxPanel ul { list-style:none; margin:6px 0 0; padding:0; display:grid; gap:2px; }
        #smcLuxPanel li small { color:var(--mut,#a2a8b3); }
        #smcLuxPanel .opts { display:flex; flex-wrap:wrap; gap:4px 12px; margin-top:8px; }
        #smcLuxPanel .opts label { display:flex; gap:4px; align-items:center; color:var(--mut,#a2a8b3); }
        #smcLuxPanel .pos { color:${GREEN}; } #smcLuxPanel .neg { color:${RED}; }
        #smcLuxPanel .tone1 { color:${GREEN}; } #smcLuxPanel .tone-1 { color:${RED}; } #smcLuxPanel .tone2 { color:#ffb454; }
      `;
      document.head.append(style);
    }
    panel.addEventListener('change', event => {
      const key = event.target.dataset?.opt;
      if (!key) return;
      try { localStorage.setItem('smcLuxOpt:' + key, event.target.checked ? '1' : '0'); } catch {}
      document.getElementById('smcLux')?.dispatchEvent(new Event('change'));
    });
    panel.innerHTML = `<h2>SMC 구조 (LuxAlgo 한글판) <small role="status"></small></h2>
      <dl><dt>Swing 추세</dt><dd data-k="swing"></dd><dt>Internal 추세</dt><dd data-k="internal"></dd>
      <dt>① 15분 추세</dt><dd data-k="h15"></dd><dt>② 1시간 추세</dt><dd data-k="h60"></dd>
      <dt>가격 위치</dt><dd data-k="zone"></dd><dt>지금 구역</dt><dd data-k="area"></dd>
      <dt>최근 신호</dt><dd data-k="trade"></dd><dt>성적</dt><dd data-k="score"></dd></dl>
      <p data-k="tip"></p><p class="warn" data-k="warn" hidden></p>
      <p data-k="checkHead" hidden></p><ul data-k="check" hidden></ul>
      <div class="opts">${OPTIONS.map(([key, label]) => `<label><input type="checkbox" data-opt="${key}"${option(key) ? ' checked' : ''}>${label}</label>`).join('')}</div>
      <p><small>참고용 · 수익이 검증된 규칙이 아닙니다 · 계산 원작 © LuxAlgo (CC BY-NC-SA 4.0)</small></p>`;
  }

  function render(panel, data, enabled) {
    panel.hidden = !enabled;
    if (!enabled) return;
    mount(panel);
    const cell = key => panel.querySelector(`[data-k="${key}"]`);
    const status = panel.querySelector('[role=status]');
    const ready = data?.status === 'ready';
    panel.querySelector('dl').hidden = !ready;
    cell('tip').hidden = !ready;
    cell('warn').hidden = true;
    if (!ready) {
      status.textContent = data?.reason || '확정봉 확인 중';
      return;
    }
    status.textContent = '확정봉 기준';
    for (const key of ['swing', 'internal']) {
      cell(key).textContent = trendText(data.trend[key]);
      cell(key).className = trendClass(data.trend[key]);
    }
    const guide = data.guide, zone = { premium: 'Premium (비싼 쪽)', discount: 'Discount (싼 쪽)', eq: 'EQ (중간)' }[guide.zone];
    cell('zone').textContent = zone ? `${zone} · ${Math.round(guide.position * 100)}%` : '계산 중';
    cell('zone').className = guide.zone === 'premium' ? 'neg' : guide.zone === 'discount' ? 'pos' : '';
    cell('area').textContent = { both: 'Bullish · Bearish 구역 겹침', bull: 'Bullish OB / FVG 안', bear: 'Bearish OB / FVG 안', none: '구역 밖' }[guide.area];
    cell('area').className = guide.area === 'bull' ? 'pos' : guide.area === 'bear' ? 'neg' : '';
    for (const tf of ['15', '60']) {
      const bias = guide.htf?.[tf];
      cell('h' + tf).textContent = bias === undefined ? '데이터 부족' : trendText(bias);
      cell('h' + tf).className = trendClass(bias);
    }
    const trade = guide.trade, last = guide.last_result, stats = guide.stats;
    if (trade) {
      cell('trade').textContent = `${trade.side === 1 ? '롱' : '숏'} 진행 중 · 진입 ${number.format(trade.entry)} · 손절 ${number.format(trade.stop)} · 목표 ${number.format(trade.target)} · 지금 ${pct(trade.pnl)} (ROE ${pct(trade.pnl * ROE)})`;
      cell('trade').className = trade.pnl >= 0 ? 'pos' : 'neg';
    } else if (last) {
      cell('trade').textContent = `${last.side === 1 ? '롱' : '숏'} ${last.hit === 'target' ? '목표 도달' : '손절'} · ${pct(last.pnl)} (ROE ${pct(last.pnl * ROE)}) · 새 신호 대기`;
      cell('trade').className = last.pnl >= 0 ? 'pos' : 'neg';
    } else {
      cell('trade').textContent = '아직 없음'; cell('trade').className = '';
    }
    cell('score').textContent = stats.count
      ? `${stats.count}번 · 익절 ${stats.win} / 손절 ${stats.loss} · 승률 ${Math.round(stats.win / stats.count * 100)}% · 합계 ${pct(stats.sum)} (수수료 ${guide.fee}% 포함)`
      : '아직 끝난 거래 없음';
    cell('score').className = stats.count ? (stats.sum >= 0 ? 'pos' : 'neg') : '';
    const check = guide.checklist;
    cell('checkHead').hidden = cell('check').hidden = !check;
    if (check) {
      cell('checkHead').textContent = `${check.side === 1 ? '롱' : '숏'} 체크리스트 ${check.ok}/5${check.ok === 5 ? ' 🔥' : ''}`;
      cell('checkHead').className = check.ok === 5 ? 'tone2' : '';
      cell('check').innerHTML = '';
      for (const item of check.items) {
        const li = document.createElement('li');
        li.textContent = (item.ok ? '✅ ' : '⬜ ') + item.name + ' ';
        const note = document.createElement('small'); note.textContent = item.note; li.append(note);
        cell('check').append(li);
      }
    }
    cell('tip').textContent = guide.tip;
    cell('tip').className = guide.tone ? 'tone' + guide.tone : '';
    cell('warn').hidden = !guide.warnings.length;
    cell('warn').textContent = guide.warnings.map(text => '⚠️ ' + text).join('\n');
  }

  function draw(ctx, data, { x, y, left, right, top, bottom }) {
    if (data?.status !== 'ready') return;
    const px = stamp => { const value = x(stamp); return Number.isFinite(value) ? value : null; };
    const fromLeft = stamp => { const value = px(stamp); return value === null ? left : Math.max(left, value); };
    const inside = value => Number.isFinite(value) && value >= top && value <= bottom;
    const text = (label, tx, ty, color, align = 'left', baseline = 'middle') => {
      ctx.fillStyle = color; ctx.textAlign = align; ctx.textBaseline = baseline; ctx.fillText(label, tx, ty);
    };
    ctx.save();
    ctx.beginPath();
    ctx.rect(left, top, right - left, bottom - top);
    ctx.clip();
    ctx.font = '10px system-ui';
    ctx.lineWidth = 1;

    if (option('candles') && data.colours?.length > 1) {   // candles painted with the internal trend
      const step = Math.abs((px(data.colours[1][0]) ?? 0) - (px(data.colours[0][0]) ?? 0));
      const width = Math.max(1, step * .7);
      for (const [s, o, h, l, c, bias] of data.colours) {
        const cx = px(s);
        if (cx === null || cx < left - step || cx > right + step) continue;
        ctx.fillStyle = ctx.strokeStyle = bias === 1 ? '#089981' : bias === -1 ? '#f23645' : GRAY;
        ctx.beginPath(); ctx.moveTo(cx, y(h)); ctx.lineTo(cx, y(l)); ctx.stroke();
        const a = y(Math.max(o, c)), b = y(Math.min(o, c));
        ctx.fillRect(cx - width / 2, a, width, Math.max(1, b - a));
      }
    }

    if (option('zones') && data.zones) {               // premium / equilibrium / discount
      const start = fromLeft(data.zones.s);
      for (const [band, color, label] of [[data.zones.premium, RED, 'Premium'], [data.zones.eq, GRAY, 'Equilibrium'], [data.zones.discount, GREEN, 'Discount']]) {
        const a = y(band[1]), b = y(band[0]);
        if (!Number.isFinite(a) || !Number.isFinite(b) || b < top || a > bottom || start >= right) continue;
        ctx.globalAlpha = .12; ctx.fillStyle = color; ctx.fillRect(start, a, right - start, Math.max(1, b - a)); ctx.globalAlpha = 1;
        text(label, right - 4, (a + b) / 2, color, 'right');
      }
    }

    if (option('levels') && data.levels) {             // previous day / week / month high and low
      ctx.setLineDash([2, 3]);
      for (const [key, name] of [['day', '전일'], ['week', '전주'], ['month', '전월']]) {
        const level = data.levels[key];
        if (!level) continue;
        for (const [price, stamp, label] of [[level.high, level.high_s, '고'], [level.low, level.low_s, '저']]) {
          const line = y(price), start = fromLeft(stamp);
          if (!inside(line) || start >= right) continue;
          ctx.strokeStyle = '#7aa2f7'; ctx.globalAlpha = .8;
          ctx.beginPath(); ctx.moveTo(start, line); ctx.lineTo(right, line); ctx.stroke(); ctx.globalAlpha = 1;
          text(name + label + ' ' + number.format(price), right - 4, line - 2, '#7aa2f7', 'right', 'bottom');
        }
      }
      ctx.setLineDash([]);
    }

    const fvgLabels = [];
    for (const gap of data.gaps) {                     // FVG: box, 50% line, label
      const a = y(gap.top), b = y(gap.bottom), start = fromLeft(gap.s), color = gap.bias === 1 ? GREEN : RED;
      if (!Number.isFinite(a) || !Number.isFinite(b) || b < top || a > bottom || start >= right) continue;
      ctx.globalAlpha = .16; ctx.fillStyle = color; ctx.fillRect(start, a, right - start, Math.max(1, b - a));
      ctx.globalAlpha = .7; ctx.strokeStyle = color; ctx.setLineDash([4, 3]);
      ctx.beginPath(); ctx.moveTo(start, y(gap.mid)); ctx.lineTo(right, y(gap.mid)); ctx.stroke(); ctx.setLineDash([]);
      if (b - a >= 9) fvgLabels.push([gap, (a + b) / 2, color]);
      ctx.globalAlpha = 1;
    }

    // Price labels: every box that is tall enough says its range, unless the label would sit on another one.
    const money = value => value.toLocaleString('en-US', { minimumFractionDigits: 1, maximumFractionDigits: 1 });
    const range = (low, high) => money(low) + '–' + money(high);
    const taken = [], room = ty => { if (taken.some(used => Math.abs(used - ty) < 11)) return false; taken.push(ty); return true; };
    for (const block of data.blocks) {                 // order blocks, newest first
      const a = y(block.high), b = y(block.low), start = fromLeft(block.s), key = block.kind + ':' + block.bias;
      if (!Number.isFinite(a) || !Number.isFinite(b) || b < top || a > bottom || start >= right) continue;
      ctx.fillStyle = blockFill[key]; ctx.fillRect(start, a, right - start, Math.max(2, b - a));
      if (block.kind === 'swing') {
        ctx.strokeStyle = block.bias === 1 ? 'rgba(49,121,245,.8)' : 'rgba(214,64,78,.8)';
        ctx.strokeRect(start + .5, a + .5, right - start - 1, Math.max(2, b - a) - 1);
      }
      const ty = Math.max(top + 6, Math.min(bottom - 6, (a + b) / 2));
      if (room(ty)) {
        text((block.kind === 'swing' ? 'Swing OB ' : 'OB ') + (block.bias === 1 ? '▲ ' : '▼ ') + range(block.low, block.high), right - 4, ty,
          block.bias === 1 ? '#8fb6ff' : '#ff9aa2', 'right');
      }
    }

    for (const [gap, ty, color] of fvgLabels) {        // FVG labels after the order blocks, which matter more
      if (room(ty)) { ctx.globalAlpha = .8; text('FVG ' + (gap.bias === 1 ? '▲ ' : '▼ ') + range(gap.bottom, gap.top), right - 4, ty, color, 'right'); ctx.globalAlpha = 1; }
    }

    for (const event of data.events) {                 // BOS / CHoCH
      const a = px(event.from_s), b = px(event.s), level = y(event.price), color = event.side === 1 ? GREEN : RED;
      if (a === null || b === null || !inside(level) || b < left || a > right) continue;
      ctx.strokeStyle = color; ctx.globalAlpha = event.internal ? .7 : 1; ctx.setLineDash(event.internal ? [4, 3] : []);
      ctx.beginPath(); ctx.moveTo(a, level); ctx.lineTo(b, level); ctx.stroke(); ctx.setLineDash([]);
      ctx.font = event.internal ? '9px system-ui' : 'bold 10px system-ui';
      text(event.kind, (a + b) / 2, level + (event.side === 1 ? -2 : 2), color, 'center', event.side === 1 ? 'bottom' : 'top');
      ctx.globalAlpha = 1;
    }
    ctx.font = '9px system-ui';

    for (const equal of data.equals) {                 // EQH / EQL
      const a = px(equal.from_s), b = px(equal.s), ya = y(equal.from_price), yb = y(equal.price), color = equal.side === 1 ? GREEN : RED;
      if (a === null || b === null || !inside(ya) || !inside(yb)) continue;
      ctx.strokeStyle = color; ctx.setLineDash([1, 3]);
      ctx.beginPath(); ctx.moveTo(a, ya); ctx.lineTo(b, yb); ctx.stroke(); ctx.setLineDash([]);
      text(equal.kind, (a + b) / 2, (ya + yb) / 2 + (equal.side === 1 ? 2 : -2), color, 'center', equal.side === 1 ? 'top' : 'bottom');
    }

    for (const [level, color, high] of [[data.high, RED, true], [data.low, GREEN, false]]) {   // strong / weak high and low
      if (!level) continue;
      const line = y(level.price), start = fromLeft(level.s);
      if (!inside(line)) continue;
      ctx.strokeStyle = color; ctx.globalAlpha = .8;
      ctx.beginPath(); ctx.moveTo(start, line); ctx.lineTo(right, line); ctx.stroke(); ctx.globalAlpha = 1;
      text((level.strong ? '강한 ' : '약한 ') + (high ? '고점 ' : '저점 ') + number.format(level.price), right - 4,
        line + (high ? -2 : 2), color, 'right', high ? 'bottom' : 'top');
    }

    if (option('swings')) {                            // HH / HL / LH / LL
      ctx.font = 'bold 10px system-ui';
      for (const swing of data.swings || []) {
        const sx = px(swing.s), sy = y(swing.price), high = swing.side === -1;
        if (sx === null || sx < left || sx > right || !inside(sy)) continue;
        text(swing.tag, sx, sy + (high ? -4 : 4), high ? RED : GREEN, 'center', high ? 'bottom' : 'top');
      }
    }

    ctx.font = 'bold 10px system-ui';
    for (const signal of data.signals) {               // entry arrows
      const sx = px(signal.s), sy = y(signal.entry), color = signal.side === 1 ? GREEN : RED;
      if (sx === null || sx < left || sx > right || !inside(sy)) continue;
      text(signal.side === 1 ? '▲ 롱' : '▼ 숏', sx, sy + (signal.side === 1 ? 16 : -16), color, 'center');
    }
    const last = data.signals.at(-1);
    if (last && px(last.s) !== null) {                 // stop and target of the newest arrow
      ctx.font = '9px system-ui';
      for (const [price, label, color] of [[last.stop, '손절 ', RED], [last.target, '목표 ', GREEN]]) {
        const line = y(price), start = fromLeft(last.s);
        if (!inside(line)) continue;
        ctx.strokeStyle = color; ctx.setLineDash([5, 4]); ctx.globalAlpha = .8;
        ctx.beginPath(); ctx.moveTo(start, line); ctx.lineTo(right, line); ctx.stroke(); ctx.setLineDash([]); ctx.globalAlpha = 1;
        text(label + number.format(price), start + 4, line - 2, color, 'left', 'bottom');
      }
    }
    ctx.restore();
  }

  window.smartMoneySmcLux = { render, draw };
  document.dispatchEvent(new Event('smartmoney-smc-lux-ready'));
})();

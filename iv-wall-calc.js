// IV Wall 계산 로직. 화면(DOM)을 전혀 쓰지 않는 순수 함수만 둔다: 브라우저에서는 window.IVWall, Node 테스트에서는 require 로 쓴다.
(function (root, factory) {
  if (typeof module === 'object' && module.exports) module.exports = factory();
  else root.IVWall = factory();
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';

  // 신뢰구간(%) → 정규분포 z값
  const Z = { 68: 1.0, 80: 1.282, 90: 1.645, 95: 1.96 };
  const BASES = [365, 252];
  const UNITS = ['day', 'hour'];
  const LIMITS = { price: 1e9, vol: 1000, days: 3650 };   // 지나치게 큰 입력을 막는 상한

  // 사용자가 친 글자를 숫자로. 빈칸은 null, 숫자가 아니면 NaN. 천 단위 쉼표와 끝의 % 는 허용한다.
  function parseNumber(text) {
    if (typeof text === 'number') return Number.isFinite(text) ? text : NaN;
    if (text == null) return null;
    const s = String(text).trim().replace(/,/g, '').replace(/%$/, '').trim();
    if (s === '') return null;
    if (!/^[+-]?(\d+\.?\d*|\.\d+)$/.test(s)) return NaN;
    const v = Number(s);
    return Number.isFinite(v) ? v : NaN;
  }

  // name = [이름, 은/는, 을/를, 이/가]
  function check(value, name, max, unit) {
    const [n, eun, eul, i] = name;
    if (value === null || value === undefined) return n + eul + ' 입력하세요.';
    if (typeof value !== 'number' || !Number.isFinite(value)) return n + eun + ' 숫자로 입력하세요.';
    if (value <= 0) return n + eun + ' 0보다 커야 합니다.';
    if (value > max) return n + i + ' 너무 큽니다. ' + formatNumber(max, 0) + unit + ' 이하로 입력하세요.';
    return null;
  }

  // input: { price, vol(%), period, unit:'day'|'hour', confidence:68|80|90|95, basis:365|252, current? } — 숫자 또는 null/NaN
  // 반환: { ok:false, errors:{칸:메시지} } 또는 { ok:true, ...결과 }
  function compute(input) {
    const errors = {};
    const unit = UNITS.includes(input.unit) ? input.unit : 'day';
    const basis = BASES.includes(Number(input.basis)) ? Number(input.basis) : 365;
    const confidence = Z[input.confidence] ? Number(input.confidence) : 68;
    let e;
    if ((e = check(input.price, ['기준 가격', '은', '을', '이'], LIMITS.price, ''))) errors.price = e;
    if ((e = check(input.vol, ['IV/HV', '는', '를', '가'], LIMITS.vol, '%'))) errors.vol = e;
    const maxPeriod = unit === 'hour' ? LIMITS.days * 24 : LIMITS.days;
    if ((e = check(input.period, ['계산 기간', '은', '을', '이'], maxPeriod, unit === 'hour' ? '시간' : '일'))) errors.period = e;
    let current = null;
    if (input.current !== null && input.current !== undefined) {
      if (typeof input.current !== 'number' || !Number.isFinite(input.current)) errors.current = '현재 가격은 숫자로 입력하세요.';
      else if (input.current <= 0) errors.current = '현재 가격은 0보다 커야 합니다.';
      else if (input.current > LIMITS.price) errors.current = '현재 가격이 너무 큽니다.';
      else current = input.current;
    }
    if (errors.price || errors.vol || errors.period) return { ok: false, errors };

    const S = input.price, sigma = input.vol / 100;
    const days = unit === 'hour' ? input.period / 24 : input.period;
    const sigma1 = S * sigma * Math.sqrt(days / basis);        // 1σ 예상 움직임
    const z = Z[confidence], move = z * sigma1;
    const out = {
      ok: true, errors, price: S, vol: input.vol, days, basis, confidence, z,
      sigma1, move,
      upper: S + move, lower: S - move,
      upper68: S + sigma1, lower68: S - sigma1,
      distance: move, distancePct: move / S * 100, sigma1Pct: sigma1 / S * 100,
      lowerBelowZero: S - move <= 0,
      current, position: null,
    };
    if (current !== null) {
      // 현재가가 범위의 어디쯤인지: 0 = 하단 Wall, 0.5 = 기준 가격, 1 = 상단 Wall (범위 밖이면 0 미만·1 초과)
      out.position = (current - out.lower) / (out.upper - out.lower);
      out.currentSigma = (current - S) / sigma1;
      out.currentZone = current > out.upper ? 'above' : current < out.lower ? 'below' : 'inside';
    }
    return out;
  }

  // 범위 바를 그릴 때 쓰는 좌표(0~100%). 선택 구간이 바의 가운데 80%를 차지하고 양옆에 여백을 둔다.
  function barLayout(r) {
    const pad = 0.125, span = (r.upper - r.lower) * (1 + 2 * pad), lo = r.lower - (r.upper - r.lower) * pad;
    const pct = v => (v - lo) / span * 100;
    const lay = { lower: pct(r.lower), upper: pct(r.upper), base: pct(r.price), lower68: pct(r.lower68), upper68: pct(r.upper68), current: null, clipped: null };
    if (r.current !== null && r.current !== undefined) {
      const p = pct(r.current);
      lay.clipped = p < 0 ? 'left' : p > 100 ? 'right' : null;
      lay.current = Math.min(100, Math.max(0, p));
    }
    return lay;
  }

  // 가격 크기에 맞는 소수 자리: 25,431.2 / 1,487.55 / 0.05321
  function priceDecimals(v) {
    const a = Math.abs(v);
    return a >= 10000 ? 1 : a >= 100 ? 2 : a >= 1 ? 3 : 5;
  }

  function formatNumber(v, decimals) {
    if (typeof v !== 'number' || !Number.isFinite(v)) return '—';
    const d = decimals === undefined ? priceDecimals(v) : decimals;
    const fixed = Math.abs(v).toFixed(d), parts = fixed.split('.');
    parts[0] = parts[0].replace(/\B(?=(\d{3})+(?!\d))/g, ',');
    const zero = Number(fixed) === 0;
    return (v < 0 && !zero ? '−' : '') + parts.join('.');
  }

  return { Z, BASES, UNITS, LIMITS, parseNumber, compute, barLayout, formatNumber, priceDecimals };
});

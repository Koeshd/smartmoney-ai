// IV Wall 계산 로직 단위 테스트. 실행: node --test test_iv_wall_calc.js
const test = require('node:test');
const assert = require('node:assert/strict');
const IV = require('./iv-wall-calc.js');

const base = { price: 25000, vol: 20, period: 1, unit: 'day', confidence: 90, basis: 365, current: null };
const near = (a, b, tol) => assert.ok(Math.abs(a - b) <= tol, `${a} != ${b} (±${tol})`);

test('25,000 · IV 20% · 1일 · 365일 · 90%', () => {
  const r = IV.compute(base);
  assert.equal(r.ok, true);
  near(r.sigma1, 261.7, 0.1);          // 약 262
  near(r.upper, 25430.5, 0.5);         // 약 25,431
  near(r.lower, 24569.5, 0.5);         // 약 24,569
  assert.equal(Math.round(r.sigma1), 262);
  assert.equal(Math.round(r.upper), 25431);
  assert.equal(Math.round(r.lower), 24569);
  near(r.distance, 430.5, 0.1);
  near(r.distancePct, 1.722, 0.001);
  near(r.upper68, 25261.7, 0.1);
  assert.equal(r.z, 1.645);
});

test('z값과 대칭', () => {
  for (const [c, z] of [[68, 1], [80, 1.282], [90, 1.645], [95, 1.96]]) {
    const r = IV.compute({ ...base, confidence: c });
    assert.equal(r.z, z);
    near(r.upper - r.price, r.price - r.lower, 1e-9);
    near(r.move, z * r.sigma1, 1e-9);
  }
  const r68 = IV.compute({ ...base, confidence: 68 });
  near(r68.upper, r68.upper68, 1e-9);
});

test('시간 단위와 252거래일', () => {
  const day = IV.compute(base), hours = IV.compute({ ...base, period: 24, unit: 'hour' });
  near(day.sigma1, hours.sigma1, 1e-9);
  const h4 = IV.compute({ ...base, period: 4, unit: 'hour' });
  near(h4.sigma1, 25000 * 0.2 * Math.sqrt(4 / 24 / 365), 1e-9);
  const t = IV.compute({ ...base, basis: 252 });
  near(t.sigma1, 25000 * 0.2 * Math.sqrt(1 / 252), 1e-9);
  assert.ok(t.sigma1 > day.sigma1);
});

test('잘못된 입력은 계산하지 않고 한국어 메시지를 준다', () => {
  for (const [patch, field] of [[{ price: 0 }, 'price'], [{ price: -5 }, 'price'], [{ price: null }, 'price'], [{ price: NaN }, 'price'],
    [{ price: 1e12 }, 'price'], [{ vol: 0 }, 'vol'], [{ vol: -20 }, 'vol'], [{ vol: 5000 }, 'vol'], [{ vol: null }, 'vol'],
    [{ period: 0 }, 'period'], [{ period: 99999 }, 'period'], [{ period: Infinity }, 'period']]) {
    const r = IV.compute({ ...base, ...patch });
    assert.equal(r.ok, false, JSON.stringify(patch));
    assert.match(r.errors[field], /[가-힣]/);
    assert.equal(r.upper, undefined);
  }
  assert.match(IV.compute({ ...base, price: 0 }).errors.price, /0보다 커야/);
  assert.match(IV.compute({ ...base, vol: null }).errors.vol, /입력하세요/);
  // 모르는 선택값은 기본값으로
  const r = IV.compute({ ...base, confidence: 77, basis: 100, unit: 'week' });
  assert.equal(r.confidence, 68); assert.equal(r.basis, 365); assert.equal(r.days, 1);
});

test('현재 가격 마커', () => {
  let r = IV.compute({ ...base, current: 25000 });
  near(r.position, 0.5, 1e-9); assert.equal(r.currentZone, 'inside');
  r = IV.compute({ ...base, current: 26000 });
  assert.equal(r.currentZone, 'above'); assert.ok(r.position > 1);
  assert.equal(IV.barLayout(r).clipped, 'right'); assert.equal(IV.barLayout(r).current, 100);
  r = IV.compute({ ...base, current: 24000 });
  assert.equal(r.currentZone, 'below'); assert.equal(IV.barLayout(r).clipped, 'left');
  // 현재 가격이 잘못돼도 본 계산은 그대로 나온다
  r = IV.compute({ ...base, current: -1 });
  assert.equal(r.ok, true); assert.equal(r.current, null); assert.match(r.errors.current, /0보다/);
  const lay = IV.barLayout(IV.compute(base));
  near(lay.base, 50, 1e-9); near(lay.lower, 10, 1e-9); near(lay.upper, 90, 1e-9);
  assert.ok(lay.lower < lay.lower68 && lay.upper68 < lay.upper);
});

test('하단 Wall 이 0 아래로 내려가는 경우를 알린다', () => {
  assert.equal(IV.compute({ ...base, vol: 900, period: 365, confidence: 95 }).lowerBelowZero, true);
  assert.equal(IV.compute(base).lowerBelowZero, false);
});

test('숫자 읽기', () => {
  assert.equal(IV.parseNumber('25,000'), 25000);
  assert.equal(IV.parseNumber(' 20% '), 20);
  assert.equal(IV.parseNumber('.5'), 0.5);
  assert.equal(IV.parseNumber(''), null);
  assert.equal(IV.parseNumber('   '), null);
  assert.equal(IV.parseNumber(null), null);
  for (const bad of ['abc', '12abc', '1e5', '--3', '1.2.3', 'Infinity', 'NaN']) assert.ok(Number.isNaN(IV.parseNumber(bad)), bad);
  assert.equal(IV.parseNumber('-3'), -3);
});

test('숫자 표시', () => {
  assert.equal(IV.formatNumber(25430.54), '25,430.5');
  assert.equal(IV.formatNumber(1487.553), '1,487.55');
  assert.equal(IV.formatNumber(1234567.891, 2), '1,234,567.89');
  assert.equal(IV.formatNumber(0.053214), '0.05321');
  assert.equal(IV.formatNumber(-1234.5, 1), '−1,234.5');
  assert.equal(IV.formatNumber(-0.0001, 2), '0.00');
  assert.equal(IV.formatNumber(NaN), '—');
});

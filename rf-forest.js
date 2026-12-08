/* SmartMoney의 랜덤 포레스트. 차트와 서버가 이 계산을 함께 사용합니다. */
(() => {
  const mean = values => values.reduce((sum, value) => sum + value, 0) / values.length;
  const cap = (value, low, high) => Math.max(low, Math.min(high, value));

  function wilder(length) {
    let count = 0, sum = 0, result = NaN;
    return value => {
      if (!Number.isFinite(value)) return result;
      if (count < length) {
        sum += value;
        if (++count === length) result = sum / length;
      } else {
        result = (result * (length - 1) + value) / length;
      }
      return result;
    };
  }

  function makeFeatures(bars, config) {
    const up = wilder(config.anchorLen), down = wilder(config.anchorLen);
    const momAtr = wilder(config.momLen), exitAtr = wilder(config.tpSlLen);
    const dmiAtr = wilder(config.adxLen), dmiUp = wilder(config.adxLen), dmiDown = wilder(config.adxLen);
    const adxAverage = wilder(config.adxLen);
    const money = [];
    const trendCenter = (config.trendLen - 1) / 2;
    const trendVariance = config.trendLen * (config.trendLen ** 2 - 1) / 12;
    return bars.map((bar, index) => {
      const previous = bars[index - 1];
      const change = previous ? bar.c - previous.c : NaN;
      const gain = up(Math.max(0, change)), loss = down(Math.max(0, -change));
      const typical = (bar.h + bar.l + bar.c) / 3;
      const priorTypical = previous ? (previous.h + previous.l + previous.c) / 3 : NaN;
      money.push([typical > priorTypical ? typical * bar.v : 0, typical < priorTypical ? typical * bar.v : 0]);
      const window = bars.slice(Math.max(0, index + 1 - config.anchorLen), index + 1);
      let anchor = Number.isFinite(loss) ? (loss === 0 ? 100 : 100 * gain / (gain + loss)) : NaN;
      if (config.anchor !== 'RSI') {
        anchor = NaN;
        if (window.length === config.anchorLen) {
          if (config.anchor === 'MFI') {
            const recent = money.slice(-config.anchorLen);
            const buying = mean(recent.map(pair => pair[0])), selling = mean(recent.map(pair => pair[1]));
            anchor = selling > 0 ? 100 * buying / (buying + selling) : 100;
          } else if (config.anchor === '스토캐스틱') {
            const min = Math.min(...window.map(row => row.l)), max = Math.max(...window.map(row => row.h));
            anchor = max > min ? 100 * (bar.c - min) / (max - min) : NaN;
          } else {
            const average = mean(window.map(row => row.c));
            const deviation = Math.sqrt(mean(window.map(row => (row.c - average) ** 2)));
            anchor = deviation > 0 ? cap(50 + 16.67 * (bar.c - average) / deviation, 0, 100) : 50;
          }
        }
      }
      const retrace = previous ? Math.max(bar.h - bar.l, Math.abs(bar.h - previous.c), Math.abs(bar.l - previous.c)) : bar.h - bar.l;
      const atr = exitAtr(retrace), momentumAtr = momAtr(retrace);
      let momentum = NaN;
      if (index >= config.momLen) {
        const normalized = momentumAtr > 0 ? (bar.c - bars[index - config.momLen].c) / momentumAtr : 0;
        momentum = cap(50 + normalized * 16.67, 0, 100);
      }
      let trend = NaN;
      if (index + 1 >= config.trendLen) {
        const values = bars.slice(index + 1 - config.trendLen, index + 1).map(row => row.c);
        const center = mean(values);
        const variance = values.reduce((sum, value) => sum + (value - center) ** 2, 0);
        if (variance > 0) trend = 50 + 50 * values.reduce((sum, value, i) => sum + (value - center) * (i - trendCenter), 0) / Math.sqrt(variance * trendVariance);
      }
      let adx = NaN;
      if (previous) {
        const rising = bar.h - previous.h, falling = previous.l - bar.l;
        const smoothUp = dmiUp(rising > falling && rising > 0 ? rising : 0);
        const smoothDown = dmiDown(falling > rising && falling > 0 ? falling : 0);
        const smoothRange = dmiAtr(retrace);
        if (Number.isFinite(smoothRange)) {
          const sum = smoothUp + smoothDown;
          adx = adxAverage(sum ? 100 * Math.abs(smoothUp - smoothDown) / sum : 0);
        }
      }
      const inputs = [anchor, trend, momentum];
      return { inputs: inputs.every(Number.isFinite) ? inputs : null, atr, adx };
    });
  }

  function splitTables(history, classification) {
    return [0, 1, 2].map(column => {
      const sorted = history.map((row, index) => ({ value: row.inputs[column], target: classification ? row.up : row.change, index }))
        .sort((a, b) => a.value - b.value || a.index - b.index);
      const count = sorted.length, total = sorted.reduce((sum, row) => sum + row.target, 0);
      const table = new Array(count);
      let start = 0, leftSum = 0;
      while (start < count) {
        const threshold = sorted[start].value;
        let end = start;
        while (end < count && sorted[end].value === threshold) leftSum += sorted[end++].target;
        const rightCount = count - end;
        const left = leftSum / end, right = rightCount ? (total - leftSum) / rightCount : 0;
        const score = rightCount ? 1 - 2 * (end * left * (1 - left) + rightCount * right * (1 - right)) / count : -1;
        for (let index = start; index < end; index++) table[sorted[index].index] = { threshold, left, right, score };
        start = end;
      }
      return table;
    });
  }

  function estimate(history, inputs, trees, classification, stamp) {
    const tables = splitTables(history, classification), modulus = 2147483647;
    let seed = 1 + (stamp + (classification ? 0 : 104729)) % (modulus - 1), votes = 0;
    function sample(limit) {
      seed = (seed * 48271) % modulus;
      return seed % limit;
    }
    for (let tree = 0; tree < trees; tree++) {
      const feature = sample(3);
      if (classification) {
        let best = null;
        for (let candidate = 0; candidate < 10; candidate++) {
          const split = tables[feature][sample(history.length)];
          if (split.score > -1 && (!best || split.score > best.score)) best = split;
        }
        votes += best ? (inputs[feature] <= best.threshold ? best.left : best.right) : .5;
      } else {
        const split = tables[feature][sample(history.length)];
        votes += inputs[feature] <= split.threshold ? split.left : split.right;
      }
    }
    return votes / trees;
  }

  function resolveTrade(trade, bar, index, duration) {
    if (index <= trade.entryBar) return null;
    const long = trade.side === 1;
    if (long ? bar.l <= trade.sl : bar.h >= trade.sl) return { exit: trade.sl, status: '손절' };
    if (long ? bar.h >= trade.tp : bar.l <= trade.tp) return { exit: trade.tp, status: '익절' };
    return index - trade.entryBar >= duration ? { exit: bar.c, status: '시간 종료' } : null;
  }

  const EMPTY = { total: 0, wins: 0, losses: 0, pnl: 0, profit: 0, loss: 0 };

  function recordResult(stats, pnl) {
    stats.total++;
    stats.wins += Number(pnl > 0);
    stats.losses += Number(pnl <= 0);
    stats.pnl += pnl;
    stats.profit += Math.max(pnl, 0);
    stats.loss += Math.max(-pnl, 0);
  }

  function replay(bars, config, trialBonus = 0) {
    const features = makeFeatures(bars, config), history = [], outcomes = [], trades = [];
    let open = [], previous = { 1: false, '-1': false }, last = { 1: -Infinity, '-1': -Infinity };
    const trials = [], previousBonus = { 1: false, '-1': false };
    let latest = null;
    const stats = { ...EMPTY };
    for (let index = 0; index < bars.length; index++) {
      const bar = bars[index], row = features[index], prior = features[index - 1];
      if (prior?.inputs) {
        const change = bar.c - bars[index - 1].c;
        history.push({ inputs: prior.inputs, up: Number(change > 0), change });
        if (history.length > config.lookback) history.shift();
      }
      const ready = history.length === config.lookback && !!row.inputs;
      const bull = ready ? estimate(history, row.inputs, config.numTrees, true, bar.s) : null;
      const previousMean = outcomes.length ? mean(outcomes) : 0;
      const threshold = config.probThreshold + (config.adaptiveOn ? cap(-previousMean / 2, 0, config.adaptMaxBoost) : 0);
      const adxPass = !config.adxFilterOn || row.adx >= config.adxThreshold;
      let emitted = 0;
      for (const side of [1, -1]) {
        const probability = bull === null ? null : side === 1 ? bull : 1 - bull;
        const qualifies = probability !== null && probability >= threshold;
        const eligible = adxPass && index - last[side] >= config.signalCooldown && Number.isFinite(row.atr);
        const fires = qualifies && !previous[side] && eligible;
        if (trialBonus) {
          const near = probability !== null && probability >= threshold - trialBonus;
          const bonusCandidate = near && !qualifies && !previousBonus[side] && eligible;
          if (fires || bonusCandidate) trials.push({ s: bar.s, side, score: probability, threshold, base: fires, bonus_candidate: bonusCandidate });
          previousBonus[side] = near;
        }
        if (fires) {
          const trade = { s: bar.s, side, probability, entry: bar.c, entryBar: index,
            tp: bar.c + side * config.atrMultTP * row.atr, sl: bar.c - side * config.atrMultSL * row.atr,
            end: null, status: '진행 중' };
          trades.push(trade);
          open.push(trade);
          emitted = side;
          last[side] = index;
        }
        previous[side] = qualifies;
      }
      open = open.filter(trade => {
        const close = resolveTrade(trade, bar, index, config.lineLookback);
        if (!close) return true;
        const pnl = 100 * trade.side * (close.exit - trade.entry) / trade.entry;
        Object.assign(trade, close, { end: bar.s, pnl });
        recordResult(stats, pnl);
        if (config.adaptiveOn) {
          outcomes.push(pnl);
          if (outcomes.length > config.adaptLookback) outcomes.shift();
        }
        return false;
      });
      if (index === bars.length - 1) latest = { s: bar.s, bull, threshold, adxPass, emitted,
        anchor: row.inputs?.[0] ?? null, adx: Number.isFinite(row.adx) ? row.adx : null,
        expected: ready ? estimate(history, row.inputs, config.numTreesReg, false, bar.s) : null };
    }
    return { bars: bars.length, latest, trades, stats, ...(trialBonus ? { trials } : {}) };
  }

  function chartReplay(bars, config, step, liveStart) {
    if (!bars.length || !step) return replay(bars, config);
    let tail = bars.length - 1;
    while (tail && bars[tail].s - bars[tail - 1].s === step && bars[tail - 1].s >= liveStart) tail--;
    const live = replay(bars.slice(tail), config);
    live.liveFrom = bars[tail].s;
    if (!tail) return live;
    const trades = [];
    const stats = { ...live.stats };
    // Older chart pages may add context. Keep the current prediction fixed to the live window.
    for (let start = 0; start < tail;) {
      let end = start + 1;
      while (end < bars.length && bars[end].s - bars[end - 1].s === step) end++;
      for (const trade of replay(bars.slice(start, end), config).trades) {
        if (trade.s >= bars[tail].s) break;
        trades.push(trade);
        if (Number.isFinite(trade.pnl)) recordResult(stats, trade.pnl);
      }
      start = end;
    }
    return { ...live, bars: bars.length, trades: trades.concat(live.trades), stats };
  }

  function compareAnchors(bars, config, step, anchors, warmup) {
    if (bars.length < warmup * 2) return null;
    const fitStart = bars[0].s;
    const holdoutStart = bars[Math.floor(bars.length * .6)].s;
    const end = bars.at(-1).s + step;
    const segments = [];
    for (let start = 0; start < bars.length;) {
      let stop = start + 1;
      while (stop < bars.length && bars[stop].s - bars[stop - 1].s === step) stop++;
      if (stop - start > warmup) segments.push(bars.slice(start, stop));
      start = stop;
    }
    const candidates = Object.fromEntries(anchors.map(anchor => {
      const blocks = [{ ...EMPTY }, { ...EMPTY }];
      for (const segment of segments) {
        const segmentEnd = segment.at(-1).s + step;
        for (const trade of replay(segment, { ...config, anchor }).trades) {
          if (trade.entryBar < warmup || !Number.isFinite(trade.pnl)) continue;
          const isHoldout = trade.s >= holdoutStart;
          const periodEnd = isHoldout ? segmentEnd : Math.min(holdoutStart, segmentEnd);
          // Keep an equal outcome window at the fit boundary, gaps and the final candle.
          if (trade.s + (config.lineLookback + 1) * step > periodEnd) continue;
          recordResult(blocks[Number(isHoldout)], trade.pnl);
        }
      }
      return [anchor, blocks.map(({ total, wins, pnl }) => ({ n: total, wins, pnl }))];
    }));
    return { fit_start: fitStart, holdout_start: holdoutStart, end, candidates };
  }

  if (typeof module !== 'undefined' && module.exports) {
    module.exports = { replay, resolveTrade, estimate, chartReplay, compareAnchors };
    if (require.main === module && process.argv[2] === '--survey') {
      const { config, frames, anchors = {}, cloud_bonus = 0 } = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
      const signals = Object.fromEntries(Object.entries(frames).map(([tf, bars]) => {
        const settings = { ...config, anchor: anchors[tf] || config.anchor };
        const result = cloud_bonus ? replay(bars, settings, cloud_bonus) : chartReplay(bars, settings, Number(tf) * 60000, bars[0]?.s);
        const signal = result.latest?.emitted ? result.trades.at(-1) : null;
        const latestTrial = result.trials?.at(-1);
        return [tf, cloud_bonus ? { signal, trial: latestTrial?.s === result.latest?.s ? latestTrial : null } : signal];
      }));
      process.stdout.write(JSON.stringify(signals));
    }
    if (require.main === module && process.argv[2] === '--cloud-trials') {
      const { config, frames, cloud_bonus } = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
      const results = {};
      for (const [tf, bars] of Object.entries(frames)) {
        const step = Number(tf) * 60000, trials = [];
        for (let start = 0; start < bars.length;) {
          let stop = start + 1;
          while (stop < bars.length && bars[stop].s - bars[stop - 1].s === step) stop++;
          trials.push(...replay(bars.slice(start, stop), config, cloud_bonus).trials);
          start = stop;
        }
        results[tf] = trials;
      }
      process.stdout.write(JSON.stringify(results));
    }
    if (require.main === module && process.argv[2] === '--anchors') {
      const { config, frames, anchors, warmup } = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
      process.stdout.write(JSON.stringify(Object.fromEntries(Object.entries(frames).map(([tf, bars]) =>
        [tf, compareAnchors(bars, config, Number(tf) * 60000, anchors, warmup)]))));
    }
  } else self.onmessage = ({ data }) => {
    try {
      self.postMessage({ key: data.key, result: chartReplay(data.bars, data.config, data.step, data.liveStart) });
    } catch {
      self.postMessage({ key: data.key, error: true });
    }
  };
})();

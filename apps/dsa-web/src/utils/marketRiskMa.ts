/**
 * 风控曲线均线：简单移动平均（trailing，不含未来数据）。
 * 缺失值跳过；有效样本不足 window 时返回 null，避免展示不完整的窗口均值。
 */
export function movingAverage(
  values: ReadonlyArray<number | null | undefined>,
  window: number,
): Array<number | null> {
  const out: Array<number | null> = new Array(values.length).fill(null);
  if (!Number.isInteger(window) || window <= 0) return out;

  const queue: number[] = [];
  let sum = 0;
  for (let i = 0; i < values.length; i++) {
    const value = values[i];
    if (value == null || !Number.isFinite(value)) continue;
    queue.push(value);
    sum += value;
    if (queue.length > window) {
      const removed = queue.shift();
      if (removed !== undefined) sum -= removed;
    }
    if (queue.length === window) out[i] = sum / window;
  }
  return out;
}

/**
 * 风控原值 MACD(fast, slow, signal)，默认标准参数 (12, 26, 9)。
 * DIF = EMA(fast) - EMA(slow)，DEA = EMA(DIF, signal)，柱 = 2 × (DIF - DEA)。
 * 采用递归 EMA（adjust=false，与后端个股 MACD 同口径），严格不含未来数据；
 * 首 slow 个有效样本前 DIF 为 null，首 signal 个有效 DIF 前 DEA 为 null（预热期不产生信号）。
 * 缺失值跳过并保留上一个 EMA 状态，缺失当日输出 null，避免触发假穿越。
 */
export type RiskMacd = {
  dif: Array<number | null>;
  dea: Array<number | null>;
  hist: Array<number | null>;
};

function emaSeries(
  values: ReadonlyArray<number | null | undefined>,
  span: number,
): Array<number | null> {
  const out: Array<number | null> = new Array(values.length).fill(null);
  if (!Number.isInteger(span) || span <= 0) return out;
  const k = 2 / (span + 1);
  let prev: number | null = null;
  let valid = 0;
  for (let i = 0; i < values.length; i++) {
    const v = values[i];
    if (v == null || !Number.isFinite(v)) continue;
    valid += 1;
    prev = prev == null ? v : v * k + prev * (1 - k);
    if (valid >= span) out[i] = prev;
  }
  return out;
}

export function macd(
  values: ReadonlyArray<number | null | undefined>,
  fast = 12,
  slow = 26,
  signal = 9,
): RiskMacd {
  const emaFast = emaSeries(values, fast);
  const emaSlow = emaSeries(values, slow);
  const dif = emaFast.map((f, i) => {
    const s = emaSlow[i];
    return f != null && s != null ? f - s : null;
  });
  const dea = emaSeries(dif, signal);
  const hist = dif.map((d, i) => {
    const e = dea[i];
    return d != null && e != null ? 2 * (d - e) : null;
  });
  return { dif, dea, hist };
}

export type RiskMaPoint = {
  date: string;
  risk?: number | null;
};

export type RiskMaPeriod = {
  start: string;
  end: string;
};

/**
 * 快线上穿慢线至下穿慢线的时间区间（按交易日逐日判断，不含未来数据）。
 * 上穿日计入区间起点，下穿日计入区间终点；若最新交易日仍在上方，区间延续至最后一天。
 * 下穿后的下一交易日若立即重新上穿，视为同一连续区间。
 * 合并后连续交易日不足 3 天的区间过滤掉，不视为连续时段。
 * 传入 filter 时，仅符合条件的交叉会改变 holding 状态（如 MACD 零轴过滤）。
 */
export function findCrossPeriods(
  points: ReadonlyArray<RiskMaPoint>,
  fastValues: ReadonlyArray<number | null | undefined>,
  slowValues: ReadonlyArray<number | null | undefined>,
  filter?: CrossFilter,
): RiskMaPeriod[] {
  if (!points.length || points.length !== fastValues.length || points.length !== slowValues.length) return [];
  const raw: { startIdx: number; endIdx: number }[] = [];
  let holding = false;
  let startIdx = 0;

  for (let i = 1; i < points.length; i++) {
    const prevRisk = points[i - 1].risk;
    const risk = points[i].risk;
    const prevFast = fastValues[i - 1];
    const fast = fastValues[i];
    const prevSlow = slowValues[i - 1];
    const slow = slowValues[i];
    if (
      prevRisk == null || risk == null
      || prevFast == null || fast == null
      || prevSlow == null || slow == null
      || !Number.isFinite(prevRisk) || !Number.isFinite(risk)
      || !Number.isFinite(prevFast) || !Number.isFinite(fast)
      || !Number.isFinite(prevSlow) || !Number.isFinite(slow)
    ) {
      continue;
    }
    if (!holding && prevFast <= prevSlow && fast > slow) {
      if (filter && !filter(i, 'golden')) continue;
      holding = true;
      startIdx = i;
    } else if (holding && prevFast >= prevSlow && fast < slow) {
      if (filter && !filter(i, 'death')) continue;
      raw.push({ startIdx, endIdx: i });
      holding = false;
    }
  }
  if (holding) raw.push({ startIdx, endIdx: points.length - 1 });
  return finalizeCrossPeriods(points, raw);
}

function finalizeCrossPeriods(
  points: ReadonlyArray<RiskMaPoint>,
  raw: ReadonlyArray<{ startIdx: number; endIdx: number }>,
): RiskMaPeriod[] {
  const merged: { startIdx: number; endIdx: number }[] = [];
  for (const seg of raw) {
    const last = merged[merged.length - 1];
    // 下穿日与重新上穿日相邻（下一交易日立即拉回）时合并为一个连续时段
    if (last && seg.startIdx === last.endIdx + 1) {
      last.endIdx = seg.endIdx;
    } else {
      merged.push({ ...seg });
    }
  }
  return merged
    .filter((seg) => seg.endIdx - seg.startIdx + 1 >= 3)
    .map((seg) => ({
      start: points[seg.startIdx].date,
      end: points[seg.endIdx].date,
    }));
}

/** 风控原值上穿均线至下穿均线的区间（保留旧接口，委托给通用双序列判定） */
export function findAboveMaPeriods(
  points: ReadonlyArray<RiskMaPoint>,
  maValues: ReadonlyArray<number | null | undefined>,
): RiskMaPeriod[] {
  return findCrossPeriods(points, points.map((p) => p.risk), maValues);
}

export type RiskMaCrossType = 'golden' | 'death';

export type RiskMaCrossEvent = {
  date: string;
  type: RiskMaCrossType;
  risk: number;
};

/** 交叉信号过滤器：返回 false 的交叉不计入标记与阶段区间 */
export type CrossFilter = (index: number, type: RiskMaCrossType) => boolean;

/**
 * MACD 零轴过滤：只保留「零轴下方金叉」（DIF < 0 时上穿）与「零轴上方死叉」（DIF > 0 时下穿）。
 * 零轴上方金叉与零轴下方死叉被忽略，holding 状态不变。
 */
export function macdZeroAxisFilter(dif: ReadonlyArray<number | null>): CrossFilter {
  return (index, type) => {
    const d = dif[index];
    if (d == null || !Number.isFinite(d)) return false;
    return type === 'golden' ? d < 0 : d > 0;
  };
}

/**
 * 快线上穿/下穿慢线的十字信号：
 * - 金叉：前一日快线 <= 慢线，当日快线 > 慢线；
 * - 死叉：前一日快线 >= 慢线，当日快线 < 慢线。
 * 只用当日及前一日数据，逐日判断；risk 仍取当日风控原值用于标记点定位。
 * 传入 filter 时仅返回符合条件的信号（如 MACD 零轴过滤）。
 */
export function findCrossEvents(
  points: ReadonlyArray<RiskMaPoint>,
  fastValues: ReadonlyArray<number | null | undefined>,
  slowValues: ReadonlyArray<number | null | undefined>,
  filter?: CrossFilter,
): RiskMaCrossEvent[] {
  if (!points.length || points.length !== fastValues.length || points.length !== slowValues.length) {
    return [];
  }
  const events: RiskMaCrossEvent[] = [];
  for (let i = 1; i < points.length; i++) {
    const prevRisk = points[i - 1].risk;
    const risk = points[i].risk;
    const prevFast = fastValues[i - 1];
    const fast = fastValues[i];
    const prevSlow = slowValues[i - 1];
    const slow = slowValues[i];
    if (
      prevRisk == null || risk == null
      || prevFast == null || fast == null
      || prevSlow == null || slow == null
      || !Number.isFinite(prevRisk) || !Number.isFinite(risk)
      || !Number.isFinite(prevFast) || !Number.isFinite(fast)
      || !Number.isFinite(prevSlow) || !Number.isFinite(slow)
    ) {
      continue;
    }
    if (prevFast <= prevSlow && fast > slow) {
      if (filter && !filter(i, 'golden')) continue;
      events.push({ date: points[i].date, type: 'golden', risk });
    } else if (prevFast >= prevSlow && fast < slow) {
      if (filter && !filter(i, 'death')) continue;
      events.push({ date: points[i].date, type: 'death', risk });
    }
  }
  return events;
}

/**
 * 连续同向信号折叠：相邻的同类型交叉只保留最后一个（金叉连续只留最后一个金叉、死叉连续只留最后一个死叉）。
 * 用于标记点展示，不改变阶段背景的持仓切换判定。
 */
export function keepLastConsecutiveCrossEvents(
  events: ReadonlyArray<RiskMaCrossEvent>,
): RiskMaCrossEvent[] {
  const out: RiskMaCrossEvent[] = [];
  for (const e of events) {
    const last = out[out.length - 1];
    if (last && last.type === e.type) {
      out[out.length - 1] = e;
    } else {
      out.push(e);
    }
  }
  return out;
}

/**
 * 由给定的金叉/死叉事件序列生成持仓阶段区间，保证阶段涨跌与图上显示的标记严格同源。
 * 首个死叉在金叉之前时被忽略；若最后仍是金叉，阶段延续至最后一个交易日。
 * 沿用「次日拉回合并、少于 3 个交易日过滤」口径。
 */
export function findCrossPeriodsFromEvents(
  points: ReadonlyArray<RiskMaPoint>,
  events: ReadonlyArray<RiskMaCrossEvent>,
): RiskMaPeriod[] {
  if (!points.length || !events.length) return [];
  const idxByDate = new Map(points.map((p, i) => [p.date, i]));
  const raw: { startIdx: number; endIdx: number }[] = [];
  let holding = false;
  let startIdx = 0;

  for (const e of events) {
    const idx = idxByDate.get(e.date);
    if (idx == null) continue;
    if (!holding && e.type === 'golden') {
      holding = true;
      startIdx = idx;
    } else if (holding && e.type === 'death') {
      raw.push({ startIdx, endIdx: idx });
      holding = false;
    }
  }
  if (holding) raw.push({ startIdx, endIdx: points.length - 1 });
  return finalizeCrossPeriods(points, raw);
}

/** 风控原值与均线的十字信号（保留旧接口，委托给通用双序列判定） */
export function findMaCrossEvents(
  points: ReadonlyArray<RiskMaPoint>,
  ma10Values: ReadonlyArray<number | null | undefined>,
): RiskMaCrossEvent[] {
  return findCrossEvents(points, points.map((p) => p.risk), ma10Values);
}

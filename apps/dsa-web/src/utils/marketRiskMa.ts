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

export type RiskMaPoint = {
  date: string;
  risk?: number | null;
};

export type RiskMaPeriod = {
  start: string;
  end: string;
};

/**
 * 风控原值上穿均线至下穿均线的时间区间（按交易日逐日判断，不含未来数据）。
 * 上穿日计入区间起点，下穿日计入区间终点；若最新交易日仍在上方，区间延续至最后一天。
 * 下穿后的下一交易日若立即重新上穿，视为同一连续区间。
 * 合并后连续交易日不足 3 天的区间过滤掉，不视为连续时段。
 */
export function findAboveMaPeriods(
  points: ReadonlyArray<RiskMaPoint>,
  maValues: ReadonlyArray<number | null | undefined>,
): RiskMaPeriod[] {
  if (!points.length || points.length !== maValues.length) return [];
  const raw: { startIdx: number; endIdx: number }[] = [];
  let holding = false;
  let startIdx = 0;

  for (let i = 1; i < points.length; i++) {
    const prevRisk = points[i - 1].risk;
    const risk = points[i].risk;
    const prevMa = maValues[i - 1];
    const ma = maValues[i];
    if (
      prevRisk == null || risk == null
      || prevMa == null || ma == null
      || !Number.isFinite(prevRisk) || !Number.isFinite(risk)
      || !Number.isFinite(prevMa) || !Number.isFinite(ma)
    ) {
      continue;
    }
    if (!holding && prevRisk <= prevMa && risk > ma) {
      holding = true;
      startIdx = i;
    } else if (holding && prevRisk >= prevMa && risk < ma) {
      raw.push({ startIdx, endIdx: i });
      holding = false;
    }
  }
  if (holding) raw.push({ startIdx, endIdx: points.length - 1 });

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

export type RiskMaCrossType = 'golden' | 'death';

export type RiskMaCrossEvent = {
  date: string;
  type: RiskMaCrossType;
  risk: number;
};

/**
 * 风控原值与均线的十字信号：
 * - 金叉：风控原值上穿 MA10（前一日 <= MA10，当日 > MA10）；
 * - 死叉：风控原值下穿 MA10（前一日 >= MA10，当日 < MA10）。
 * 只用当日及前一日数据，逐日判断。
 */
export function findMaCrossEvents(
  points: ReadonlyArray<RiskMaPoint>,
  ma10Values: ReadonlyArray<number | null | undefined>,
): RiskMaCrossEvent[] {
  if (!points.length || points.length !== ma10Values.length) {
    return [];
  }
  const events: RiskMaCrossEvent[] = [];
  for (let i = 1; i < points.length; i++) {
    const prevRisk = points[i - 1].risk;
    const risk = points[i].risk;
    const prev10 = ma10Values[i - 1];
    const cur10 = ma10Values[i];
    if (
      prevRisk == null || risk == null
      || prev10 == null || cur10 == null
      || !Number.isFinite(prevRisk) || !Number.isFinite(risk)
      || !Number.isFinite(prev10) || !Number.isFinite(cur10)
    ) {
      continue;
    }
    if (prevRisk <= prev10 && risk > cur10) {
      events.push({ date: points[i].date, type: 'golden', risk });
    } else if (prevRisk >= prev10 && risk < cur10) {
      events.push({ date: points[i].date, type: 'death', risk });
    }
  }
  return events;
}

/**
 * 机会风险图的时段分段工具。
 */

export type IndexSegment = { a: number; b: number };
export type RiseStartConfirmation = { a: number; confirm: number };
export type CausalStartSample = {
  date: string;
  confirmDate: string;
  risk: number | null | undefined;
  opportunity: number | null | undefined;
};
export type ScoreDeclineRule = number | ((score: number) => number | null | undefined);

/** 因果判断滚动窗口：与页面「1年」区间一致，按自然日滚动截取 366 天。 */
export const OPRISK_CAUSAL_WINDOW_DAYS = 366;

const DAY_MS = 86_400_000;

export function medianOf(values: readonly number[]): number | null {
  if (!values.length) return null;
  const ordered = [...values].sort((a, b) => a - b);
  const mid = Math.floor(ordered.length / 2);
  return ordered.length % 2 === 1
    ? ordered[mid]
    : (ordered[mid - 1] + ordered[mid]) / 2;
}

/**
 * 历史回测上升段起点的确认时间：平滑序列自起点低点上涨达到阈值的第一天。
 * confirm > 当日索引时，该起点在当日尚不可用，不能参与滚动中位数。
 */
export function findRiseStartConfirmations(
  smoothed: ReadonlyArray<number | null | undefined>,
  startIndices: readonly number[],
  threshold = 2,
): RiseStartConfirmation[] {
  return startIndices.map((a) => {
    let confirm = smoothed.length;
    const base = smoothed[a];
    if (base != null && Number.isFinite(base)) {
      for (let j = a + 1; j < smoothed.length; j += 1) {
        const v = smoothed[j];
        if (v != null && Number.isFinite(v) && v - base >= threshold) {
          confirm = j;
          break;
        }
      }
    }
    return { a, confirm };
  });
}

/**
 * 旧版综合评分未上升的因果分段。
 *
 * 对每个交易日 i，只用截至当日的数据判断：按当日评分确定所需连降天数
 * （或使用统一的固定天数）N，要求 scores[i] <= scores[i-1] <= ... <= scores[i-N]，
 * 持平也计入下降日。即连续第 N 个未上升日才开始满足条件，条件连续成立的交易日
 * 合并为一段；返回的索引基于入参序列。null/NaN 会打断连续未上升，不会按 0 处理。
 * 只检查综合评分是否连续未上升，不再检查风险值是否逐日上升；综合评分在下降时，
 * 即使当日风险值回落也仍属于上升段。新规则只沿用这些分段的结束日。
 */
export function findScoreDeclineSegments(
  scores: ReadonlyArray<number | null | undefined>,
  rule: ScoreDeclineRule = 3,
): IndexSegment[] {
  if (typeof rule === 'number' && (!Number.isInteger(rule) || rule < 1)) return [];
  const n = scores.length;

  const state = new Array<boolean>(n).fill(false);
  for (let i = 0; i < n; i += 1) {
    const score = scores[i];
    if (score == null || !Number.isFinite(score)) continue;
    const required = typeof rule === 'number' ? rule : rule(score);
    if (required == null || !Number.isInteger(required) || required < 1) continue;
    let ok = true;
    for (let k = 0; k < required; k += 1) {
      const current = scores[i - k];
      const previous = scores[i - k - 1];
      if (
        i - k - 1 < 0
        || current == null || previous == null
        || !Number.isFinite(current) || !Number.isFinite(previous)
        || !(current <= previous)
      ) {
        ok = false;
        break;
      }
    }
    state[i] = ok;
  }

  const segments: IndexSegment[] = [];
  let start = -1;
  for (let i = 0; i < n; i += 1) {
    if (state[i] && start < 0) start = i;
    if (!state[i] && start >= 0) {
      segments.push({ a: start, b: i - 1 });
      start = -1;
    }
  }
  if (start >= 0) segments.push({ a: start, b: n - 1 });
  return segments;
}

/**
 * 旧版综合评分分档的连降天数：
 * - 当日综合评分低于 50：连降 1 日即可确认；
 * - 当日综合评分低于 80：需连降 3 日；
 * - 当日综合评分 80 及以上：不触发。
 */
export function causalScoreDeclineDays(score: number): number | null {
  if (!Number.isFinite(score)) return null;
  if (score < 50) return 1;
  if (score < 80) return 3;
  return null;
}

/**
 * 新因果起点条件连续满足的区段（只用于提取上升段起点）。
 *
 * 对每个交易日 i，仅使用截至 i 已确认的历史上升段起点（startSamples 可来自
 * 包含休市残留点的完整历史序列，以与卡片历史启动点口径一致），且起点落在
 * 向前滚动 366 个自然日内；取这些起点的风险值/机会值中位数。当日风险值严格
 * 低于风险中位数、且机会值严格高于机会值中位数时视为满足起点条件；连续满足
 * 条件的交易日合并为一段，取每段首日作为起点候选。缺失值视为不满足。
 */
export function findCausalMedianEntrySegments({
  dates,
  riskValues,
  opportunityValues,
  startSamples,
  windowDays = OPRISK_CAUSAL_WINDOW_DAYS,
}: {
  dates: readonly string[];
  riskValues: ReadonlyArray<number | null | undefined>;
  opportunityValues: ReadonlyArray<number | null | undefined>;
  startSamples: readonly CausalStartSample[];
  windowDays?: number;
}): IndexSegment[] {
  const n = dates.length;
  if (
    !n
    || riskValues.length !== n
    || opportunityValues.length !== n
    || !Number.isFinite(windowDays)
    || windowDays <= 0
  ) return [];

  const segments: IndexSegment[] = [];
  let start = -1;
  for (let i = 0; i < n; i += 1) {
    const dayMs = Date.parse(`${dates[i]}T00:00:00Z`);
    let active = false;
    if (Number.isFinite(dayMs)) {
      const cutoff = new Date(dayMs - windowDays * DAY_MS).toISOString().slice(0, 10);
      const riskStarts: number[] = [];
      const opportunityStarts: number[] = [];
      for (const sample of startSamples) {
        if (sample.confirmDate > dates[i] || sample.date < cutoff) continue;
        const risk = sample.risk;
        const opportunity = sample.opportunity;
        if (risk != null && Number.isFinite(risk)) riskStarts.push(risk);
        if (opportunity != null && Number.isFinite(opportunity)) opportunityStarts.push(opportunity);
      }
      const riskMedian = medianOf(riskStarts);
      const opportunityMedian = medianOf(opportunityStarts);
      const risk = riskValues[i];
      const opportunity = opportunityValues[i];
      active = riskMedian != null
        && opportunityMedian != null
        && risk != null && Number.isFinite(risk)
        && opportunity != null && Number.isFinite(opportunity)
        && risk < riskMedian
        && opportunity > opportunityMedian;
    }
    if (active && start < 0) start = i;
    if (!active && start >= 0) {
      segments.push({ a: start, b: i - 1 });
      start = -1;
    }
  }
  if (start >= 0) segments.push({ a: start, b: n - 1 });
  return segments;
}

/**
 * 在中位数条件已满足的候选起点基础上逐日后移启动点。
 *
 * 若下一个交易日「综合评分不是下降（上升或不变）」或「风险值不是上升（下降或不变）」，
 * 则启动点往后移一交易日并重新检查；直到下一交易日评分严格下降且风险值严格上升，
 * 或候选起点已到中位数条件区间的最后一日为止。只比较当日与次日，不含未来函数。
 */
export function refineCausalEntryStart(
  start: number,
  end: number,
  riskValues: ReadonlyArray<number | null | undefined>,
  scores: ReadonlyArray<number | null | undefined>,
): number {
  let k = start;
  while (k < end && k + 1 < riskValues.length) {
    const curScore = scores[k];
    const nextScore = scores[k + 1];
    const curRisk = riskValues[k];
    const nextRisk = riskValues[k + 1];
    if (
      curScore != null && nextScore != null
      && curRisk != null && nextRisk != null
      && Number.isFinite(curScore) && Number.isFinite(nextScore)
      && Number.isFinite(curRisk) && Number.isFinite(nextRisk)
      && nextScore < curScore
      && nextRisk > curRisk
    ) {
      break;
    }
    k += 1;
  }
  return k;
}

/**
 * 因果上升段：新规则给出起点，旧版综合评分分档分段给出结束事件。
 *
 * 起点后遇到旧版分段结束日即在当日结束；期间原中位数条件失效不提前结束。
 * 已处于上升段时忽略新的起点。旧版分段仍在延续时没有结束事件，若之后一直
 * 没有结束事件，则该段延续到数据最后一天，视为当前仍处于上升段。
 */
export function mergeCausalRiseSegments(
  startIndices: readonly number[],
  exitIndices: readonly number[],
  n: number,
): IndexSegment[] {
  if (!Number.isInteger(n) || n <= 0) return [];
  const starts = new Set(startIndices.filter((i) => i >= 0 && i < n));
  const exits = new Set(exitIndices.filter((i) => i >= 0 && i < n));
  const segments: IndexSegment[] = [];
  let active = false;
  let start = -1;
  for (let i = 0; i < n; i += 1) {
    if (!active && starts.has(i)) {
      active = true;
      start = i;
    }
    if (active && exits.has(i)) {
      segments.push({ a: start, b: i });
      active = false;
    }
  }
  if (active) segments.push({ a: start, b: n - 1 });
  return segments;
}

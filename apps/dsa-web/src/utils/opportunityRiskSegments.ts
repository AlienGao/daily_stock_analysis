/**
 * 机会风险图的时段分段工具。
 */

export type IndexSegment = { a: number; b: number };

export type ScoreDeclineRule = number | ((score: number) => number | null | undefined);

export type ScoreDeclineOptions = {
  /** 可选：与 scores 对齐的风险值序列；提供时每个下降日还要求风险值严格上升 */
  riskValues?: ReadonlyArray<number | null | undefined>;
};

/**
 * 综合评分未上升（含持平）的因果分段。
 *
 * 对每个交易日 i，只用截至当日的数据判断：
 * 按当日评分确定所需连降天数（或使用统一的固定天数）N，
 * 要求 scores[i] <= scores[i-1] <= ... <= scores[i-N]，持平也计入下降日。
 * 即连续第 N 个未上升日才开始满足条件，条件连续成立的交易日合并为一段；
 * 返回的索引基于入参序列。null/NaN 会打断连续未上升，不会按 0 处理。
 * 提供 options.riskValues 时，每个下降日还须风险值高于前一日；
 * 风险值缺失同样视为不满足。
 */
export function findScoreDeclineSegments(
  scores: ReadonlyArray<number | null | undefined>,
  rule: ScoreDeclineRule = 3,
  options: ScoreDeclineOptions = {},
): IndexSegment[] {
  if (typeof rule === 'number' && (!Number.isInteger(rule) || rule < 1)) return [];
  const n = scores.length;
  const risks = options.riskValues;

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
      if (risks) {
        const riskCurrent = risks[i - k];
        const riskPrevious = risks[i - k - 1];
        if (
          riskCurrent == null || riskPrevious == null
          || !Number.isFinite(riskCurrent) || !Number.isFinite(riskPrevious)
          || !(riskCurrent > riskPrevious)
        ) {
          ok = false;
          break;
        }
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
 * 机会风险图因果口径的连降天数：
 * - 当日综合评分低于 50：连降 1 日即可确认；
 * - 当日综合评分低于 80：需连降 3 日；
 * - 当日综合评分 80 及以上：不触发。
 *
 * 阈值采用严格小于，按当日综合评分所在档位判断。
 */
export function causalScoreDeclineDays(score: number): number | null {
  if (!Number.isFinite(score)) return null;
  if (score < 50) return 1;
  if (score < 80) return 3;
  return null;
}

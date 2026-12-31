import { describe, expect, it } from 'vitest';
import {
  causalScoreDeclineDays,
  findCausalMedianEntrySegments,
  findRiseStartConfirmations,
  findScoreDeclineSegments,
  medianOf,
  mergeCausalRiseSegments,
  refineCausalEntryStart,
} from '../opportunityRiskSegments';

describe('medianOf', () => {
  it('奇数取中间值，偶数取中间两数均值，空数组返回 null', () => {
    expect(medianOf([2, 8, 2])).toBe(2);
    expect(medianOf([2, 8])).toBe(5);
    expect(medianOf([])).toBeNull();
  });
});

describe('findRiseStartConfirmations', () => {
  it('启动点仅在平滑值较起点上涨达到 2pct 的确认日才可用', () => {
    expect(findRiseStartConfirmations([1, 1, 3, 3, 5], [0, 3])).toEqual([
      { a: 0, confirm: 2 },
      { a: 3, confirm: 4 },
    ]);
    expect(findRiseStartConfirmations([null, 1, 3], [0])).toEqual([
      { a: 0, confirm: 3 },
    ]);
  });
});

describe('findCausalMedianEntrySegments', () => {
  const dates = [
    '2026-01-01', '2026-01-02', '2026-01-03',
    '2026-01-04', '2026-01-05', '2026-01-06',
  ];

  it('使用启动点中位数且要求风险低于中位数、机会高于中位数', () => {
    const startSamples = [
      { date: '2026-01-01', confirmDate: '2026-01-01', risk: 2, opportunity: 2 },
      { date: '2026-01-02', confirmDate: '2026-01-02', risk: 8, opportunity: 8 },
      { date: '2026-01-03', confirmDate: '2026-01-03', risk: 2, opportunity: 2 },
    ];
    // 三个历史启动点风险值 [2, 8, 2]：均值 4，中位数 2。
    // 风险 3 低于均值 4 但高于中位数 2，不触发；风险 1 且机会 9 才触发。
    expect(findCausalMedianEntrySegments({
      dates,
      riskValues: [2, 8, 2, 3, 1, 1],
      opportunityValues: [2, 8, 2, 9, 9, 1],
      startSamples,
    })).toEqual([{ a: 4, b: 4 }]);
  });

  it('滚动一年剔除过期启动点', () => {
    expect(findCausalMedianEntrySegments({
      dates: [
        '2025-01-01', '2025-01-02', '2025-01-03', '2026-01-02', '2026-01-03',
      ],
      riskValues: [2, 8, 0, 4.9, 4.9],
      opportunityValues: [2, 8, 0, 5.1, 5.1],
      startSamples: [
        { date: '2025-01-01', confirmDate: '2025-01-01', risk: 2, opportunity: 2 },
        { date: '2025-01-02', confirmDate: '2025-01-02', risk: 8, opportunity: 8 },
      ],
    })).toEqual([{ a: 3, b: 3 }]);
  });

  it('确认日之前的启动点不参与滚动中位数', () => {
    expect(findCausalMedianEntrySegments({
      dates: ['2026-01-01', '2026-01-02', '2026-01-03', '2026-01-04'],
      riskValues: [5, 5, 1, 1],
      opportunityValues: [5, 5, 9, 9],
      startSamples: [
        { date: '2026-01-01', confirmDate: '2026-01-04', risk: 5, opportunity: 5 },
      ],
    })).toEqual([{ a: 3, b: 3 }]);
  });

  it('新条件失效即结束该候选区段，缺失值不满足', () => {
    expect(findCausalMedianEntrySegments({
      dates: ['2026-01-01', '2026-01-02', '2026-01-03', '2026-01-04'],
      riskValues: [5, 1, 1, null],
      opportunityValues: [2, 9, 9, 9],
      startSamples: [
        { date: '2026-01-01', confirmDate: '2026-01-01', risk: 5, opportunity: 2 },
      ],
    })).toEqual([{ a: 1, b: 2 }]);
  });
});

describe('旧版综合评分分档规则（用于因果结束事件）', () => {
  it('只按综合评分分档连续未上升判定，不再检查风险值', () => {
    expect(findScoreDeclineSegments(
      [80, 70, 60, 50, 40, 30, 50],
      causalScoreDeclineDays,
    )).toEqual([{ a: 3, b: 5 }]);
    expect(findScoreDeclineSegments(
      [49, 49],
      causalScoreDeclineDays,
    )).toEqual([{ a: 1, b: 1 }]);
    expect(findScoreDeclineSegments(
      [60, 60, 60, 60],
      causalScoreDeclineDays,
    )).toEqual([{ a: 3, b: 3 }]);
    expect(findScoreDeclineSegments(
      [85, 84, 83, 82],
      causalScoreDeclineDays,
    )).toEqual([]);
    expect(causalScoreDeclineDays(49.99)).toBe(1);
    expect(causalScoreDeclineDays(50)).toBe(3);
    expect(causalScoreDeclineDays(80)).toBeNull();
  });
});

describe('refineCausalEntryStart', () => {
  it('次日评分未下降或风险值未上升时逐日后移，直到两者同时满足', () => {
    // 起点 1：次日评分 70→70 不变、风险 1→2 上升 → 后移
    // 起点 2：次日评分 70→65 下降、风险 2→2 不变 → 后移
    // 起点 3：次日评分 65→60 下降、风险 2→3 上升 → 停在 3
    expect(refineCausalEntryStart(
      1,
      5,
      [0, 1, 2, 2, 3],
      [80, 70, 70, 65, 60],
    )).toBe(3);
  });

  it('首日即满足「评分下降且风险上升」时保持原启动点', () => {
    expect(refineCausalEntryStart(
      0,
      3,
      [1, 2, 3, 4],
      [80, 70, 60, 50],
    )).toBe(0);
  });

  it('始终不满足时最多后移到候选区间最后一日，不使用未来数据', () => {
    expect(refineCausalEntryStart(
      0,
      3,
      [1, 1, 1, 1],
      [80, 80, 80, 80],
    )).toBe(3);
    // 首日评分缺失视为不满足，移到 1 后「评分下降且风险上升」成立即停在 1
    expect(refineCausalEntryStart(
      0,
      3,
      [1, 2, 3, 4],
      [null, 80, 70, 60],
    )).toBe(1);
  });
});

describe('mergeCausalRiseSegments', () => {
  it('新起点进入后到旧版结束日才结束，期间忽略新的起点', () => {
    expect(mergeCausalRiseSegments([1, 2, 4], [3], 6)).toEqual([
      { a: 1, b: 3 },
      { a: 4, b: 5 },
    ]);
  });

  it('起点与旧版结束日同一天时形成单日段', () => {
    expect(mergeCausalRiseSegments([2], [2], 4)).toEqual([{ a: 2, b: 2 }]);
    expect(mergeCausalRiseSegments([], [], 0)).toEqual([]);
  });
});

import { describe, expect, it } from 'vitest';
import {
  findAboveMaPeriods,
  findCrossEvents,
  findCrossPeriods,
  findCrossPeriodsFromEvents,
  findMaCrossEvents,
  keepLastConsecutiveCrossEvents,
  macd,
  macdZeroAxisFilter,
  movingAverage,
} from '../marketRiskMa';

describe('movingAverage', () => {
  it('计算尾部简单移动平均', () => {
    expect(movingAverage([1, 2, 3, 4, 5], 3)).toEqual([null, null, 2, 3, 4]);
  });

  it('跳过缺失值，有效样本不足时返回 null', () => {
    expect(movingAverage([1, null, 2, undefined, 3, 4], 3)).toEqual([
      null, null, null, null, 2, 3,
    ]);
  });

  it('非法窗口返回全 null', () => {
    expect(movingAverage([1, 2], 0)).toEqual([null, null]);
    expect(movingAverage([1, 2], 2.5)).toEqual([null, null]);
  });
});

describe('findAboveMaPeriods', () => {
  const points = ['d1', 'd2', 'd3', 'd4', 'd5', 'd6', 'd7', 'd8'].map((date) => ({ date }));

  it('下穿次日立即重新上穿时合并为连续区间，并处理等值后继续在上方的情况', () => {
    const risks = [10, 12, 9, 14, 12, 11, 15, 16];
    const ma = [11, 11, 11, 11, 11, 11, 11, 11];
    expect(findAboveMaPeriods(
      points.map((p, i) => ({ ...p, risk: risks[i] })),
      ma,
    )).toEqual([{ start: 'd2', end: 'd8' }]);
  });

  it('下穿后隔一个交易日才重新上穿时保持两段，并过滤不足 3 个交易日的区间', () => {
    const risks = [10, 12, 9, 8, 14, 15, 16];
    const ma = [11, 11, 11, 11, 11, 11, 11];
    expect(findAboveMaPeriods(
      points.slice(0, 7).map((p, i) => ({ ...p, risk: risks[i] })),
      ma,
    )).toEqual([{ start: 'd5', end: 'd7' }]);
  });

  it('多个短段经次日拉回合并后达到 3 个交易日时保留', () => {
    const risks = [10, 12, 9, 14, 9, 15, 8, 7];
    const ma = [11, 11, 11, 11, 11, 11, 11, 11];
    expect(findAboveMaPeriods(
      points.map((p, i) => ({ ...p, risk: risks[i] })),
      ma,
    )).toEqual([{ start: 'd2', end: 'd7' }]);
  });

  it('孤立的不足 3 个交易日区间被过滤', () => {
    const risks = [10, 12, 9, 8, 7];
    const ma = [11, 11, 11, 11, 11];
    expect(findAboveMaPeriods(
      points.slice(0, 5).map((p, i) => ({ ...p, risk: risks[i] })),
      ma,
    )).toEqual([]);
  });

  it('尾部仍在上方时延续到最后一个交易日', () => {
    const risks = [9, 12, 13, 14];
    const ma = [11, 11, 11, 11];
    expect(findAboveMaPeriods(
      points.slice(0, 4).map((p, i) => ({ ...p, risk: risks[i] })),
      ma,
    )).toEqual([{ start: 'd2', end: 'd4' }]);
  });

  it('没有上穿时不产生区间，缺失值不触发穿越', () => {
    expect(findAboveMaPeriods(
      points.slice(0, 4).map((p, i) => ({ ...p, risk: [10, 11, 9, 10][i] })),
      [11, 11, 11, 11],
    )).toEqual([]);
    expect(findAboveMaPeriods(
      points.slice(0, 4).map((p, i) => ({ ...p, risk: [10, null, 12, 13][i] })),
      [11, 11, 11, 11],
    )).toEqual([]);
  });
});

describe('findMaCrossEvents', () => {
  it('风控原值上穿 MA10 记为金叉、下穿 MA10 记为死叉', () => {
    const points = [
      { date: 'd1', risk: 9 },
      { date: 'd2', risk: 12 },
      { date: 'd3', risk: 8 },
      { date: 'd4', risk: 8 },
      { date: 'd5', risk: 11 },
    ];
    expect(findMaCrossEvents(
      points,
      [10, 10, 10, 10, 10],
    )).toEqual([
      { date: 'd2', type: 'golden', risk: 12 },
      { date: 'd3', type: 'death', risk: 8 },
      { date: 'd5', type: 'golden', risk: 11 },
    ]);
  });

  it('等于 MA10 不单独触发，触及后上穿/下穿才产生信号', () => {
    expect(findMaCrossEvents(
      [
        { date: 'd1', risk: 10 },
        { date: 'd2', risk: 11 },
        { date: 'd3', risk: 10 },
        { date: 'd4', risk: 9 },
      ],
      [10, 10, 10, 10],
    )).toEqual([
      { date: 'd2', type: 'golden', risk: 11 },
      { date: 'd4', type: 'death', risk: 9 },
    ]);
  });

  it('缺失值和长度不匹配时不产生信号', () => {
    expect(findMaCrossEvents(
      [{ date: 'd1', risk: 9 }, { date: 'd2', risk: null }, { date: 'd3', risk: 12 }],
      [10, 10, 10],
    )).toEqual([]);
    expect(findMaCrossEvents(
      [{ date: 'd1', risk: 9 }, { date: 'd2', risk: 12 }],
      [10],
    )).toEqual([]);
  });
});

describe('macd', () => {
  it('常数序列的 DIF/DEA/柱均为 0，且按预热期输出 null', () => {
    const r = macd(new Array(40).fill(50));
    expect(r.dif.slice(0, 25)).toEqual(new Array(25).fill(null));
    expect(r.dif[25]).toBeCloseTo(0, 10);
    expect(r.dea.slice(0, 33)).toEqual(new Array(33).fill(null));
    expect(r.dea[33]).toBeCloseTo(0, 10);
    expect(r.hist[39]).toBeCloseTo(0, 10);
  });

  it('单调上升序列产生正 DIF 与正 DEA，不含未来数据', () => {
    const vals = Array.from({ length: 50 }, (_, i) => 20 + i);
    const r = macd(vals);
    expect(r.dif[25]).toBeGreaterThan(0);
    expect(r.dea[40]).toBeGreaterThan(0);
    // 截断到前 40 天时，前 40 天的 DIF 应与完整序列完全一致
    expect(macd(vals.slice(0, 40)).dif[39]).toBeCloseTo(r.dif[39] as number, 10);
  });

  it('缺失值跳过并保留 EMA 状态，缺失当日输出 null', () => {
    const vals = new Array(40).fill(50);
    vals[30] = null;
    const r = macd(vals);
    expect(r.dif[30]).toBeNull();
    expect(r.dif[31]).toBeCloseTo(0, 10);
  });
});

describe('findCrossEvents / findCrossPeriods', () => {
  const points = ['d1', 'd2', 'd3', 'd4', 'd5', 'd6', 'd7', 'd8'].map((date) => ({ date, risk: 50 }));
  const fast = [1, 3, 1, 4, 1, 1, 5, 6];
  const slow = [2, 2, 2, 2, 2, 2, 2, 2];

  it('快线上穿慢线记金叉、下穿记死叉，risk 取当日风控原值', () => {
    expect(findCrossEvents(points, fast, slow)).toEqual([
      { date: 'd2', type: 'golden', risk: 50 },
      { date: 'd3', type: 'death', risk: 50 },
      { date: 'd4', type: 'golden', risk: 50 },
      { date: 'd5', type: 'death', risk: 50 },
      { date: 'd7', type: 'golden', risk: 50 },
    ]);
  });

  it('双序列区间与旧均线区间口径一致（次日拉回合并、少于 3 日过滤）', () => {
    expect(findCrossPeriods(points, fast, slow)).toEqual([
      { start: 'd2', end: 'd5' },
    ]);
    expect(findAboveMaPeriods(points.map((p, i) => ({ ...p, risk: fast[i] })), slow)).toEqual(
      findCrossPeriods(points, fast, slow),
    );
  });

  it('长度不匹配或任一序列缺失时不产生信号与区间', () => {
    expect(findCrossEvents(points, fast, [2])).toEqual([]);
    expect(findCrossPeriods(points, [1, null, 3, 4], [2, 2, 2, 2])).toEqual([]);
  });

  it('MACD 零轴过滤只留零轴下金叉与零轴上死叉，被忽略的交叉不改变 holding 状态', () => {
    const dif = [1, -1, null];
    const f = macdZeroAxisFilter(dif);
    expect(f(0, 'golden')).toBe(false);
    expect(f(0, 'death')).toBe(true);
    expect(f(1, 'death')).toBe(false);
    expect(f(1, 'golden')).toBe(true);
    expect(f(2, 'golden')).toBe(false);

    const p = Array.from({ length: 9 }, (_, i) => ({ date: `d${i + 1}`, risk: 50 }));
    const fast = [1, 3, 1, -1, -3, -1, 2, -3, -1];
    const slow = [2, 2, 2, -2, -2, -2, -2, -2, -2];
    const filter = (i: number, type: 'golden' | 'death') => (
      type === 'golden' ? fast[i] < 0 : fast[i] > 0
    );
    expect(findCrossEvents(p, fast, slow, filter)).toEqual([
      { date: 'd3', type: 'death', risk: 50 },
      { date: 'd4', type: 'golden', risk: 50 },
      { date: 'd6', type: 'golden', risk: 50 },
      { date: 'd9', type: 'golden', risk: 50 },
    ]);
    expect(findCrossPeriods(p, fast, slow, filter)).toEqual([
      { start: 'd4', end: 'd9' },
    ]);
  });
});

describe('keepLastConsecutiveCrossEvents', () => {
  it('连续金叉只保留最后一个金叉，连续死叉只保留最后一个死叉', () => {
    const events = [
      { date: 'd1', type: 'golden' as const, risk: 10 },
      { date: 'd2', type: 'golden' as const, risk: 12 },
      { date: 'd3', type: 'death' as const, risk: 60 },
      { date: 'd4', type: 'death' as const, risk: 58 },
      { date: 'd5', type: 'death' as const, risk: 55 },
      { date: 'd6', type: 'golden' as const, risk: 9 },
    ];
    expect(keepLastConsecutiveCrossEvents(events)).toEqual([
      { date: 'd2', type: 'golden', risk: 12 },
      { date: 'd5', type: 'death', risk: 55 },
      { date: 'd6', type: 'golden', risk: 9 },
    ]);
  });

  it('空数组与已交替序列保持不变', () => {
    expect(keepLastConsecutiveCrossEvents([])).toEqual([]);
    const alternating = [
      { date: 'd1', type: 'golden' as const, risk: 10 },
      { date: 'd2', type: 'death' as const, risk: 60 },
    ];
    expect(keepLastConsecutiveCrossEvents(alternating)).toEqual(alternating);
  });
});

describe('findCrossPeriodsFromEvents', () => {
  it('阶段区间与折叠后的标记信号同源，首个死叉被忽略、末尾金叉延续至末日', () => {
    const points = Array.from({ length: 10 }, (_, i) => ({ date: `d${i + 1}`, risk: 50 }));
    const rawEvents = [
      { date: 'd1', type: 'death' as const, risk: 50 },
      { date: 'd2', type: 'golden' as const, risk: 50 },
      { date: 'd3', type: 'golden' as const, risk: 50 },
      { date: 'd5', type: 'death' as const, risk: 50 },
      { date: 'd6', type: 'death' as const, risk: 50 },
      { date: 'd8', type: 'golden' as const, risk: 50 },
    ];
    const folded = keepLastConsecutiveCrossEvents(rawEvents);
    expect(folded).toEqual([
      { date: 'd1', type: 'death', risk: 50 },
      { date: 'd3', type: 'golden', risk: 50 },
      { date: 'd6', type: 'death', risk: 50 },
      { date: 'd8', type: 'golden', risk: 50 },
    ]);
    expect(findCrossPeriodsFromEvents(points, folded)).toEqual([
      { start: 'd3', end: 'd6' },
      { start: 'd8', end: 'd10' },
    ]);
  });

  it('沿用次日拉回合并与少于 3 个交易日过滤', () => {
    const points = Array.from({ length: 8 }, (_, i) => ({ date: `d${i + 1}`, risk: 50 }));
    const events = [
      { date: 'd2', type: 'golden' as const, risk: 50 },
      { date: 'd3', type: 'death' as const, risk: 50 },
      { date: 'd4', type: 'golden' as const, risk: 50 },
      { date: 'd5', type: 'death' as const, risk: 50 },
      { date: 'd7', type: 'golden' as const, risk: 50 },
    ];
    expect(findCrossPeriodsFromEvents(points, events)).toEqual([
      { start: 'd2', end: 'd5' },
    ]);
    expect(findCrossPeriodsFromEvents(points, [])).toEqual([]);
  });
});

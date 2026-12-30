import { describe, expect, it } from 'vitest';
import { findAboveMaPeriods, findMaCrossEvents, movingAverage } from '../marketRiskMa';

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

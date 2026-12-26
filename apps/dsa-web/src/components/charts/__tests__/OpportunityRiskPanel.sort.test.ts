import { describe, expect, it } from 'vitest';
import {
  compareLossRatio,
  favRowDefaultCmp,
} from '../../../utils/opportunityRiskSort';

const makeRow = (
  code: string,
  lossTotal: number,
  segTotal: number,
  riseReturns: number[] = [],
) => ({
  fav: { code, market: 'A' as const, name: code, addedAt: 0 },
  cells: riseReturns.length
    ? {
        all: { rise: riseReturns[0] ?? null, fall: null },
        cyb: { rise: riseReturns[1] ?? null, fall: null },
        star: { rise: riseReturns[2] ?? null, fall: null },
      }
    : {},
  lossTotal,
  segTotal,
  lossByBoard: {},
});

describe('机会风险收藏/Top 榜亏损时段排序', () => {
  it('按亏损时段占个股总时段比例从低到高排序，而非绝对亏损时段数', () => {
    const fewerLossHigherRatio = makeRow('A', 1, 3);
    const moreLossLowerRatio = makeRow('B', 2, 10);

    expect(compareLossRatio(moreLossLowerRatio, fewerLossHigherRatio)).toBeLessThan(0);
    expect(compareLossRatio(fewerLossHigherRatio, moreLossLowerRatio)).toBeGreaterThan(0);
    const sorted = [fewerLossHigherRatio, moreLossLowerRatio].sort(compareLossRatio);
    expect(sorted.map((r) => r.fav.code)).toEqual(['B', 'A']);
  });

  it('占比相同视为相等，默认排序再按三板块当前分段收益均值降序', () => {
    const lowerReturn = makeRow('LOW', 1, 2, [1, 1, 1]);
    const higherReturn = makeRow('HIGH', 2, 4, [5, 5, 5]);

    expect(compareLossRatio(lowerReturn, higherReturn)).toBe(0);
    expect(favRowDefaultCmp(higherReturn, lowerReturn, 'rise')).toBeLessThan(0);
    expect([lowerReturn, higherReturn].sort((a, b) => favRowDefaultCmp(a, b, 'rise')).map((r) => r.fav.code))
      .toEqual(['HIGH', 'LOW']);
  });

  it('无数据（总时段为 0）的行始终排在最后', () => {
    const noData = makeRow('EMPTY', 0, 0);
    const valid = makeRow('VALID', 2, 3);

    expect(compareLossRatio(valid, noData)).toBeLessThan(0);
    expect(compareLossRatio(noData, valid)).toBeGreaterThan(0);
    expect(favRowDefaultCmp(valid, noData, 'rise')).toBeLessThan(0);
    expect([noData, valid].sort((a, b) => favRowDefaultCmp(a, b, 'rise')).map((r) => r.fav.code))
      .toEqual(['VALID', 'EMPTY']);
  });
});

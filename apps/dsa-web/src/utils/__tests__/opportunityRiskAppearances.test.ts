import { describe, expect, it } from 'vitest';
import type { OpriskRiseRankingsResponse } from '../../api/publicFund';
import {
  collectOpriskTopProfitRatios,
  opriskRankViewData,
  pickHighestScoredProfitTop,
  type OpriskRankProfitTop,
} from '../opportunityRiskAppearances';

describe('opriskRankViewData', () => {
  it('胜率模式切换为 win_rate_items，收益模式保持原数据', () => {
    const data = {
      boards: [{
        windows: [{
          key: '3y',
          items: [{ code: '600519', name: '贵州茅台', market: 'A' }],
          win_rate_items: [{ code: '000001', name: '平安银行', market: 'A' }],
        }],
      }],
    } as unknown as OpriskRiseRankingsResponse;

    expect(opriskRankViewData(data, 'return')).toBe(data);
    expect(opriskRankViewData(data, 'win_rate')?.boards[0].windows[0].items)
      .toEqual([{ code: '000001', name: '平安银行', market: 'A' }]);
    expect(opriskRankViewData(null, 'win_rate')).toBeNull();
  });
});

describe('pickHighestScoredProfitTop', () => {
  const topItem = (
    code: string, rank: number, avgProfitPct: number,
  ): OpriskRankProfitTop => ({
    key: `A:${code}`,
    code,
    market: 'A',
    name: code,
    count: 1,
    rank,
    avgProfitPct,
  });

  it('在盈利时段占比 TOP5 中按当前评分选最高，同分按代码升序', () => {
    const top = [
      topItem('600519', 1, 100),
      topItem('000002', 2, 80),
      topItem('000001', 3, 70),
    ];
    const scores = new Map([
      ['A:600519', 80],
      ['A:000002', 95],
      ['A:000001', 95],
    ]);

    const pick = pickHighestScoredProfitTop(top, scores);

    expect(pick?.code).toBe('000001');
    expect(pick?.score).toBe(95);
    expect(pick?.rank).toBe(3);
  });

  it('跳过没有当前评分的榜单成员', () => {
    const top = [topItem('600519', 1, 100), topItem('000001', 2, 50)];
    const scores = new Map([['A:600519', 88]]);

    expect(pickHighestScoredProfitTop(top, scores)?.code).toBe('600519');
    expect(pickHighestScoredProfitTop(top, new Map())).toBeNull();
  });
});

describe('collectOpriskTopProfitRatios 指定板块', () => {
  it('按板块单独统计平均盈利时段占比 TOP5，不混入其他板块', () => {
    const seg = (pct: number) => ({ start: '2026-01-01', end: '2026-01-02', pct });
    const item = (code: string, name: string, pcts: number[]) => ({
      code,
      name,
      market: 'A',
      pct: 10,
      days: pcts.length,
      segs_total: pcts.length,
      win_rate: 80,
      segments: pcts.map(seg),
    });
    const data = {
      boards: [
        {
          board: 'cyb',
          windows: [{
            key: '3y',
            items: [item('600519', '贵州茅台', [1, 1]), item('000001', '平安银行', [1, -1])],
          }],
        },
        {
          board: 'star',
          windows: [{
            key: '3y',
            items: [item('300750', '宁德时代', [1, 1])],
          }],
        },
      ],
    } as unknown as OpriskRiseRankingsResponse;

    expect(collectOpriskTopProfitRatios(data, 'cyb').map((x) => x.code))
      .toEqual(['600519', '000001']);
    expect(collectOpriskTopProfitRatios(data, 'star').map((x) => x.code))
      .toEqual(['300750']);
    expect(collectOpriskTopProfitRatios(data)).toHaveLength(3);
  });
});

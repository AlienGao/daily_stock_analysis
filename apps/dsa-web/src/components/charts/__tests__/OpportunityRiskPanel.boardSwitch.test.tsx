import { act, fireEvent, render, screen } from '@testing-library/react';
import { beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import type { KdjBreadthPoint, KdjBreadthResponse } from '../../../api/publicFund';

const apiMocks = vi.hoisted(() => ({
  fetchKdjBreadth: vi.fn(),
  fetchOpriskRiseRankings: vi.fn(),
  fetchStockPeriodSeries: vi.fn(),
  fetchTopMovers: vi.fn(),
  searchOverlaySymbols: vi.fn(),
}));

vi.mock('../../../api/publicFund', () => apiMocks);

const echartsMocks = vi.hoisted(() => {
  const chart = {
    setOption: vi.fn(),
    on: vi.fn(),
    resize: vi.fn(),
    getOption: vi.fn(() => ({ dataZoom: [{}], xAxis: [{ data: [] }] })),
  };
  return {
    chart,
    use: vi.fn(),
    init: vi.fn(() => chart),
    getInstanceByDom: vi.fn(() => null),
  };
});

vi.mock('echarts/core', () => echartsMocks);
vi.mock('echarts/charts', () => ({ LineChart: {} }));
vi.mock('echarts/components', () => ({
  GridComponent: {},
  DataZoomComponent: {},
  TooltipComponent: {},
  LegendComponent: {},
  MarkAreaComponent: {},
  MarkPointComponent: {},
}));
vi.mock('echarts/renderers', () => ({ CanvasRenderer: {} }));

import OpportunityRiskPanel from '../OpportunityRiskPanel';
import {
  collectOpriskTopAppearances,
  collectOpriskTopProfitRatios,
} from '../../../utils/opportunityRiskAppearances';

const DATES = ['2026-12-20', '2026-12-21', '2026-12-22', '2026-12-23', '2026-12-24', '2026-12-25'];
const OVER_PCT = [1, 1, 1, 4, 4, 4];

function makePoint(date: string, overPct: number, shClose: number): KdjBreadthPoint {
  return {
    date,
    over_pct: overPct,
    under_pct: 1,
    over_pctile_1y: null,
    under_pctile_1y: null,
    over_n: 1,
    under_n: 1,
    stock_n: 100,
    sh_close: shClose,
    sh_pct: 0,
    cyb_close: null,
  };
}

function makeBreadth(board: string, shClose: number[]): KdjBreadthResponse {
  return {
    latest_date: DATES[DATES.length - 1],
    stock_n: 100,
    market_state: '中性',
    rating: '逢低布局',
    score: 50,
    note: board,
    points: DATES.map((date, i) => makePoint(date, OVER_PCT[i], shClose[i])),
  };
}

const allResponse = makeBreadth('all', [100, 100, 100, 110, 110, 110]); // 上升段 +10%
const cybResponse = makeBreadth('cyb', [200, 200, 200, 250, 250, 250]); // 上升段 +25%

beforeAll(() => {
  Object.defineProperty(window, 'matchMedia', {
    writable: true,
    value: (query: string) => ({
      matches: false,
      media: query,
      onchange: null,
      addListener: vi.fn(),
      removeListener: vi.fn(),
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
      dispatchEvent: vi.fn(),
    }),
  });
  class ResizeObserverMock {
    observe() {}
    unobserve() {}
    disconnect() {}
  }
  vi.stubGlobal('ResizeObserver', ResizeObserverMock);
  Element.prototype.scrollIntoView = vi.fn();
});

beforeEach(() => {
  vi.clearAllMocks();
  localStorage.clear();
  echartsMocks.getInstanceByDom.mockReturnValue(null);
  echartsMocks.init.mockReturnValue(echartsMocks.chart);
  apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
    latest_date: '2026-12-25',
    limit_a: 10,
    limit_hk: 5,
    boards: [],
  });
});

describe('机会风险面板板块切换', () => {
  it('新板块数据未回来前不再沿用旧板块数据展示统计卡', async () => {
    let resolveCyb!: (value: KdjBreadthResponse) => void;
    apiMocks.fetchKdjBreadth.mockImplementation((board: string) => {
      if (board === 'all') return Promise.resolve(allResponse);
      return new Promise<KdjBreadthResponse>((resolve) => { resolveCyb = resolve; });
    });

    const view = render(<OpportunityRiskPanel />);

    // 初始（全市场）展示 10% 的上升段指数累计涨幅
    expect(await screen.findByText('上升段指数累计涨幅')).toBeInTheDocument();
    expect(screen.getByText('+10.00%')).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: '创业板' }));

    // 新板块 data 仍在加载：不能继续用全市场的 +10.00% 冒充创业板口径
    expect(screen.queryByText('上升段指数累计涨幅')).not.toBeInTheDocument();
    expect(screen.getAllByText(/计算中/).length).toBeGreaterThan(0);

    await act(async () => {
      resolveCyb(cybResponse);
    });

    // 创业板数据到达后再展示对应口径的累计涨幅
    expect(await screen.findByText('上升段指数累计涨幅')).toBeInTheDocument();
    expect(screen.getByText('+25.00%')).toBeInTheDocument();
    expect(screen.queryByText('+10.00%')).not.toBeInTheDocument();
    view.unmount();
  });
});

describe('上升段累计收益排行出现次数统计', () => {
  it('全榜统计取前五，同次数按平均收益/胜率综合分排序，A 股/港股代码互不合并', () => {
    const item = (code: string, name: string, pct: number, market: 'A' | 'HK' = 'A') => ({
      code, name, market, pct, win_rate: pct, days: 1, segs_total: 1, segments: [],
    });
    const data = {
      boards: [{
        windows: [
          { items: [item('000001', '甲', 10), item('000002', '乙', 20), item('000003', '丙', 30), item('000005', '戊', 1)] },
          { items: [item('000001', '甲', 5), item('000002', '乙', 50), item('000004', '丁', 60)] },
          { items: [item('000001', '甲', 1), item('000003', '丙', 90), item('000001', '甲港', 99, 'HK')] },
        ],
      }],
    } as unknown as Parameters<typeof collectOpriskTopAppearances>[0];

    const top = collectOpriskTopAppearances(data);
    expect(top.map((x) => [x.code, x.count, x.rank, x.market])).toEqual([
      ['000001', 3, 1, 'A'],
      ['000003', 2, 2, 'A'],
      ['000002', 2, 3, 'A'],
      ['000001', 1, 4, 'HK'],
      ['000004', 1, 5, 'A'],
    ]);

  });
});

describe('上升段累计收益排行点击叠加', () => {
  it('点击排行个股叠加到主图；已有叠加时用新点击的标的替换', async () => {
    apiMocks.fetchKdjBreadth.mockResolvedValue(allResponse);
    apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
      latest_date: DATES[DATES.length - 1],
      limit_a: 10,
      limit_hk: 5,
      boards: [{
        board: 'all',
        label: '全市场',
        windows: [{
          key: '1y',
          label: '1年',
          start: DATES[0],
          end: DATES[DATES.length - 1],
          items: [
            { code: '600519', name: '贵州茅台', market: 'A', pct: 1, days: 1, segs_total: 1, segments: [] },
            { code: '000001', name: '平安银行', market: 'A', pct: 2, days: 1, segs_total: 1, segments: [] },
          ],
        }],
      }],
    });
    apiMocks.fetchStockPeriodSeries.mockImplementation(async (code: string) => ({
      code,
      name: code === '600519' ? '贵州茅台' : '平安银行',
      market: 'A' as const,
      points: [
        { date: DATES[0], close: 1 },
        { date: DATES[DATES.length - 1], close: 2 },
      ],
    }));

    render(<OpportunityRiskPanel />);

    const maotaiButton = await screen.findByRole('button', { name: /贵州茅台/ });
    await act(async () => {
      fireEvent.click(maotaiButton);
    });
    expect(apiMocks.fetchStockPeriodSeries).toHaveBeenLastCalledWith('600519', DATES[0], DATES[DATES.length - 1], 'A');
    expect(Element.prototype.scrollIntoView).toHaveBeenCalledWith({ behavior: 'smooth', block: 'center' });
    expect(await screen.findByDisplayValue('贵州茅台')).toBeInTheDocument();

    const pinganButton = await screen.findByRole('button', { name: /平安银行/ });
    await act(async () => {
      fireEvent.click(pinganButton);
    });
    expect(apiMocks.fetchStockPeriodSeries).toHaveBeenLastCalledWith('000001', DATES[0], DATES[DATES.length - 1], 'A');
    expect(await screen.findByDisplayValue('平安银行')).toBeInTheDocument();
  });
});

describe('上升段累计收益排行平均盈利时段占比统计', () => {
  it('按每次上榜的盈利时段占比取算术平均，剔除 1月/3月/1年 维度并排除无有效上升段的记录', () => {
    const seg = (pct: number) => ({ start: '2026-01-01', end: '2026-01-02', pct });
    const item = (code: string, name: string, pcts: number[], pct = 0) => ({
      code, name, market: 'A', pct, days: pcts.length, segs_total: pcts.length,
      segments: pcts.map(seg),
    });
    const data = {
      boards: [{
        windows: [
          { key: '1m', items: [item('000004', '丁', [1])] },
          { key: '3m', items: [item('000005', '戊', [1])] },
          { key: '1y', items: [item('000001', '甲', [1, -1]), item('000002', '乙', [1]), item('000003', '丙', [])] },
          { key: '3y', items: [item('000001', '甲', [1, 1, 1], 20), item('000002', '乙', [1], 50)] },
        ],
      }],
    } as unknown as Parameters<typeof collectOpriskTopAppearances>[0];

    const top = collectOpriskTopProfitRatios(data);
    expect(top.map((x) => [x.code, x.rank, x.count, x.avgProfitPct])).toEqual([
      ['000002', 1, 1, 100],
      ['000001', 2, 1, 100],
    ]);
  });
});

describe('上升段累计收益排行 收益/胜率榜单与排序', () => {
  it('可在收益榜/胜率榜内按收益或胜率交叉排序', async () => {
    apiMocks.fetchKdjBreadth.mockResolvedValue(allResponse);
    apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
      latest_date: DATES[DATES.length - 1],
      limit_a: 10,
      limit_hk: 5,
      snapshot_version: 2,
      boards: [{
        board: 'all',
        label: '全市场',
        windows: [{
          key: '1y',
          label: '1年',
          start: DATES[0],
          end: DATES[DATES.length - 1],
          items: [
            { code: '600519', name: '贵州茅台', market: 'A', pct: 50, days: 1, segs_total: 1, win_rate: 50, segments: [] },
            { code: '600036', name: '招商银行', market: 'A', pct: 30, days: 1, segs_total: 1, win_rate: 90, segments: [] },
          ],
          win_rate_items: [
            { code: '000001', name: '平安银行', market: 'A', pct: 5, days: 2, segs_total: 2, win_rate: 100, segments: [] },
            { code: '601318', name: '中国平安', market: 'A', pct: 60, days: 2, segs_total: 2, win_rate: 90, segments: [] },
          ],
        }],
      }],
    });

    const chipOrder = () => screen.getAllByRole('button').map((b) => b.textContent ?? '')
      .filter((t) => t.includes('平安银行') || t.includes('中国平安') || t.includes('贵州茅台') || t.includes('招商银行'));

    render(<OpportunityRiskPanel />);

    expect(await screen.findByText('收益榜 · 按累计收益排行（高 → 低）')).toBeInTheDocument();
    expect(screen.getByText('+50.00%')).toBeInTheDocument();
    expect(screen.queryByText('平安银行')).toBeNull();

    fireEvent.click(screen.getByRole('button', { name: /^胜率$/ }));
    expect(await screen.findByText('胜率榜 · 按胜率排行（高 → 低）')).toBeInTheDocument();
    expect(screen.getAllByText('平安银行').length).toBeGreaterThan(0);
    expect(chipOrder()[0]).toContain('平安银行');
    expect(chipOrder()[1]).toContain('中国平安');

    fireEvent.click(screen.getByRole('button', { name: /^按收益$/ }));
    expect(await screen.findByText('胜率榜 · 按累计收益排行（高 → 低）')).toBeInTheDocument();
    expect(chipOrder()[0]).toContain('中国平安');
    expect(chipOrder()[1]).toContain('平安银行');

    fireEvent.click(screen.getByRole('button', { name: /^收益$/ }));
    expect(await screen.findByText('收益榜 · 按累计收益排行（高 → 低）')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /^按胜率$/ }));
    expect(await screen.findByText('收益榜 · 按胜率排行（高 → 低）')).toBeInTheDocument();
    expect(chipOrder()[0]).toContain('招商银行');
    expect(chipOrder()[1]).toContain('贵州茅台');
  });
});

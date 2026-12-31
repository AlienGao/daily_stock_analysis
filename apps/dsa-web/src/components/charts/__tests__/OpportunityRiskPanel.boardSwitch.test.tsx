import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import type { KdjBreadthPoint, KdjBreadthResponse } from '../../../api/publicFund';

const expandRankings = () => {
  fireEvent.click(screen.getByRole('button', { name: /展开排行/ }));
};

const apiMocks = vi.hoisted(() => ({
  fetchKdjBreadth: vi.fn(),
  fetchOpriskScorePercentiles: vi.fn(),
  fetchOpriskRiseRankings: vi.fn(),
  fetchOpriskStrategySummaries: vi.fn(),
  fetchStockKdjScoresLatest: vi.fn(),
  fetchStockPeriodSeries: vi.fn(),
  fetchTopMovers: vi.fn(),
  searchOverlaySymbols: vi.fn(),
}));
const hkStockApiMocks = vi.hoisted(() => ({ list: vi.fn() }));

vi.mock('../../../api/publicFund', () => apiMocks);
vi.mock('../../../api/hkMonitor', () => ({ hkStockApi: hkStockApiMocks }));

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
vi.mock('echarts/charts', () => ({ LineChart: {}, ScatterChart: {} }));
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
  apiMocks.fetchOpriskStrategySummaries.mockResolvedValue({
    latest_date: '2026-12-25',
    window_start: DATES[0],
    any_board_rising: false,
    rising_boards: [],
    strategies: [],
  });
  apiMocks.fetchOpriskScorePercentiles.mockResolvedValue({
    latest_date: '2026-12-25',
    start: DATES[0],
    end: DATES[DATES.length - 1],
    items: [],
  });
  apiMocks.fetchStockKdjScoresLatest.mockResolvedValue({
    latest_date: '2026-12-25',
    total: 0,
    items: [],
  });
  hkStockApiMocks.list.mockResolvedValue({
    trade_date: '20261228',
    total: 0,
    items: [],
  });
  apiMocks.fetchTopMovers.mockResolvedValue({ items: [], hkItems: [] });
});

describe('机会风险面板板块切换', () => {
  it('新板块数据未回来前不再沿用旧板块数据展示统计卡', async () => {
    const pending: Record<string, (value: KdjBreadthResponse) => void> = {};
    apiMocks.fetchKdjBreadth.mockImplementation((board: string) => {
      if (board === 'all') return Promise.resolve(allResponse);
      return new Promise<KdjBreadthResponse>((resolve) => { pending[board] = resolve; });
    });

    const view = render(<OpportunityRiskPanel />);

    // 本用例断言历史回测口径下的 +10%/+25%，固定切到历史回测 Tab，避免默认 Tab 变化影响
    fireEvent.click(await screen.findByRole('tab', { name: '历史回测时段' }));
    // 初始（全市场）展示 10% 的上升段指数累计涨幅
    expect(await screen.findByText('上升段指数累计涨幅')).toBeInTheDocument();
    expect(screen.getByText('+10.00%')).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: '创业板' }));

    // 新板块 data 仍在加载：不能继续用全市场的 +10.00% 冒充创业板口径
    expect(screen.queryByText('上升段指数累计涨幅')).not.toBeInTheDocument();
    expect(screen.getAllByText(/计算中/).length).toBeGreaterThan(0);

    await act(async () => {
      pending.cyb(cybResponse);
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
    expandRankings();

    const maotaiButton = await screen.findByRole('button', { name: /贵州茅台/ });
    await act(async () => {
      fireEvent.click(maotaiButton);
    });
    expect(apiMocks.fetchStockPeriodSeries).toHaveBeenLastCalledWith('600519', DATES[0], DATES[DATES.length - 1], 'A', true);
    expect(Element.prototype.scrollIntoView).toHaveBeenCalledWith({ behavior: 'smooth', block: 'center' });
    expect(await screen.findByDisplayValue('贵州茅台')).toBeInTheDocument();

    const pinganButton = await screen.findByRole('button', { name: /平安银行/ });
    await act(async () => {
      fireEvent.click(pinganButton);
    });
    expect(apiMocks.fetchStockPeriodSeries).toHaveBeenLastCalledWith('000001', DATES[0], DATES[DATES.length - 1], 'A', true);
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
      snapshot_version: 7,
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
    expandRankings();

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

describe('机会风险因果口径风险上升提示', () => {
  it('仅因果判定为风险上升的板块进入轮播提示，高分但未因果上升不展示', async () => {
    const hotAll = makeBreadth('all', [100, 100, 100, 110, 110, 110]);
    hotAll.score = 85;
    hotAll.causal_rising = true;
    hotAll.points[hotAll.points.length - 1].over_pct = 6; // prev=4 → 风险上升
    const hotCyb = makeBreadth('cyb', [200, 200, 200, 250, 250, 250]);
    hotCyb.score = 90;
    hotCyb.causal_rising = true; // 风险与上日持平 → 黄色
    const notRisingStar = makeBreadth('star', [300, 300, 300, 300, 300, 300]);
    notRisingStar.score = 99;
    notRisingStar.causal_rising = false; // 分数再高也不展示

    apiMocks.fetchKdjBreadth.mockImplementation((board: string) => {
      if (board === 'all') return Promise.resolve(hotAll);
      if (board === 'cyb') return Promise.resolve(hotCyb);
      return Promise.resolve(notRisingStar);
    });

    render(<OpportunityRiskPanel />);

    const banner = await screen.findByRole('status');
    expect(banner).toHaveTextContent('全市场 综合评价 85 / 100');
    expect(banner).toHaveTextContent('风险值较上一交易日上升 +2.00pct');
    expect(banner).toHaveStyle({ backgroundColor: '#dc2626' });
    expect(screen.getByText('1/2')).toBeInTheDocument();
    expect(screen.queryByText(/科创板 综合评价/)).not.toBeInTheDocument();
  });

  it('三板块均未因果上升时不展示提示，即使综合评价 >=80', async () => {
    const hotAll = makeBreadth('all', [100, 100, 100, 110, 110, 110]);
    hotAll.score = 92;
    hotAll.causal_rising = false;
    apiMocks.fetchKdjBreadth.mockImplementation((board: string) => (
      Promise.resolve(board === 'all' ? hotAll : makeBreadth(board, [200, 200, 200, 200, 200, 200]))
    ));

    render(<OpportunityRiskPanel />);
    await waitFor(() => expect(apiMocks.fetchKdjBreadth).toHaveBeenCalled());
    expect(screen.queryByRole('status')).not.toBeInTheDocument();
  });

  it('无因果风险上升时，当前风险低于区间历史启动点中位数且机会高于中位数也会显示轮播', async () => {
    const triggerAll = makeBreadth('all', [100, 100, 100, 110, 110, 110]);
    triggerAll.score = 85;
    triggerAll.causal_rising = false;
    const over = [10, 10, 10, 15, 15, 5];
    triggerAll.points.forEach((p, i) => {
      p.over_pct = over[i];
      p.under_pct = i === triggerAll.points.length - 1 ? 20 : 1;
    });
    apiMocks.fetchKdjBreadth.mockImplementation((board: string) => {
      if (board === 'all') return Promise.resolve(triggerAll);
      return Promise.resolve(makeBreadth(board, [200, 200, 200, 250, 250, 250]));
    });

    render(<OpportunityRiskPanel />);

    const banner = await screen.findByRole('status');
    expect(banner).toHaveTextContent('全市场 综合评价 85 / 100');
    expect(banner).not.toHaveTextContent('风险值较上一交易日上升');
  });

  it('风险低于中位数但机会不高于中位数时不显示轮播（新条件需同时满足）', async () => {
    const riskOnlyAll = makeBreadth('all', [100, 100, 100, 110, 110, 110]);
    riskOnlyAll.score = 85;
    riskOnlyAll.causal_rising = false;
    const over = [10, 10, 10, 15, 15, 5];
    riskOnlyAll.points.forEach((p, i) => {
      p.over_pct = over[i];
      p.under_pct = 1;
    });
    apiMocks.fetchKdjBreadth.mockImplementation((board: string) => (
      Promise.resolve(board === 'all' ? riskOnlyAll : makeBreadth(board, [200, 200, 200, 250, 250, 250]))
    ));

    render(<OpportunityRiskPanel />);
    await waitFor(() => expect(apiMocks.fetchKdjBreadth).toHaveBeenCalled());
    expect(screen.queryByRole('status')).not.toBeInTheDocument();
  });
});

describe('机会风险风险值与机会值卡片历史启动点统计', () => {
  it('展示所选区间历史回测启动点中位数、中位数分位及当前值距中位数', async () => {
    apiMocks.fetchKdjBreadth.mockResolvedValue(allResponse);

    render(<OpportunityRiskPanel />);
    await screen.findByText('上升段指数累计涨幅');

    expect(await screen.findByText('历史启动点中位数 1.00% · 中位数分位 25.0%')).toBeInTheDocument();
    expect(screen.getByText('历史启动点中位数 1.00% · 中位数分位 50.0%')).toBeInTheDocument();
    expect(screen.getByText((_, el) => el?.textContent === '当前值距中位数 +3.00pct')).toBeInTheDocument();
    expect(screen.getByText((_, el) => el?.textContent === '当前值距中位数 0.00pct')).toBeInTheDocument();
  });
});

describe('机会风险启动点中位数口径', () => {
  const MEDIAN_DATES = [
    '2026-12-01', '2026-12-02', '2026-12-03', '2026-12-04', '2026-12-07',
    '2026-12-08', '2026-12-09', '2026-12-10', '2026-12-11', '2026-12-14',
    '2026-12-15', '2026-12-16', '2026-12-17', '2026-12-18', '2026-12-21',
    '2026-12-22', '2026-12-23', '2026-12-24',
  ];
  // 上升段起点为 [0, 7, 13]，对应风险值 [1, 1, 3]：均值 1.67%，中位数 1.00%。
  const MEDIAN_OVER = [1, 1, 1, 5, 5, 5, 1, 1, 1, 6, 6, 6, 3, 3, 3, 7, 7, 1.2];
  // 三个起点的综合评分 [20, 90, 90]：评分均值 66.67，评分中位数 90；当前评分 85。
  const MEDIAN_PERCENTILES = MEDIAN_DATES.map(() => ({ over: 50, under: 50 }));
  MEDIAN_PERCENTILES[0] = { over: 100, under: 40 };
  MEDIAN_PERCENTILES[7] = { over: 0, under: 80 };
  MEDIAN_PERCENTILES[13] = { over: 0, under: 80 };
  MEDIAN_PERCENTILES[17] = { over: 0, under: 70 };

  const makeMedianFixture = () => {
    const response = makeBreadth('all', MEDIAN_DATES.map((_, i) => 100 + i));
    response.points = MEDIAN_DATES.map((date, i) => ({
      ...makePoint(date, MEDIAN_OVER[i], 100 + i),
      under_pct: i === MEDIAN_DATES.length - 1 ? 10 : 1,
      over_pctile_1y: MEDIAN_PERCENTILES[i].over,
      under_pctile_1y: MEDIAN_PERCENTILES[i].under,
    }));
    response.latest_date = MEDIAN_DATES[MEDIAN_DATES.length - 1];
    response.score = 85;
    response.causal_rising = false;
    return response;
  };

  it('当前风险低于均值但高于中位数时不因新条件显示轮播', async () => {
    const medianAll = makeMedianFixture();
    apiMocks.fetchKdjBreadth.mockImplementation((board: string) => (
      Promise.resolve(
        board === 'all'
          ? medianAll
          : makeBreadth(board, [200, 200, 200, 200, 200, 200]),
      )
    ));

    render(<OpportunityRiskPanel />);
    await screen.findByText('上升段指数累计涨幅');
    await waitFor(() => expect(apiMocks.fetchKdjBreadth).toHaveBeenCalledWith('star'));

    expect(screen.queryByRole('status')).not.toBeInTheDocument();
  });

  it('卡片展示启动点中位数与中位数分位，而非启动点均值与平均分位', async () => {
    apiMocks.fetchKdjBreadth.mockResolvedValue(makeMedianFixture());

    render(<OpportunityRiskPanel />);
    await screen.findByText('上升段指数累计涨幅');

    expect(await screen.findByText('历史启动点中位数 1.00% · 中位数分位 16.7%')).toBeInTheDocument();
    expect(screen.getByText('历史启动点中位数 1.00% · 中位数分位 47.2%')).toBeInTheDocument();
    expect(screen.getByText((_, el) => el?.textContent === '当前值距中位数 +0.20pct')).toBeInTheDocument();
    expect(screen.getByText((_, el) => el?.textContent === '当前值距中位数 +9.00pct')).toBeInTheDocument();
  });

  it('指数卡展示历史启动点中位数评分与当前评分差距', async () => {
    apiMocks.fetchKdjBreadth.mockResolvedValue(makeMedianFixture());

    render(<OpportunityRiskPanel />);
    await screen.findByText('上升段指数累计涨幅');

    expect(await screen.findByText('历史启动点中位数评分 90分')).toBeInTheDocument();
    expect(screen.getByText((_, el) => el?.textContent === '当前评分距中位数 -5分')).toBeInTheDocument();
  });
});

describe('机会风险个股评分排行抽屉', () => {
  it('全量候选按较上一交易日评分升降分表，默认评分降序，点击可叠加或跳转', async () => {
    const item = (code: string, name: string, market: 'A' | 'HK', pct: number) => ({
      code, name, market, pct, days: 1, segs_total: 1, win_rate: 80, segments: [],
    });
    const scoreItem = (
      code: string, name: string, market: 'A' | 'HK', score: number, previous: number,
      trend: number, opportunity: number, overheat: number,
    ) => ({
      code, name, market, score,
      previous_score: previous, score_change: score - previous,
      trend_score: trend, opportunity_score: opportunity, overheat_score: overheat,
      return_rank: true, win_rate_rank: false,
    });
    apiMocks.fetchKdjBreadth.mockResolvedValue(allResponse);
    apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
      latest_date: DATES[DATES.length - 1],
      limit_a: 10,
      limit_hk: 5,
      snapshot_version: 7,
      boards: [{
        board: 'all',
        label: '全市场',
        windows: [{
          key: '1y',
          label: '1年',
          start: DATES[0],
          end: DATES[DATES.length - 1],
          items: [item('600519', '贵州茅台', 'A', 50), item('000001', '平安银行', 'A', 30), item('00700', '腾讯控股', 'HK', 20)],
          win_rate_items: [item('000002', '万科A', 'A', 10), item('600519', '贵州茅台', 'A', 40), item('09988', '阿里巴巴', 'HK', 15)],
        }],
      }],
      score_ranking: [
        {
          code: '600519', name: '贵州茅台', market: 'A', score: 95,
          trend_score: 100, opportunity_score: 92, overheat_score: 0,
          return_rank: true, win_rate_rank: true,
        },
        {
          code: '000001', name: '平安银行', market: 'A', score: 93,
          trend_score: 0, opportunity_score: 88, overheat_score: 20,
          return_rank: true, win_rate_rank: false,
        },
        {
          code: '09988', name: '阿里巴巴', market: 'HK', score: 91,
          trend_score: 60, opportunity_score: 0, overheat_score: 30,
          return_rank: false, win_rate_rank: true,
        },
        {
          code: '000002', name: '万科A', market: 'A', score: 88,
          trend_score: 0, opportunity_score: 0, overheat_score: 0,
          return_rank: false, win_rate_rank: true,
        },
        {
          code: '00700', name: '腾讯控股', market: 'HK', score: 85,
          trend_score: 20, opportunity_score: 70, overheat_score: 50,
          return_rank: true, win_rate_rank: false,
        },
      ],
      score_ranking_all: [
        scoreItem('00700', '腾讯控股', 'HK', 85, 90, 20, 70, 50),
        scoreItem('600519', '贵州茅台', 'A', 95, 92, 100, 92, 0),
        scoreItem('00005', '汇丰控股', 'HK', 70, 80, 0, 60, 0),
        scoreItem('000003', '宁德时代', 'A', 96, 90, 50, 96, 0),
        scoreItem('000002', '万科A', 'A', 88, 88, 0, 0, 0),
        scoreItem('09988', '阿里巴巴', 'HK', 91, 89, 60, 0, 30),
        scoreItem('000001', '平安银行', 'A', 93, 95, 0, 88, 20),
      ],
      score_date_a: '2026-12-25',
      score_date_hk: '20261228',
    });
    apiMocks.fetchStockPeriodSeries.mockImplementation(async (code: string, _start: string, _end: string, market: 'A' | 'HK') => ({
      code,
      name: code,
      market,
      points: [
        { date: DATES[0], close: 1 },
        { date: DATES[DATES.length - 1], close: 2 },
      ],
    }));
    apiMocks.fetchOpriskScorePercentiles.mockResolvedValue({
      latest_date: DATES[DATES.length - 1],
      start: DATES[0],
      end: DATES[DATES.length - 1],
      items: [
        { code: '000003', market: 'A', score_percentile: 66.7 },
        { code: '600519', market: 'A', score_percentile: 90.0 },
        { code: '09988', market: 'HK', score_percentile: 80.0 },
        { code: '00700', market: 'HK', score_percentile: 33.3 },
        { code: '00005', market: 'HK', score_percentile: 25.0 },
        { code: '000001', market: 'A', score_percentile: 40.0 },
      ],
    });
    const onJumpToStock = vi.fn();
    const onJumpToHk = vi.fn();

    render(<OpportunityRiskPanel onJumpToStock={onJumpToStock} onJumpToHk={onJumpToHk} />);
    expandRankings();

    await screen.findByText('全榜出现次数 TOP5：');
    // 评分榜入选用股在排行区提前显示奖杯标记（奖杯仍按 A 股前 5 + 港股前 3）
    expect(await screen.findAllByTitle('评分榜上榜')).toHaveLength(3);
    expect(apiMocks.fetchStockPeriodSeries).not.toHaveBeenCalled();

    fireEvent.click(screen.getByTitle('个股评分排行'));
    const drawer = (await screen.findByText('个股评分排行（较上一交易日）')).closest('.ant-drawer') as HTMLElement | null;
    expect(drawer).not.toBeNull();
    const view = within(drawer!);
    expect(view.getByText('相比上一交易日，评分上升排行')).toBeInTheDocument();
    expect(view.getByText('相比上一交易日，评分下降排行')).toBeInTheDocument();
    expect(drawer!.querySelectorAll('.ant-table')).toHaveLength(2);
    expect(view.getAllByText('3 只')).toHaveLength(2);
    expect(view.getAllByText('趋势/机会/过热').length).toBeGreaterThanOrEqual(2);
    expect(view.getAllByText('上一交易日评分').length).toBeGreaterThanOrEqual(2);
    expect(view.getAllByText('评分变化').length).toBeGreaterThanOrEqual(2);
    expect(view.getAllByText('A股 2026-12-25').length).toBeGreaterThanOrEqual(2);
    expect(view.getAllByText('港股 2026-12-28').length).toBeGreaterThanOrEqual(2);
    expect(view.getAllByText('分数分位').length).toBeGreaterThanOrEqual(2);
    expect(view.getAllByText('近1年分位').length).toBeGreaterThanOrEqual(2);
    expect(view.queryByText('全市场')).not.toBeInTheDocument();
    expect(view.queryByText('亏损时段')).not.toBeInTheDocument();
    expect(view.queryByText('万科A')).not.toBeInTheDocument();
    expect(view.getAllByText(/A 股 2026-12-25 .* 港股 2026-12-28/)).toHaveLength(1);

    const rowButtons = view.getAllByTitle('点击叠加该个股并定位到机会风险曲线');
    expect(rowButtons).toHaveLength(6);
    expect(rowButtons.map((b) => (b.textContent ?? '').replace(/\s+/g, ' '))).toEqual([
      expect.stringContaining('宁德时代'), expect.stringContaining('贵州茅台'), expect.stringContaining('阿里巴巴'),
      expect.stringContaining('平安银行'), expect.stringContaining('腾讯控股'), expect.stringContaining('汇丰控股'),
    ]);
    const rowOf = (name: string) => {
      const button = rowButtons.find((b) => (b.textContent ?? '').includes(name));
      expect(button).toBeTruthy();
      return button!.closest('tr') as HTMLElement;
    };
    const cellOf = (name: string, idx: number) => within(rowOf(name)).getAllByRole('cell')[idx];
    expect(cellOf('宁德时代', 2)).toHaveTextContent('90');
    expect(cellOf('宁德时代', 3)).toHaveTextContent('+6');
    expect(cellOf('宁德时代', 4)).toHaveTextContent('96');
    await waitFor(() => expect(cellOf('宁德时代', 5)).toHaveTextContent('66.7%'));
    expect(cellOf('贵州茅台', 5)).toHaveTextContent('90.0%');
    expect(cellOf('平安银行', 5)).toHaveTextContent('40.0%');
    expect(apiMocks.fetchOpriskScorePercentiles).toHaveBeenCalledWith(
      DATES[0], DATES[DATES.length - 1], 'history',
    );
    expect(cellOf('宁德时代', 1)).toHaveTextContent('趋势 50');
    expect(cellOf('宁德时代', 1)).toHaveTextContent('机会 96');
    expect(cellOf('宁德时代', 1)).not.toHaveTextContent('过热');
    expect(cellOf('贵州茅台', 3)).toHaveTextContent('+3');
    expect(cellOf('平安银行', 3)).toHaveTextContent('-2');
    expect(cellOf('平安银行', 1)).not.toHaveTextContent('趋势');
    expect(cellOf('腾讯控股', 1)).toHaveTextContent('过热 50');
    expect(cellOf('阿里巴巴', 1)).not.toHaveTextContent('机会');
    expect(cellOf('汇丰控股', 1)).toHaveTextContent('机会 60');
    expect(cellOf('汇丰控股', 1)).not.toHaveTextContent('趋势');
    expect(cellOf('汇丰控股', 1)).not.toHaveTextContent('过热');

    const seriesCallsBefore = apiMocks.fetchStockPeriodSeries.mock.calls.length;
    fireEvent.click(rowButtons.find((b) => (b.textContent ?? '').includes('贵州茅台'))!);
    expect(onJumpToStock).not.toHaveBeenCalled();
    expect(apiMocks.fetchStockPeriodSeries.mock.calls.length).toBeGreaterThan(seriesCallsBefore);
    expect(apiMocks.fetchStockPeriodSeries).toHaveBeenLastCalledWith('600519', DATES[0], DATES[DATES.length - 1], 'A', true);
    expect(Element.prototype.scrollIntoView).toHaveBeenCalledWith({ behavior: 'smooth', block: 'center' });

    fireEvent.click(screen.getByTitle('个股评分排行'));
    const reopened = within((await screen.findByText('个股评分排行（较上一交易日）')).closest('.ant-drawer') as HTMLElement);
    const maotaiRow = reopened.getAllByTitle('点击叠加该个股并定位到机会风险曲线')
      .find((b) => (b.textContent ?? '').includes('贵州茅台'))!.closest('tr') as HTMLElement;
    fireEvent.click(within(maotaiRow).getByLabelText('点击前往个股全量'));
    expect(onJumpToStock).toHaveBeenCalledWith('600519');

    fireEvent.click(screen.getByTitle('个股评分排行'));
    const reopenedHk = within((await screen.findByText('个股评分排行（较上一交易日）')).closest('.ant-drawer') as HTMLElement);
    const aliRow = reopenedHk.getAllByTitle('点击叠加该个股并定位到机会风险曲线')
      .find((b) => (b.textContent ?? '').includes('阿里巴巴'))!.closest('tr') as HTMLElement;
    fireEvent.click(within(aliRow).getByLabelText('点击前往港股通监控'));
    expect(onJumpToHk).toHaveBeenCalledWith('09988');
  });

  it('评分排行支持按代码、名称、拼音筛选个股', async () => {
    const lastDate = DATES[DATES.length - 1];
    const scoreItem = (
      code: string, name: string, market: 'A' | 'HK', score: number, previous: number,
    ) => ({
      code,
      name,
      market,
      score,
      previous_score: previous,
      score_change: score - previous,
      trend_score: 0,
      opportunity_score: 0,
      overheat_score: 0,
      return_rank: true,
      win_rate_rank: false,
    });
    apiMocks.fetchKdjBreadth.mockResolvedValue(allResponse);
    apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
      latest_date: lastDate,
      limit_a: 10,
      limit_hk: 5,
      snapshot_version: 7,
      boards: [],
      score_ranking_all: [
        scoreItem('600519', '贵州茅台', 'A', 96, 90),
        scoreItem('300750', '宁德时代', 'A', 94, 90),
        scoreItem('000001', '平安银行', 'A', 92, 95),
        scoreItem('00700', '腾讯控股', 'HK', 91, 93),
        scoreItem('000088', '盐 田 港', 'A', 89, 94),
      ],
      score_date_a: lastDate,
      score_date_hk: '20261228',
    });

    render(<OpportunityRiskPanel />);
    await screen.findByText('上升段指数累计涨幅');
    fireEvent.click(screen.getByTitle('个股评分排行'));

    const drawer = (await screen.findByText('个股评分排行（较上一交易日）'))
      .closest('.ant-drawer') as HTMLElement | null;
    expect(drawer).not.toBeNull();
    const view = within(drawer!);
    await view.findByText('贵州茅台');
    expect(view.getByText('2 只')).toBeInTheDocument();
    expect(view.getByText('3 只')).toBeInTheDocument();

    const search = view.getByLabelText('搜索评分排行个股');
    const rowNames = () => view.queryAllByTitle('点击叠加该个股并定位到机会风险曲线')
      .map((button) => (button.textContent ?? '').replace(/\s+/g, ' '));
    const searchFor = (value: string) => fireEvent.change(search, { target: { value } });

    searchFor('600519');
    await waitFor(() => expect(rowNames()).toHaveLength(1));
    expect(rowNames()[0]).toContain('贵州茅台');
    expect(view.getByText('1 / 2 只')).toBeInTheDocument();
    expect(view.getByText('0 / 3 只')).toBeInTheDocument();

    searchFor('茅台');
    await waitFor(() => expect(rowNames()).toHaveLength(1));
    expect(rowNames()[0]).toContain('贵州茅台');

    searchFor('GZMT');
    await waitFor(() => expect(rowNames()).toHaveLength(1));
    expect(rowNames()[0]).toContain('贵州茅台');

    searchFor('ningdeshidai');
    await waitFor(() => expect(rowNames()).toHaveLength(1));
    expect(rowNames()[0]).toContain('宁德时代');

    searchFor('txkg');
    await waitFor(() => expect(rowNames()).toHaveLength(1));
    expect(rowNames()[0]).toContain('腾讯控股');

    searchFor('银行');
    await waitFor(() => expect(rowNames()).toHaveLength(1));
    expect(rowNames()[0]).toContain('平安银行');

    searchFor('盐田港');
    await waitFor(() => expect(rowNames()).toHaveLength(1));
    expect(rowNames()[0]).toContain('盐 田 港');

    searchFor('不存在的股票');
    expect(await view.findByText('未找到匹配「不存在的股票」的个股')).toBeInTheDocument();
    expect(rowNames()).toHaveLength(0);

    searchFor('');
    await waitFor(() => expect(rowNames()).toHaveLength(5));
    expect(view.getByText('2 只')).toBeInTheDocument();
    expect(view.getByText('3 只')).toBeInTheDocument();
  });

  it('搜索可命中评分持平的候选个股并单独展示', async () => {
    const lastDate = DATES[DATES.length - 1];
    const scoreItem = (
      code: string, name: string, score: number, previous: number,
    ) => ({
      code,
      name,
      market: 'A' as const,
      score,
      previous_score: previous,
      score_change: score - previous,
      trend_score: 0,
      opportunity_score: 0,
      overheat_score: 0,
      return_rank: true,
      win_rate_rank: false,
    });
    apiMocks.fetchKdjBreadth.mockResolvedValue(allResponse);
    apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
      latest_date: lastDate,
      limit_a: 10,
      limit_hk: 5,
      snapshot_version: 7,
      boards: [],
      score_ranking_all: [
        scoreItem('300461', '田中精机', 31, 31),
        scoreItem('600519', '贵州茅台', 96, 90),
        scoreItem('000001', '平安银行', 92, 95),
      ],
      score_date_a: lastDate,
      score_date_hk: '20261228',
    });

    render(<OpportunityRiskPanel />);
    await screen.findByText('上升段指数累计涨幅');
    fireEvent.click(screen.getByTitle('个股评分排行'));
    const drawer = (await screen.findByText('个股评分排行（较上一交易日）'))
      .closest('.ant-drawer') as HTMLElement | null;
    expect(drawer).not.toBeNull();
    const view = within(drawer!);
    await view.findByText('贵州茅台');
    expect(drawer!.querySelectorAll('.ant-table')).toHaveLength(2);
    expect(view.queryByText('田中精机')).not.toBeInTheDocument();

    fireEvent.change(view.getByLabelText('搜索评分排行个股'), { target: { value: '300461' } });
    expect(await view.findByText('相比上一交易日，评分持平')).toBeInTheDocument();
    expect(view.getByText('田中精机')).toBeInTheDocument();
    expect(view.getByText('1 / 1 只')).toBeInTheDocument();
    expect(view.queryByText(/未找到匹配/)).not.toBeInTheDocument();
  });

  it('分数分位列支持降序、升序并恢复默认排序', async () => {
    const lastDate = DATES[DATES.length - 1];
    const scoreItem = (
      code: string, name: string, market: 'A' | 'HK', score: number, previous: number,
    ) => ({
      code,
      name,
      market,
      score,
      previous_score: previous,
      score_change: score - previous,
      trend_score: 0,
      opportunity_score: 0,
      overheat_score: 0,
      return_rank: true,
      win_rate_rank: false,
    });
    apiMocks.fetchKdjBreadth.mockResolvedValue(allResponse);
    apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
      latest_date: lastDate,
      limit_a: 10,
      limit_hk: 5,
      snapshot_version: 7,
      boards: [],
      score_ranking_all: [
        scoreItem('600519', '贵州茅台', 'A', 96, 90),
        scoreItem('300750', '宁德时代', 'A', 95, 90),
        scoreItem('09988', '阿里巴巴', 'HK', 91, 88),
        scoreItem('00981', '中芯国际', 'HK', 90, 82),
        scoreItem('000001', '平安银行', 'A', 93, 95),
        scoreItem('00700', '腾讯控股', 'HK', 85, 93),
      ],
      score_date_a: lastDate,
      score_date_hk: '20261228',
    });
    apiMocks.fetchOpriskScorePercentiles.mockResolvedValue({
      latest_date: lastDate,
      start: DATES[0],
      end: lastDate,
      items: [
        { code: '600519', market: 'A', score_percentile: 40.0 },
        { code: '300750', market: 'A', score_percentile: 90.0 },
        { code: '09988', market: 'HK', score_percentile: 70.0 },
        { code: '000001', market: 'A', score_percentile: 20.0 },
        { code: '00700', market: 'HK', score_percentile: 80.0 },
      ],
    });

    render(<OpportunityRiskPanel />);
    await screen.findByText('上升段指数累计涨幅');
    fireEvent.click(screen.getByTitle('个股评分排行'));

    const drawer = (await screen.findByText('个股评分排行（较上一交易日）'))
      .closest('.ant-drawer') as HTMLElement | null;
    expect(drawer).not.toBeNull();
    const view = within(drawer!);
    await view.findByText('90.0%');

    const tables = drawer!.querySelectorAll('.ant-table');
    const rowNames = (table: Element) => within(table as HTMLElement)
      .getAllByTitle('点击叠加该个股并定位到机会风险曲线')
      .map((button) => button.querySelector('.truncate')?.textContent?.trim() ?? '');
    const upRows = () => rowNames(tables[0]);
    const downRows = () => rowNames(tables[1]);
    const clickPercentileHeader = (table: Element) => {
      const header = Array.from(table.querySelectorAll('thead th'))
        .find((th) => (th.textContent ?? '').includes('分数分位')) as HTMLElement;
      fireEvent.click(header);
    };

    expect(upRows()).toEqual(['贵州茅台', '宁德时代', '阿里巴巴', '中芯国际']);
    expect(downRows()).toEqual(['平安银行', '腾讯控股']);

    clickPercentileHeader(tables[0]);
    await waitFor(() => {
      expect(upRows()).toEqual(['宁德时代', '阿里巴巴', '贵州茅台', '中芯国际']);
    });

    clickPercentileHeader(tables[0]);
    await waitFor(() => {
      expect(upRows()).toEqual(['中芯国际', '贵州茅台', '阿里巴巴', '宁德时代']);
    });

    clickPercentileHeader(tables[0]);
    await waitFor(() => {
      expect(upRows()).toEqual(['贵州茅台', '宁德时代', '阿里巴巴', '中芯国际']);
    });

    clickPercentileHeader(tables[1]);
    await waitFor(() => {
      expect(downRows()).toEqual(['腾讯控股', '平安银行']);
    });
    expect(upRows()).toEqual(['贵州茅台', '宁德时代', '阿里巴巴', '中芯国际']);
  });

  it('分数分位的时间范围跟随主图当前所选区间', async () => {
    const rangeDates = ['2025-01-01', '2025-06-01', '2025-11-01', '2025-12-01', '2025-12-25'];
    const lastDate = rangeDates[rangeDates.length - 1];
    apiMocks.fetchKdjBreadth.mockResolvedValue({
      ...allResponse,
      latest_date: lastDate,
      points: rangeDates.map((date, i) => ({
        ...makePoint(date, 1, 100 + i * 10),
        over_pctile_1y: 50,
        under_pctile_1y: 50,
      })),
    });
    apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
      latest_date: lastDate,
      limit_a: 10,
      limit_hk: 5,
      boards: [{
        board: 'all',
        label: '全市场',
        windows: [{
          key: '1y',
          label: '1年',
          start: '2025-01-01',
          end: lastDate,
          items: [{
            code: '600519', name: '贵州茅台', market: 'A', pct: 10,
            days: 1, segs_total: 1, win_rate: 100, segments: [],
          }],
          win_rate_items: [],
        }],
      }],
      score_ranking_all: [{
        code: '600519', name: '贵州茅台', market: 'A', score: 96,
        previous_score: 90, score_change: 6,
        trend_score: 50, opportunity_score: 96, overheat_score: 0,
        return_rank: true, win_rate_rank: false,
      }],
      score_date_a: lastDate,
      score_date_hk: lastDate,
    });
    apiMocks.fetchOpriskScorePercentiles.mockImplementation(
      async (start: string, end: string) => ({
        latest_date: lastDate,
        start,
        end,
        items: [{ code: '600519', market: 'A' as const, score_percentile: 88.8 }],
      }),
    );

    render(<OpportunityRiskPanel />);
    expandRankings();
    await waitFor(() => expect(apiMocks.fetchKdjBreadth).toHaveBeenCalledWith('all'));
    await screen.findByText('全榜出现次数 TOP5：');

    fireEvent.click(screen.getByRole('button', { name: '3月' }));
    fireEvent.click(screen.getByTitle('个股评分排行'));
    await waitFor(() => {
      expect(apiMocks.fetchOpriskScorePercentiles).toHaveBeenLastCalledWith(
        '2025-11-01', lastDate, 'history',
      );
    });
    expect((await screen.findAllByText('近3月分位')).length).toBeGreaterThanOrEqual(2);

    fireEvent.click(screen.getByRole('button', { name: '全量' }));
    await waitFor(() => {
      expect(apiMocks.fetchOpriskScorePercentiles).toHaveBeenLastCalledWith(
        rangeDates[0], lastDate, 'history',
      );
    });
    expect(screen.getAllByText('全量分位').length).toBeGreaterThanOrEqual(2);
  });
});

describe('机会风险个股评分排行顶部策略卡片', () => {
  it('展示四套固定策略的最近上升段选股与策略级近一年业绩、rank 和收益×胜率比重', async () => {
    const strategy = (
      key: string,
      board: 'cyb' | 'star',
      board_label: string,
      mode: 'return' | 'win_rate',
      mode_label: string,
      code: string,
      name: string,
      score: number,
      top5_rank: number,
      year: {
        return_pct: number;
        win_rate: number;
        product: number;
        rank: number;
        weight_pct: number;
      },
    ) => ({
      key,
      board,
      board_label,
      mode,
      mode_label,
      segments: [
        {
          start: '2026-06-01', end: '2026-06-15',
          code: '600000', name: '浦发银行', market: 'A',
          score: 60, top5_rank: 5, avg_profit_ratio: 80.0, stage_return_pct: 1.0,
        },
        {
          start: DATES[0], end: DATES[DATES.length - 1],
          code, name, market: 'A', score, top5_rank,
          avg_profit_ratio: 50.0, stage_return_pct: 2.0,
        },
      ],
      year: {
        return_pct: year.return_pct,
        win_rate: year.win_rate,
        product: year.product,
        segments_count: 10,
        valid_segments_count: 10,
        rank: year.rank,
        weight_pct: year.weight_pct,
      },
    });
    apiMocks.fetchKdjBreadth.mockResolvedValue(allResponse);
    apiMocks.fetchOpriskStrategySummaries.mockResolvedValue({
      latest_date: DATES[DATES.length - 1],
      window_start: DATES[0],
      any_board_rising: true,
      rising_boards: ['cyb'],
      strategies: [
        strategy('cyb-return', 'cyb', '创业板', 'return', '收益榜', '000001', '平安银行', 95, 2, {
          return_pct: 44, win_rate: 100, product: 44, rank: 1, weight_pct: 73.3,
        }),
        strategy('cyb-win', 'cyb', '创业板', 'win_rate', '胜率榜', '09988', '阿里巴巴', 99, 2, {
          return_pct: 20, win_rate: 80, product: 16, rank: 2, weight_pct: 26.7,
        }),
        strategy('star-return', 'star', '科创板', 'return', '收益榜', '300750', '宁德时代', 91, 2, {
          return_pct: -4, win_rate: 50, product: -2, rank: 3, weight_pct: 0,
        }),
        strategy('star-win', 'star', '科创板', 'win_rate', '胜率榜', '002594', '比亚迪', 93, 2, {
          return_pct: -20, win_rate: 40, product: -8, rank: 4, weight_pct: 0,
        }),
      ],
    });

    render(<OpportunityRiskPanel />);
    await screen.findByText('上升段指数累计涨幅');
    // 收起状态下四张策略卡片也展示完整数据，不需要先打开评分抽屉。
    expect(apiMocks.fetchOpriskStrategySummaries).toHaveBeenCalledWith('history');
    expect(await screen.findByText('+44.00%')).toBeInTheDocument();
    fireEvent.click(screen.getByTitle('个股评分排行'));
    const drawer = (await screen.findByText('个股评分排行（较上一交易日）'))
      .closest('.ant-drawer') as HTMLElement | null;
    expect(drawer).not.toBeNull();
    const view = within(drawer!);
    const banner = await view.findByTestId('score-profit-top-picks');
    const b = within(banner);

    expect(b.getByText('创业板处于上升段，默认展示上升段选股')).toBeInTheDocument();
    expect(await b.findByText('平安银行')).toBeInTheDocument();
    expect(b.getByText('95分')).toBeInTheDocument();
    expect(await b.findByText('阿里巴巴')).toBeInTheDocument();
    expect(b.getByText('99分')).toBeInTheDocument();
    expect(await b.findByText('宁德时代')).toBeInTheDocument();
    expect(b.getByText('91分')).toBeInTheDocument();
    expect(await b.findByText('比亚迪')).toBeInTheDocument();
    expect(b.getByText('93分')).toBeInTheDocument();
    expect(b.getByText('创业板 · 收益榜 · 平均盈利时段占比 TOP5')).toBeInTheDocument();
    expect(b.getByText('创业板 · 胜率榜 · 平均盈利时段占比 TOP5')).toBeInTheDocument();
    expect(b.getByText('科创板 · 收益榜 · 平均盈利时段占比 TOP5')).toBeInTheDocument();
    expect(b.getByText('科创板 · 胜率榜 · 平均盈利时段占比 TOP5')).toBeInTheDocument();
    expect(b.getAllByText('榜内第 2 名')).toHaveLength(4);
    expect(b.getAllByText('平均盈利时段占比 50.0%')).toHaveLength(4);
    expect(b.getAllByText('最近上升段 2026-12-20 → 2026-12-25')).toHaveLength(4);
    // 卡片只展示最近上升段选出的个股，不应再按当前快照或个股自身区间行情重算。
    expect(b.queryByText('浦发银行')).not.toBeInTheDocument();
    expect(apiMocks.fetchOpriskStrategySummaries).toHaveBeenCalledTimes(1);
    expect(apiMocks.fetchStockPeriodSeries).not.toHaveBeenCalled();

    const pinganCard = b.getByRole('button', { name: '叠加 创业板 收益榜 平安银行 到机会风险曲线' });
    expect(await within(pinganCard).findByText('#1')).toBeInTheDocument();
    expect(within(pinganCard).getByText('+44.00%')).toBeInTheDocument();
    expect(within(pinganCard).getByText('胜率 100.0%')).toBeInTheDocument();
    expect(within(pinganCard).getByText('收益×胜率 44.00')).toBeInTheDocument();
    expect(within(pinganCard).getByText('比重 73.3%')).toBeInTheDocument();
    const alibabaCard = b.getByRole('button', { name: '叠加 创业板 胜率榜 阿里巴巴 到机会风险曲线' });
    expect(await within(alibabaCard).findByText('#2')).toBeInTheDocument();
    expect(within(alibabaCard).getByText('收益×胜率 16.00')).toBeInTheDocument();
    expect(within(alibabaCard).getByText('比重 26.7%')).toBeInTheDocument();
    const catlCard = b.getByRole('button', { name: '叠加 科创板 收益榜 宁德时代 到机会风险曲线' });
    expect(await within(catlCard).findByText('#3')).toBeInTheDocument();
    expect(within(catlCard).getByText('-4.00%')).toBeInTheDocument();
    expect(within(catlCard).getByText('胜率 50.0%')).toBeInTheDocument();
    expect(within(catlCard).getByText('收益×胜率 -2.00')).toBeInTheDocument();
    expect(within(catlCard).getByText('比重 0.0%')).toBeInTheDocument();
    const bydCard = b.getByRole('button', { name: '叠加 科创板 胜率榜 比亚迪 到机会风险曲线' });
    expect(await within(bydCard).findByText('#4')).toBeInTheDocument();
    expect(within(bydCard).getByText('比重 0.0%')).toBeInTheDocument();
    const rankBadges = [1, 2, 3, 4].map((rank) => (
      b.getByLabelText(`四卡排名第 ${rank} 名`) as HTMLElement
    ));
    expect(new Set(rankBadges.map((badge) => badge.style.color)).size).toBe(4);
    expect(new Set(rankBadges.map((badge) => badge.style.backgroundColor)).size).toBe(4);

    fireEvent.mouseEnter(pinganCard);
    const tooltipTitle = await screen.findByText('近一年上升段选股明细');
    const tooltip = tooltipTitle.closest('.ant-tooltip') as HTMLElement | null;
    expect(tooltip).not.toBeNull();
    const tooltipView = within(tooltip!);
    expect(tooltipView.getByText('浦发银行')).toBeInTheDocument();
    expect(tooltipView.getByText('2026-06-01 → 2026-06-15')).toBeInTheDocument();
    expect(tooltipView.getByText('+1.00%')).toBeInTheDocument();
    expect(tooltipView.getByText('2026-12-20 → 2026-12-25')).toBeInTheDocument();
    expect(tooltipView.getByText('+2.00%')).toBeInTheDocument();
    expect(tooltip!.textContent!.indexOf('平安银行'))
      .toBeLessThan(tooltip!.textContent!.indexOf('浦发银行'));

    fireEvent.click(pinganCard);
    await waitFor(() => {
      expect(apiMocks.fetchStockPeriodSeries).toHaveBeenLastCalledWith(
        '000001', DATES[0], DATES[DATES.length - 1], 'A', true,
      );
    });
  });

  it('无板块处于上升段时默认展示最新最高分，并可手动切换到上升段选股', async () => {
    const latestItem = (code: string, name: string) => ({
      code,
      name,
      market: 'A',
      pct: 10,
      days: 1,
      segs_total: 1,
      win_rate: 100,
      segments: [{ start: '2026-01-01', end: '2026-01-02', pct: 1 }],
    });
    const scoreItem = (code: string, name: string, score: number) => ({
      code,
      name,
      market: 'A',
      score,
      previous_score: score,
      score_change: 0,
      trend_score: 0,
      opportunity_score: 0,
      overheat_score: 0,
      return_rank: true,
      win_rate_rank: false,
    });
    const strategy = (
      key: string,
      board: 'cyb' | 'star',
      board_label: string,
      mode: 'return' | 'win_rate',
      mode_label: string,
      code: string,
      name: string,
      score: number,
      top5_rank: number,
    ) => ({
      key,
      board,
      board_label,
      mode,
      mode_label,
      segments: [{
        start: DATES[0], end: DATES[DATES.length - 1],
        code, name, market: 'A', score, top5_rank,
        avg_profit_ratio: 50.0, stage_return_pct: 2.0,
      }],
      year: {
        return_pct: 10, win_rate: 100, product: 10, segments_count: 1,
        valid_segments_count: 1, rank: 1, weight_pct: 25,
      },
    });
    apiMocks.fetchKdjBreadth.mockResolvedValue(allResponse);
    apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
      latest_date: DATES[DATES.length - 1],
      limit_a: 10,
      limit_hk: 5,
      snapshot_version: 7,
      score_date_a: DATES[DATES.length - 1],
      score_date_hk: DATES[DATES.length - 1],
      boards: [
        {
          board: 'cyb',
          label: '创业板',
          windows: [{
            key: '3y', label: '3年', start: DATES[0], end: DATES[DATES.length - 1],
            items: [latestItem('600519', '贵州茅台')],
            win_rate_items: [latestItem('000002', '万科A')],
          }],
        },
        {
          board: 'star',
          label: '科创板',
          windows: [{
            key: '3y', label: '3年', start: DATES[0], end: DATES[DATES.length - 1],
            items: [latestItem('600036', '招商银行')],
            win_rate_items: [latestItem('601318', '中国平安')],
          }],
        },
      ],
      score_ranking_all: [
        scoreItem('600519', '贵州茅台', 99),
        scoreItem('000002', '万科A', 98),
        scoreItem('600036', '招商银行', 97),
        scoreItem('601318', '中国平安', 96),
      ],
    });
    apiMocks.fetchOpriskStrategySummaries.mockResolvedValue({
      latest_date: DATES[DATES.length - 1],
      window_start: DATES[0],
      any_board_rising: false,
      rising_boards: [],
      strategies: [
        strategy('cyb-return', 'cyb', '创业板', 'return', '收益榜', '000001', '平安银行', 95, 2),
        strategy('cyb-win', 'cyb', '创业板', 'win_rate', '胜率榜', '09988', '阿里巴巴', 99, 2),
        strategy('star-return', 'star', '科创板', 'return', '收益榜', '300750', '宁德时代', 91, 2),
        strategy('star-win', 'star', '科创板', 'win_rate', '胜率榜', '002594', '比亚迪', 93, 2),
      ],
    });

    render(<OpportunityRiskPanel />);
    await screen.findByText('上升段指数累计涨幅');
    fireEvent.click(screen.getByTitle('个股评分排行'));
    const drawer = (await screen.findByText('个股评分排行（较上一交易日）'))
      .closest('.ant-drawer') as HTMLElement | null;
    expect(drawer).not.toBeNull();
    const view = within(drawer!);
    const banner = await view.findByTestId('score-profit-top-picks');
    const b = within(banner);

    expect(await b.findByText('贵州茅台')).toBeInTheDocument();
    expect(b.getByText('99分')).toBeInTheDocument();
    expect(b.getByText('万科A')).toBeInTheDocument();
    expect(b.getByText('招商银行')).toBeInTheDocument();
    expect(b.getByText('中国平安')).toBeInTheDocument();
    expect(b.getByText('当前无板块处于上升段，默认展示最新最高分')).toBeInTheDocument();
    expect(b.getAllByText('最新最高分 · 当前评分（评分日 2026-12-25）')).toHaveLength(4);
    expect(b.queryByText('平安银行')).not.toBeInTheDocument();

    fireEvent.click(b.getByText('上升段选股', { exact: true }));
    expect(await b.findByText('平安银行')).toBeInTheDocument();
    expect(b.getByText('阿里巴巴')).toBeInTheDocument();
    expect(b.getByText('宁德时代')).toBeInTheDocument();
    expect(b.getByText('比亚迪')).toBeInTheDocument();
    expect(b.queryByText('贵州茅台')).not.toBeInTheDocument();
    expect(b.getAllByText('最近上升段 2026-12-20 → 2026-12-25')).toHaveLength(4);

    fireEvent.click(b.getByText('最新最高分', { exact: true }));
    expect(await b.findByText('贵州茅台')).toBeInTheDocument();
    expect(b.queryByText('平安银行')).not.toBeInTheDocument();
    expect(b.getByRole('button', { name: '叠加 创业板 收益榜 贵州茅台 到机会风险曲线' }))
      .toBeInTheDocument();
  });

  it('评分候选、分数分位与最新最高分随历史/因果口径切换', async () => {
    const lastDate = DATES[DATES.length - 1];
    const scoreItem = (code: string, name: string, score: number, previous: number) => ({
      code,
      name,
      market: 'A',
      score,
      previous_score: previous,
      score_change: score - previous,
      trend_score: 0,
      opportunity_score: score,
      overheat_score: 0,
      return_rank: true,
      win_rate_rank: false,
    });
    const boardsFor = (code: string, name: string) => ['cyb', 'star'].map((board) => ({
      board,
      label: board === 'cyb' ? '创业板' : '科创板',
      windows: [{
        key: '3y',
        label: '3年',
        start: DATES[0],
        end: lastDate,
        items: [{
          code,
          name,
          market: 'A',
          pct: 10,
          days: 1,
          segs_total: 1,
          win_rate: 100,
          segments: [{ start: DATES[0], end: lastDate, pct: 1 }],
        }],
        win_rate_items: [],
      }],
    }));
    apiMocks.fetchKdjBreadth.mockResolvedValue(allResponse);
    apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
      latest_date: lastDate,
      limit_a: 10,
      limit_hk: 5,
      snapshot_version: 10,
      boards: boardsFor('600519', '历史高分'),
      causal_boards: boardsFor('300750', '因果高分'),
      score_ranking: [scoreItem('600519', '历史候选', 70, 60)],
      score_ranking_all: [scoreItem('600519', '历史候选', 70, 60)],
      causal_score_ranking: [scoreItem('300750', '因果候选', 80, 70)],
      causal_score_ranking_all: [scoreItem('300750', '因果候选', 80, 70)],
      score_date_a: lastDate,
      score_date_hk: '20261228',
    });
    apiMocks.fetchOpriskStrategySummaries.mockImplementation(async (mode: string) => ({
      latest_date: lastDate,
      segment_mode: mode,
      any_board_rising: false,
      rising_boards: [],
      strategies: [],
    }));
    apiMocks.fetchOpriskScorePercentiles.mockImplementation(
      async (start: string, end: string, mode: string) => ({
        latest_date: lastDate,
        start,
        end,
        items: [{
          code: mode === 'causal' ? '300750' : '600519',
          market: 'A' as const,
          score_percentile: 88.8,
        }],
      }),
    );

    render(<OpportunityRiskPanel />);
    await screen.findByText('上升段指数累计涨幅');
    fireEvent.click(screen.getByTitle('个股评分排行'));
    const drawer = (await screen.findByText('个股评分排行（较上一交易日）'))
      .closest('.ant-drawer') as HTMLElement | null;
    expect(drawer).not.toBeNull();
    const view = within(drawer!);
    const banner = await view.findByTestId('score-profit-top-picks');
    const b = within(banner);

    expect(await view.findByText('因果候选')).toBeInTheDocument();
    expect(view.queryByText('历史候选')).not.toBeInTheDocument();
    expect(b.getByRole('button', { name: '叠加 创业板 收益榜 因果高分 到机会风险曲线' }))
      .toBeInTheDocument();
    expect(b.queryByText('历史高分')).not.toBeInTheDocument();
    expect(apiMocks.fetchOpriskStrategySummaries).toHaveBeenLastCalledWith('causal');
    expect(apiMocks.fetchOpriskScorePercentiles).toHaveBeenLastCalledWith(
      DATES[0], lastDate, 'causal',
    );
    await waitFor(() => expect(view.getAllByText('88.8%').length).toBeGreaterThan(0));

    fireEvent.click(screen.getByRole('tab', { name: '历史回测时段', hidden: true }));

    await waitFor(() => {
      expect(apiMocks.fetchOpriskStrategySummaries).toHaveBeenLastCalledWith('history');
      expect(apiMocks.fetchOpriskScorePercentiles).toHaveBeenLastCalledWith(
        DATES[0], lastDate, 'history',
      );
    });
    expect(await view.findByText('历史候选')).toBeInTheDocument();
    await waitFor(() => expect(view.queryByText('因果候选')).not.toBeInTheDocument());
    expect(await b.findByRole('button', { name: '叠加 创业板 收益榜 历史高分 到机会风险曲线' }))
      .toBeInTheDocument();
    expect(b.queryByText('因果高分')).not.toBeInTheDocument();
  });

  it('上升段选股与策略业绩按历史/因果口径分别请求与展示', async () => {
    const lastDate = DATES[DATES.length - 1];
    const strategyFor = (mode: 'history' | 'causal') => {
      const code = mode === 'causal' ? '300750' : '600519';
      const name = mode === 'causal' ? '因果选股' : '历史选股';
      return {
        latest_date: lastDate,
        segment_mode: mode,
        any_board_rising: true,
        rising_boards: ['cyb'],
        strategies: [{
          key: 'cyb-return',
          board: 'cyb',
          board_label: '创业板',
          mode: 'return',
          mode_label: '收益榜',
          segments: [{
            start: DATES[0],
            end: lastDate,
            code,
            name,
            market: 'A',
            score: 80,
            top5_rank: 1,
            avg_profit_ratio: 50,
            stage_return_pct: 1,
          }],
          year: {
            return_pct: 10,
            win_rate: 100,
            product: 10,
            segments_count: 1,
            valid_segments_count: 1,
            rank: 1,
            weight_pct: 100,
          },
        }],
      };
    };
    apiMocks.fetchKdjBreadth.mockResolvedValue(allResponse);
    apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
      latest_date: lastDate,
      limit_a: 10,
      limit_hk: 5,
      snapshot_version: 10,
      boards: [],
      causal_boards: [],
      score_ranking: [],
      score_ranking_all: [],
      causal_score_ranking: [],
      causal_score_ranking_all: [],
      score_date_a: lastDate,
      score_date_hk: '20261228',
    });
    apiMocks.fetchOpriskStrategySummaries.mockImplementation(async (mode: 'history' | 'causal') => (
      strategyFor(mode)
    ));

    render(<OpportunityRiskPanel />);
    await screen.findByText('上升段指数累计涨幅');
    fireEvent.click(screen.getByTitle('个股评分排行'));
    const drawer = (await screen.findByText('个股评分排行（较上一交易日）'))
      .closest('.ant-drawer') as HTMLElement | null;
    expect(drawer).not.toBeNull();
    const view = within(drawer!);
    const banner = await view.findByTestId('score-profit-top-picks');
    const b = within(banner);

    expect(await b.findByRole('button', { name: '叠加 创业板 收益榜 因果选股 到机会风险曲线' }))
      .toBeInTheDocument();
    expect(b.getByText('因果选股')).toBeInTheDocument();
    expect(b.queryByText('历史选股')).not.toBeInTheDocument();
    expect(apiMocks.fetchOpriskStrategySummaries).toHaveBeenLastCalledWith('causal');

    fireEvent.click(screen.getByRole('tab', { name: '历史回测时段', hidden: true }));

    expect(await b.findByRole('button', { name: '叠加 创业板 收益榜 历史选股 到机会风险曲线' }))
      .toBeInTheDocument();
    expect(b.getByText('历史选股')).toBeInTheDocument();
    await waitFor(() => expect(b.queryByText('因果选股')).not.toBeInTheDocument());
    expect(apiMocks.fetchOpriskStrategySummaries).toHaveBeenLastCalledWith('history');
  });
});

describe('收藏抽屉两个表格评分标签', () => {
  it('收藏标的与上升段累计涨幅榜均展示最新评分标签，0 分项不展示', async () => {
    localStorage.setItem('dsa-oprisk-favorite-stocks', JSON.stringify([
      { code: '600519', market: 'A', name: '贵州茅台', addedAt: 1 },
      { code: '00700', market: 'HK', name: '腾讯控股', addedAt: 2 },
    ]));
    apiMocks.fetchKdjBreadth.mockResolvedValue(allResponse);
    apiMocks.fetchStockKdjScoresLatest.mockResolvedValue({
      latest_date: '2026-12-25',
      total: 3,
      items: [
        {
          code: '600519', score: 90, rating: '积极参与',
          trend_score: 100, opportunity_score: 92, overheat_score: 0,
        },
        {
          code: '000001', score: 75, rating: '积极参与',
          trend_score: 0, opportunity_score: 88, overheat_score: 20,
        },
        {
          code: '002578', score: 70, rating: '积极参与',
          trend_score: 0, opportunity_score: 0, overheat_score: 0,
        },
      ],
    });
    hkStockApiMocks.list.mockResolvedValue({
      trade_date: '20261228',
      total: 2,
      items: [
        {
          hk_code: '00700', name: '腾讯控股', kdj_score: 80, kdj_rating: '积极参与',
          trend_score: 40, opportunity_score: 0, overheat_score: 30,
        },
        {
          hk_code: '09988', name: '阿里巴巴', kdj_score: 70, kdj_rating: '积极参与',
          trend_score: 0, opportunity_score: 70, overheat_score: 0,
        },
      ],
    });
    apiMocks.fetchTopMovers.mockResolvedValue({
      items: [
        { code: '000001', name: '平安银行', pct: 5, days: 1, segs_total: 1 },
        { code: '002578', name: '闽发铝业', pct: 4, days: 1, segs_total: 1 },
      ],
      hkItems: [{ code: '09988', name: '阿里巴巴', pct: 8, days: 1, segs_total: 1 }],
    });
    apiMocks.fetchStockPeriodSeries.mockImplementation(
      async (code: string, _start: string, _end: string, market: 'A' | 'HK') => ({
        code,
        name: code,
        market,
        points: [
          { date: DATES[0], close: 1 },
          { date: DATES[DATES.length - 1], close: 2 },
        ],
      }),
    );

    render(<OpportunityRiskPanel />);
    await screen.findByText('上升段指数累计涨幅');
    fireEvent.click(screen.getByTitle('收藏标的'));
    expect(await screen.findAllByText('趋势/机会/过热')).toHaveLength(2);
    await waitFor(() => {
      expect(screen.getByText(/评分标签取最新交易日技术评分分项/)).toHaveTextContent(
        'A 股 2026-12-25 · 港股 2026-12-28',
      );
    }, { timeout: 3000 });

    const rowOf = (name: string) => {
      const row = screen.getByText(name).closest('tr');
      expect(row).not.toBeNull();
      return row as HTMLElement;
    };
    await waitFor(() => {
      expect(rowOf('贵州茅台')).toHaveTextContent('趋势 100');
      expect(rowOf('贵州茅台')).toHaveTextContent('机会 92');
      expect(rowOf('贵州茅台')).not.toHaveTextContent('过热');
      expect(rowOf('腾讯控股')).toHaveTextContent('趋势 40');
      expect(rowOf('腾讯控股')).not.toHaveTextContent('机会');
      expect(rowOf('腾讯控股')).toHaveTextContent('过热 30');
    });
    await waitFor(() => {
      expect(rowOf('平安银行')).toHaveTextContent('机会 88');
      expect(rowOf('平安银行')).toHaveTextContent('过热 20');
      expect(rowOf('平安银行')).not.toHaveTextContent('趋势');
      expect(rowOf('阿里巴巴')).toHaveTextContent('机会 70');
      expect(rowOf('阿里巴巴')).not.toHaveTextContent('趋势');
      expect(rowOf('阿里巴巴')).not.toHaveTextContent('过热');
      expect(rowOf('闽发铝业')).not.toHaveTextContent('趋势');
      expect(rowOf('闽发铝业')).not.toHaveTextContent('机会');
      expect(rowOf('闽发铝业')).not.toHaveTextContent('过热');
    }, { timeout: 3000 });
  });
});

describe('上升段累计收益排行个股 tooltip', () => {
  it('tooltip 右上角显示个股当前评分', async () => {
    apiMocks.fetchKdjBreadth.mockResolvedValue(allResponse);
    apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
      latest_date: DATES[DATES.length - 1],
      limit_a: 10,
      limit_hk: 5,
      snapshot_version: 7,
      boards: [{
        board: 'all',
        label: '全市场',
        windows: [{
          key: '1y',
          label: '1年',
          start: DATES[0],
          end: DATES[DATES.length - 1],
          items: [{
            code: '600519', name: '贵州茅台', market: 'A', score: 86,
            trend_score: 62, opportunity_score: 75, overheat_score: 12,
            pct: 50, days: 1, segs_total: 1, win_rate: 50, segments: [],
          }],
          win_rate_items: [],
        }],
      }],
    });

    render(<OpportunityRiskPanel />);
    expandRankings();
    await screen.findByText('全榜出现次数 TOP5：');
    const chip = screen.getAllByRole('button')
      .find((b) => (b.textContent ?? '').includes('贵州茅台'));
    expect(chip).toBeTruthy();
    fireEvent.mouseEnter(chip!);

    const scoreLabel = await screen.findByText('当前评分');
    expect(scoreLabel.parentElement).toHaveTextContent('86');
    const tooltip = scoreLabel.closest('.ant-tooltip') as HTMLElement | null;
    expect(tooltip).not.toBeNull();
    expect(tooltip).toHaveTextContent('趋势确认 62');
    expect(tooltip).toHaveTextContent('机会 75');
    expect(tooltip).toHaveTextContent('过热 12');
  });
});

describe('机会风险主图 tooltip 当日评分', () => {
  type TooltipFormatter = (params: { axisValueLabel?: string }[]) => string;
  const lastTooltipFormatter = (): TooltipFormatter | undefined => {
    const calls = echartsMocks.chart.setOption.mock.calls;
    const option = calls[calls.length - 1]?.[0] as {
      tooltip?: { formatter?: TooltipFormatter };
    } | undefined;
    return option?.tooltip?.formatter;
  };

  it('显示指数综合评分；叠加个股后显示技术评分，隐藏曲线后同步隐藏对应信息', async () => {
    apiMocks.fetchKdjBreadth.mockResolvedValue({
      ...allResponse,
      score: 80,
      points: allResponse.points.map((p) => ({
        ...p,
        over_pctile_1y: 20,
        under_pctile_1y: 80,
      })),
    });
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
          items: [{
            code: '600519', name: '贵州茅台', market: 'A',
            pct: 10, days: 1, segs_total: 1, segments: [],
          }],
          win_rate_items: [],
        }],
      }],
    });
    apiMocks.fetchStockPeriodSeries.mockResolvedValue({
      code: '600519',
      name: '贵州茅台',
      market: 'A' as const,
      points: DATES.map((date, i) => ({
        date,
        close: 10 + i,
        score: date === '2026-12-21' ? 67 : null,
      })),
    });

    render(<OpportunityRiskPanel />);
    expandRankings();
    await waitFor(() => expect(lastTooltipFormatter()).toBeTypeOf('function'));

    const before = lastTooltipFormatter()?.([{ axisValueLabel: '2026-12-21' }]) ?? '';
    expect(before).toContain('指数综合评分');
    expect(before).toContain('>80<');
    expect(before).not.toContain('个股技术评分');

    const chip = await screen.findByRole('button', { name: /贵州茅台/ });
    await act(async () => {
      fireEvent.click(chip);
    });
    expect(await screen.findByDisplayValue('贵州茅台')).toBeInTheDocument();

    await waitFor(() => {
      const html = lastTooltipFormatter()?.([{ axisValueLabel: '2026-12-21' }]) ?? '';
      expect(html).toContain('个股技术评分');
      expect(html).toContain('>67<');
    });
    expect(apiMocks.fetchStockPeriodSeries).toHaveBeenLastCalledWith(
      '600519', DATES[0], DATES[DATES.length - 1], 'A', true,
    );

    const after = lastTooltipFormatter()?.([{ axisValueLabel: '2026-12-21' }]) ?? '';
    expect(after).toContain('指数综合评分');
    expect(after).toContain('>80<');
    expect(after).toContain('个股技术评分');
    expect(after).toContain('>67<');

    const noStockScore = lastTooltipFormatter()?.([{ axisValueLabel: '2026-12-22' }]) ?? '';
    expect(noStockScore).toContain('个股技术评分');
    expect(noStockScore).toContain('--');

    const legendHandler = echartsMocks.chart.on.mock.calls
      .find((call) => call[0] === 'legendselectchanged')?.[1] as
      | ((payload: { selected: Record<string, boolean> }) => void)
      | undefined;
    expect(legendHandler).toBeTypeOf('function');

    await act(async () => {
      legendHandler?.({ selected: { 上证指数: false } });
    });
    await waitFor(() => {
      const html = lastTooltipFormatter()?.([{ axisValueLabel: '2026-12-21' }]) ?? '';
      expect(html).not.toContain('指数综合评分');
      expect(html).not.toContain('上证指数');
      expect(html).toContain('个股技术评分');
      expect(html).toContain('600519 贵州茅台 期间涨跌');
    });

    await act(async () => {
      legendHandler?.({
        selected: {
          '600519 贵州茅台 期间涨跌': false,
        },
      });
    });
    await waitFor(() => {
      const html = lastTooltipFormatter()?.([{ axisValueLabel: '2026-12-21' }]) ?? '';
      expect(html).toContain('指数综合评分');
      expect(html).not.toContain('个股技术评分');
      expect(html).not.toContain('贵州茅台');
    });

    await act(async () => {
      legendHandler?.({
        selected: {
          上证指数: false,
          '600519 贵州茅台 期间涨跌': false,
        },
      });
    });
    await waitFor(() => {
      const html = lastTooltipFormatter()?.([{ axisValueLabel: '2026-12-21' }]) ?? '';
      expect(html).not.toContain('个股技术评分');
      expect(html).not.toContain('贵州茅台');
      expect(html).toContain('风险值（超买占比）');
      expect(html).toContain('机会值（超卖占比）');
    });
  });

  it('评分百分位按当前所选区间重算，并随区间切换更新标签', async () => {
    const rangeDates = ['2025-01-01', '2025-06-01', '2025-11-01', '2025-12-01', '2025-12-25'];
    const indexScores = [10, 20, 30, 40, 50];
    const stockScores = [20, 40, 60, 80, 70];
    const lastDate = rangeDates[rangeDates.length - 1];
    apiMocks.fetchKdjBreadth.mockResolvedValue({
      ...allResponse,
      latest_date: lastDate,
      points: rangeDates.map((date, i) => ({
        ...makePoint(date, 1, 100 + i * 10),
        over_pctile_1y: 100,
        under_pctile_1y: indexScores[i] * 2,
      })),
    });
    apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
      latest_date: lastDate,
      limit_a: 10,
      limit_hk: 5,
      boards: [{
        board: 'all',
        label: '全市场',
        windows: [{
          key: '1y',
          label: '1年',
          start: rangeDates[0],
          end: lastDate,
          items: [{
            code: '600519', name: '贵州茅台', market: 'A',
            pct: 10, days: 1, segs_total: 1, segments: [],
          }],
          win_rate_items: [],
        }],
      }],
    });
    apiMocks.fetchStockPeriodSeries.mockResolvedValue({
      code: '600519',
      name: '贵州茅台',
      market: 'A' as const,
      points: rangeDates.map((date, i) => ({
        date,
        close: 10 + i,
        score: stockScores[i],
      })),
    });

    render(<OpportunityRiskPanel />);
    expandRankings();
    await waitFor(() => expect(lastTooltipFormatter()).toBeTypeOf('function'));

    const initial = lastTooltipFormatter()?.([{ axisValueLabel: lastDate }]) ?? '';
    expect(initial).toContain('指数综合评分');
    expect(initial).toContain('近1年分位 90.0%');
    expect(initial).not.toContain('个股技术评分');

    const chip = await screen.findByRole('button', { name: /贵州茅台/ });
    await act(async () => {
      fireEvent.click(chip);
    });
    await waitFor(() => {
      const html = lastTooltipFormatter()?.([{ axisValueLabel: lastDate }]) ?? '';
      expect(html).toContain('个股技术评分');
      expect(html).toContain('近1年分位 70.0%');
    });

    const rowParts = (html: string) => {
      const indexStart = html.indexOf('指数综合评分');
      const stockStart = html.indexOf('个股技术评分');
      const riskStart = html.indexOf('风险值（超买占比）');
      return {
        index: html.slice(indexStart, stockStart < 0 ? riskStart : stockStart),
        stock: stockStart < 0 ? '' : html.slice(stockStart, riskStart),
      };
    };

    const oneYear = rowParts(lastTooltipFormatter()?.([{ axisValueLabel: lastDate }]) ?? '');
    expect(oneYear.index).toContain('近1年分位 90.0%');
    expect(oneYear.stock).toContain('近1年分位 70.0%');

    fireEvent.click(screen.getByRole('button', { name: '3月' }));
    await waitFor(() => {
      const html = lastTooltipFormatter()?.([{ axisValueLabel: lastDate }]) ?? '';
      expect(html).toContain('近3月分位 83.3%');
    });
    const threeMonths = rowParts(lastTooltipFormatter()?.([{ axisValueLabel: lastDate }]) ?? '');
    expect(threeMonths.index).toContain('近3月分位 83.3%');
    expect(threeMonths.stock).toContain('近3月分位 50.0%');

    fireEvent.click(screen.getByRole('button', { name: '1月' }));
    await waitFor(() => {
      const html = lastTooltipFormatter()?.([{ axisValueLabel: lastDate }]) ?? '';
      expect(html).toContain('近1月分位 75.0%');
    });
    const oneMonth = rowParts(lastTooltipFormatter()?.([{ axisValueLabel: lastDate }]) ?? '');
    expect(oneMonth.index).toContain('近1月分位 75.0%');
    expect(oneMonth.stock).toContain('近1月分位 25.0%');

    fireEvent.click(screen.getByRole('button', { name: '全量' }));
    await waitFor(() => {
      const html = lastTooltipFormatter()?.([{ axisValueLabel: lastDate }]) ?? '';
      expect(html).toContain('全量分位 90.0%');
    });
    const allRange = rowParts(lastTooltipFormatter()?.([{ axisValueLabel: lastDate }]) ?? '');
    expect(allRange.index).toContain('全量分位 90.0%');
    expect(allRange.stock).toContain('全量分位 70.0%');
  });
});

describe('机会风险主图上升段标签叠加个股区间涨跌幅', () => {
  type RiskLabel = { formatter?: string; rich?: Record<string, { color?: string }> };
  const lastRiskAreaLabel = (): RiskLabel | undefined => {
    const calls = echartsMocks.chart.setOption.mock.calls;
    const option = calls[calls.length - 1]?.[0] as {
      series?: Array<{ markArea?: { data?: Array<[{ label?: RiskLabel }, { xAxis?: string }]> } }>;
    } | undefined;
    return option?.series?.[0]?.markArea?.data?.[0]?.[0]?.label;
  };

  it('未叠加个股时保持单行；叠加后第二行显示该段个股涨跌幅', async () => {
    apiMocks.fetchKdjBreadth.mockResolvedValue(allResponse);
    apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
      latest_date: DATES[DATES.length - 1],
      limit_a: 10,
      limit_hk: 5,
      snapshot_version: 7,
      boards: [{
        board: 'all',
        label: '全市场',
        windows: [{
          key: '1y',
          label: '1年',
          start: DATES[0],
          end: DATES[DATES.length - 1],
          items: [{
            code: '600519', name: '贵州茅台', market: 'A',
            pct: 10, days: 1, segs_total: 1, segments: [],
          }],
          win_rate_items: [],
        }],
      }],
    });
    apiMocks.fetchStockPeriodSeries.mockResolvedValue({
      code: '600519',
      name: '贵州茅台',
      market: 'A' as const,
      points: [
        { date: DATES[0], close: 10 },
        { date: DATES[DATES.length - 1], close: 8 },
      ],
    });

    render(<OpportunityRiskPanel />);
    expandRankings();

    // 本用例断言历史之字上升段的标签，固定切到历史回测 Tab
    fireEvent.click(await screen.findByRole('tab', { name: '历史回测时段' }));
    await waitFor(() => {
      expect(lastRiskAreaLabel()?.formatter).toBe('+10.0%');
    });

    const chip = await screen.findByRole('button', { name: /贵州茅台/ });
    await act(async () => {
      fireEvent.click(chip);
    });
    expect(await screen.findByDisplayValue('贵州茅台')).toBeInTheDocument();

    await waitFor(() => {
      const label = lastRiskAreaLabel();
      expect(label?.formatter).toBe('{index|+10.0%}\n{stock|-20.0%}');
      expect(label?.rich?.index?.color).toBe('#ef4444');
      expect(label?.rich?.stock?.color).toBe('#22c55e');
    });
  });
});

describe('上升段累计收益排行展开收起', () => {
  it('默认收起展示四套策略最新最高分，展开显示完整排行并可收起', async () => {
    apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
      latest_date: '2026-12-25',
      limit_a: 10,
      limit_hk: 5,
      boards: [{
        board: 'all',
        label: '全市场',
        windows: [{
          key: '1y', label: '1年', start: DATES[0], end: DATES[DATES.length - 1],
          items: [], win_rate_items: [],
        }],
      }],
    });
    render(<OpportunityRiskPanel />);
    expect(screen.getByRole('button', { name: /展开排行/ })).toBeInTheDocument();
    expect(screen.getByText('默认展示四套策略最新最高分 · 点击展开查看完整排行')).toBeInTheDocument();
    expect(screen.queryByText('收益榜 · 按累计收益排行（高 → 低）')).not.toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: /展开排行/ }));
    expect(await screen.findByText('收益榜 · 按累计收益排行（高 → 低）')).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: /收起排行/ }));
    expect(screen.queryByText('收益榜 · 按累计收益排行（高 → 低）')).not.toBeInTheDocument();
  });
});

describe('机会风险主图时段口径切换', () => {
  const SEG_DATES = [
    '2026-12-18', '2026-12-21', '2026-12-22', '2026-12-23',
    '2026-12-24', '2026-12-25', '2026-12-28', '2026-12-29', '2026-12-30',
  ];
  const SEG_OVER_PCT = [2, 2, 2, 8, 8, 8, 1, 2, 3];
  const SEG_UNDER_PCT = [2, 2, 2, 5, 5, 5, 4, 4, 6];
  const SEG_CLOSES = [100, 100, 100, 110, 120, 130, 140, 150, 160];
  // 历史上升段起点为 0（风险值 2、机会值 2）；12-28 起风险值 1<2 且机会值 >2，
  // 12-29 评分下降且风险值上升，启动点无需后移；因果上升段为 12-28 ~ 12-30；
  // 历史回测上升段为 12-18 ~ 12-24。
  const SEG_PERCENTILES = [
    { over: 0, under: 100 }, { over: 0, under: 100 }, { over: 0, under: 100 },
    { over: 0, under: 100 }, { over: 0, under: 100 }, { over: 0, under: 100 },
    { over: 50, under: 50 }, { over: 70, under: 30 }, { over: 90, under: 10 },
  ];

  const segmentResponse: KdjBreadthResponse = {
    latest_date: SEG_DATES[SEG_DATES.length - 1],
    stock_n: 100,
    market_state: '中性',
    rating: '逢低布局',
    score: 50,
    note: 'all',
    points: SEG_DATES.map((date, i) => ({
      date,
      over_pct: SEG_OVER_PCT[i],
      under_pct: SEG_UNDER_PCT[i],
      over_pctile_1y: SEG_PERCENTILES[i].over,
      under_pctile_1y: SEG_PERCENTILES[i].under,
      over_n: 1,
      under_n: 1,
      stock_n: 100,
      sh_close: SEG_CLOSES[i],
      sh_pct: 0,
      cyb_close: null,
    })),
  };

  const lastRiskAreas = () => {
    const calls = echartsMocks.chart.setOption.mock.calls;
    const option = calls[calls.length - 1]?.[0] as {
      series?: Array<{
        markArea?: {
          data?: Array<[
            { xAxis?: string; label?: { formatter?: string } },
            { xAxis?: string },
          ]>;
        };
      }>;
    } | undefined;
    return option?.series?.[0]?.markArea?.data ?? [];
  };

  const lastSeries = () => {
    const calls = echartsMocks.chart.setOption.mock.calls;
    const option = calls[calls.length - 1]?.[0] as {
      series?: Array<{
        name?: string;
        type?: string;
        data?: Array<{ name?: string; value?: [string, number] }>;
      }>;
    } | undefined;
    return option?.series ?? [];
  };

  const statCardText = (label: string) => screen.getByText(label).parentElement?.textContent ?? '';

  it('默认因果判断时段；切到历史回测再切回时按新中位数起点与旧版结束事件更新背景框与统计卡', async () => {
    apiMocks.fetchKdjBreadth.mockResolvedValue(segmentResponse);
    render(<OpportunityRiskPanel />);

    const historyTab = await screen.findByRole('tab', { name: '历史回测时段' });
    const causalTab = screen.getByRole('tab', { name: '因果判断时段' });
    expect(causalTab).toHaveAttribute('aria-selected', 'true');
    expect(causalTab).toHaveAttribute('title', expect.stringContaining('向前滚动截取1年'));
    expect(historyTab).toHaveAttribute('aria-selected', 'false');

    await waitFor(() => {
      const areas = lastRiskAreas();
      expect(areas).toHaveLength(1);
      expect(areas[0][0].xAxis).toBe('2026-12-28');
      expect(areas[0][0].label?.formatter).toBe('+14.3%');
      expect(areas[0][1].xAxis).toBe('2026-12-30');
    });
    expect(screen.getByText('+14.29%')).toBeInTheDocument();
    expect(statCardText('风险上升时段占比')).toContain('33.3%');
    expect(statCardText('风险上升时段占比')).toContain('因果中位数起点·旧版结束');
    await waitFor(() => {
      const series = lastSeries();
      const starts = series.find((s) => s.name === '因果上升段开始');
      const ends = series.find((s) => s.name === '因果上升段结束');
      expect(starts?.type).toBe('scatter');
      expect(ends?.type).toBe('scatter');
      expect(starts?.data).toEqual([{ name: '因果上升段开始', value: ['2026-12-28', 11 / 3] }]);
      expect(ends?.data).toEqual([{ name: '因果上升段结束', value: ['2026-12-30', 3] }]);
    });

    fireEvent.click(historyTab);

    await waitFor(() => {
      const areas = lastRiskAreas();
      expect(areas).toHaveLength(1);
      expect(areas[0][0].xAxis).toBe('2026-12-18');
      expect(areas[0][0].label?.formatter).toBe('+20.0%');
      expect(areas[0][1].xAxis).toBe('2026-12-24');
    });
    expect(historyTab).toHaveAttribute('aria-selected', 'true');
    expect(causalTab).toHaveAttribute('aria-selected', 'false');
    expect(screen.getByText('+20.00%')).toBeInTheDocument();
    expect(statCardText('风险上升时段占比')).toContain('55.6%');
    expect(statCardText('风险上升时段占比')).toContain('历史回测');
    expect(lastSeries().some((s) => s.name === '因果上升段开始' || s.name === '因果上升段结束')).toBe(false);

    fireEvent.click(causalTab);

    await waitFor(() => {
      const areas = lastRiskAreas();
      expect(areas[0][0].xAxis).toBe('2026-12-28');
      expect(areas[0][0].label?.formatter).toBe('+14.3%');
      expect(areas[0][1].xAxis).toBe('2026-12-30');
    });
    expect(causalTab).toHaveAttribute('aria-selected', 'true');
    expect(screen.getByText('+14.29%')).toBeInTheDocument();
  });

  it('综合评分继续下降时，风险值回落也不结束，直到旧版评分分档分段的结束日', async () => {
    const HYBRID_DATES = Array.from(
      { length: 11 },
      (_, i) => `2026-12-${String(i + 1).padStart(2, '0')}`,
    );
    const HYBRID_OVER = [2, 2, 2, 8, 8, 8, 1, 1.5, 2.5, 2, 2.5];
    const HYBRID_UNDER = [2, 2, 2, 5, 5, 5, 4, 4, 4, 4, 4];
    const percentiles: Array<{ over: number; under: number }> = Array.from(
      { length: 11 },
      () => ({ over: 0, under: 80 }),
    );
    percentiles[7] = { over: 0, under: 20 };
    percentiles[8] = { over: 80, under: 60 };
    percentiles[9] = { over: 80, under: 40 };
    const hybridResponse: KdjBreadthResponse = {
      ...makeBreadth('all', HYBRID_OVER.map((_, i) => 100 + i)),
      latest_date: HYBRID_DATES[10],
      points: HYBRID_OVER.map((over, i) => ({
        ...makePoint(HYBRID_DATES[i], over, 100 + i),
        under_pct: HYBRID_UNDER[i],
        over_pctile_1y: percentiles[i].over,
        under_pctile_1y: percentiles[i].under,
      })),
    };
    apiMocks.fetchKdjBreadth.mockResolvedValue(hybridResponse);

    render(<OpportunityRiskPanel />);
    await screen.findByText('上升段指数累计涨幅');

    // 新起点条件在 12-07 ~ 12-08 连续满足；12-09 风险值 2.50 高于起点中位数 2，
    // 但综合评分 40 ≤ 60 仍未上升；12-10 风险值回落到 2.00，评分 30 ≤ 40，
    // 旧版仅按评分的分段到 12-10 才结束。
    await waitFor(() => {
      const areas = lastRiskAreas();
      expect(areas).toHaveLength(1);
      expect(areas[0][0].xAxis).toBe('2026-12-07');
      expect(areas[0][1].xAxis).toBe('2026-12-10');
    });
    expect(statCardText('风险上升时段占比')).toContain('36.4%');
    expect(statCardText('风险上升时段占比')).toContain('因果中位数起点·旧版结束');
  });

  it('切换时段口径时上升段累计收益排行展示对应结果', async () => {
    apiMocks.fetchKdjBreadth.mockResolvedValue(segmentResponse);
    apiMocks.fetchOpriskRiseRankings.mockResolvedValue({
      latest_date: SEG_DATES[SEG_DATES.length - 1],
      limit_a: 10,
      limit_hk: 5,
      snapshot_version: 8,
      boards: [{
        board: 'all',
        label: '全市场',
        windows: [{
          key: '1y', label: '1年', start: SEG_DATES[0], end: SEG_DATES[SEG_DATES.length - 1],
          items: [{
            code: '600519', name: '历史测试股', market: 'A',
            pct: 40, days: 7, segs_total: 1, win_rate: 100, segments: [],
          }],
          win_rate_items: [],
        }],
      }],
      causal_boards: [{
        board: 'all',
        label: '全市场',
        windows: [{
          key: '1y', label: '1年', start: SEG_DATES[0], end: SEG_DATES[SEG_DATES.length - 1],
          items: [{
            code: '300001', name: '因果测试股', market: 'A',
            pct: 18.18, days: 3, segs_total: 1, win_rate: 100, segments: [],
          }],
          win_rate_items: [],
        }],
      }],
    });

    render(<OpportunityRiskPanel />);
    expandRankings();

    expect((await screen.findAllByText('因果测试股')).length).toBeGreaterThan(0);
    expect(screen.queryByText('历史测试股')).toBeNull();
    expect(screen.getByText(/因果判断口径/)).toBeInTheDocument();

    fireEvent.click(screen.getByRole('tab', { name: '历史回测时段' }));

    expect((await screen.findAllByText('历史测试股')).length).toBeGreaterThan(0);
    await waitFor(() => {
      expect(screen.queryByText('因果测试股')).toBeNull();
    });
    expect(screen.queryByText('因果测试股')).toBeNull();
    expect(screen.getByText(/历史回测口径/)).toBeInTheDocument();
  });

  it('切换时段口径时收藏列表的板块收益与亏损时段同步切换', async () => {
    localStorage.setItem('dsa-oprisk-favorite-stocks', JSON.stringify([
      { code: '600519', market: 'A', name: '贵州茅台', addedAt: 1 },
    ]));
    apiMocks.fetchKdjBreadth.mockResolvedValue(segmentResponse);
    apiMocks.fetchTopMovers.mockResolvedValue({ items: [], hkItems: [] });
    apiMocks.fetchStockPeriodSeries.mockImplementation(
      async (code: string, _start: string, _end: string, market: 'A' | 'HK') => ({
        code,
        name: '贵州茅台',
        market,
        points: [10, 10, 10, 12, 11, 10, 12, 11, 10].map((close, i) => ({
          date: SEG_DATES[i],
          close,
        })),
      }),
    );

    render(<OpportunityRiskPanel />);
    await screen.findByText('上升段指数累计涨幅');
    fireEvent.click(screen.getByTitle('收藏标的'));

    const getFavRow = () => {
      const row = screen.getByText('贵州茅台').closest('tr');
      expect(row).not.toBeNull();
      return row as HTMLElement;
    };

    await waitFor(() => {
      const row = getFavRow();
      expect(within(row).getAllByText('-16.67%')).toHaveLength(3);
      expect(row).toHaveTextContent('3 / 3 时段');
    });

    fireEvent.click(screen.getByRole('tab', { name: '历史回测时段', hidden: true }));

    await waitFor(() => {
      const row = getFavRow();
      expect(within(row).getAllByText('+10.00%')).toHaveLength(3);
      expect(row).toHaveTextContent('0 / 3 时段');
    });
  });
});

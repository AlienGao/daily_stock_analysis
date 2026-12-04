import type React from 'react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Input, Segmented, Table } from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { pinyin } from 'pinyin-pro';
import { Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import { Landmark, Loader2, RefreshCw, Search } from 'lucide-react';
import { AppPage, Button, EmptyState } from '../components/common';
import {
  fetchEtfMargin,
  fetchFundPortfolioDetail,
  fetchIndustryMargin,
  fetchIndustryMarginStocks,
  fetchIndustryTrend,
  fetchNavOverview,
  fetchPortfolioIndustry,
  fetchPortfolioTop,
  type PublicFundIndustryItem,
  type PublicFundIndustryMarginResponse,
  type PublicFundIndustryResponse,
  type PublicFundIndustryStocksMarginResponse,
  type PublicFundIndustryTrendPoint,
  type PublicFundEtfMarginItem,
  type PublicFundEtfMarginResponse,
  type PublicFundNavItem,
  type PublicFundNavResponse,
  type PublicFundPortfolioDetailResponse,
  type PublicFundPortfolioStockItem,
  type PublicFundPortfolioTopItem,
  type PublicFundPortfolioTopResponse,
} from '../api/publicFund';

const fmtYi = (yuan: number | null | undefined) => {
  if (yuan == null || Number.isNaN(yuan)) return '--';
  const yi = yuan / 100000000; // 元 → 亿元
  return `${yi.toLocaleString('zh-CN', { minimumFractionDigits: 1, maximumFractionDigits: 1 })}`;
};

const fmtNav = (v: number | null | undefined) => {
  if (v == null || Number.isNaN(v)) return '--';
  return v.toFixed(4);
};

const fmtPct = (v?: number | null, digits = 2) => {
  if (v == null || Number.isNaN(v)) return '--';
  return `${v.toFixed(digits)}%`;
};

// 环比变化：红涨绿跌（无上期数据显示 --）
const ChangeText: React.FC<{ value?: number | null; unit?: '%' | 'pp' | 'count' }> = ({
  value,
  unit = '%',
}) => {
  if (value == null || Number.isNaN(value)) return <span className="text-xs text-tertiary-text">--</span>;
  const color = value > 0 ? 'text-red-400' : value < 0 ? 'text-green-400' : 'text-secondary-text';
  const sign = value > 0 ? '+' : '';
  const text = unit === 'count' ? `${sign}${value}` : `${sign}${value.toFixed(2)}${unit === 'pp' ? 'pp' : '%'}`;
  return <span className={`font-mono text-sm ${color}`}>{text}</span>;
};

// 红涨绿跌单元格背景（颜色深浅随涨跌幅度加深；scale 为满色阶的涨跌 % 基准）
const marginCellBg = (chg?: number | null, scale = 10): string | undefined => {
  if (chg == null || Number.isNaN(chg) || chg === 0) return undefined;
  const alpha = Math.min(0.12 + (Math.abs(chg) / scale) * 0.45, 0.55);
  return chg > 0
    ? `rgba(239, 68, 68, ${alpha.toFixed(3)})`
    : `rgba(16, 185, 129, ${alpha.toFixed(3)})`;
};

// ── 拼音搜索（首字母 / 全拼），如 zjxc / zhongji 命中「中际旭创」 ──
const pinyinCache = new Map<string, [string, string]>();
const pinyinKeys = (name: string): [string, string] => {
  let hit = pinyinCache.get(name);
  if (!hit) {
    const base = { toneType: 'none' as const, type: 'array' as const, nonZh: 'consecutive' as const };
    const full = pinyin(name, base).join('').toLowerCase();
    const ini = pinyin(name, { ...base, pattern: 'first' }).join('').toLowerCase();
    hit = [ini, full];
    pinyinCache.set(name, hit);
  }
  return hit;
};

// 关键词匹配文本：原文包含 或 首字母串/全拼串包含（kw 需已转小写）
const matchKw = (kw: string, text?: string | null): boolean => {
  if (!text) return false;
  if (text.toLowerCase().includes(kw)) return true;
  const [ini, full] = pinyinKeys(text);
  return ini.includes(kw) || full.includes(kw);
};

// ── 个股 Top 100 视图 ──────────────────────────────────────────

// 融资余额数据日（YYYYMMDD）→ 列头小字标注（MM-DD）
const marginDateLabel = (marginDate?: string | null) => {
  const s = String(marginDate || '');
  return s.length >= 8 ? `${s.slice(4, 6)}-${s.slice(6, 8)}` : '';
};

const stockColumns = (marginDate?: string | null): ColumnsType<PublicFundPortfolioTopItem> => [
  {
    title: '#',
    dataIndex: 'rank',
    key: 'rank',
    width: 56,
    render: (rank: number) => (
      <span className={rank <= 10 ? 'font-semibold text-foreground' : 'text-secondary-text'}>{rank}</span>
    ),
  },
  {
    title: '名称 / 代码',
    dataIndex: 'name',
    key: 'name',
    width: 130,
    render: (name: string | null | undefined, row) => (
      <div className="flex flex-col leading-tight">
        <span className="font-medium text-foreground">{name || row.symbol}</span>
        <span className="font-mono text-xs text-secondary-text">{row.symbol}</span>
      </div>
    ),
  },
  {
    title: '所属行业',
    dataIndex: 'industry',
    key: 'industry',
    width: 130,
    render: (ind: string | null | undefined) =>
      ind ? (
        <span className="text-sm text-secondary-text">{ind}</span>
      ) : (
        <span className="text-xs text-tertiary-text">--</span>
      ),
  },
  {
    title: '持仓基金数',
    dataIndex: 'fund_count',
    key: 'fund_count',
    width: 110,
    align: 'right',
    sorter: () => 0, // 服务端排序（见 Table onChange），no-op 防止本地重排
    sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
    render: (cnt: number) => <span className="text-sm">{cnt.toLocaleString('zh-CN')}</span>,
  },
  {
    title: '基金数环比',
    dataIndex: 'fund_count_change',
    key: 'fund_count_change',
    width: 120,
    align: 'right',
    sorter: () => 0,
    sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
    render: (v?: number | null) => <ChangeText value={v} unit="count" />,
  },
  {
    title: '持仓市值（亿元）',
    dataIndex: 'total_mkv',
    key: 'total_mkv',
    width: 150,
    align: 'right',
    sorter: () => 0,
    sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
    render: (mkv: number) => (
      <span className="font-mono text-sm font-medium text-foreground">{fmtYi(mkv)}</span>
    ),
  },
  {
    title: '市值环比',
    dataIndex: 'mkv_change_pct',
    key: 'mkv_change_pct',
    width: 100,
    align: 'right',
    sorter: () => 0,
    sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '占比环比',
    dataIndex: 'share_change_pp',
    key: 'share_change_pp',
    width: 100,
    align: 'right',
    sorter: () => 0,
    sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
    render: (v?: number | null) => <ChangeText value={v} unit="pp" />,
  },
  {
    title: (
      <div className="flex flex-col items-end leading-tight">
        <span>融资余额（亿元）</span>
        <span className="text-[10px] font-normal text-tertiary-text">
          {marginDateLabel(marginDate) || '数据日'}
        </span>
      </div>
    ) as React.ReactNode,
    dataIndex: 'rzye',
    key: 'rzye',
    width: 140,
    align: 'right',
    sorter: () => 0, // 服务端排序（见 Table onChange）
    sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
    onCell: (row) => ({ style: { backgroundColor: marginCellBg(row.rzye_change_pct) } }),
    render: (v: number | null | undefined, row: PublicFundPortfolioTopItem) => (
      <span
        className="font-mono text-sm font-medium text-foreground"
        title={
          row.rzye_change_pct != null
            ? `较上一交易日 ${row.rzye_change_pct > 0 ? '+' : ''}${row.rzye_change_pct.toFixed(2)}%`
            : ''
        }
      >
        {fmtYi(v)}
      </span>
    ),
  },
  {
    title: '融资余额涨跌',
    dataIndex: 'rzye_change_pct',
    key: 'rzye_change_pct',
    width: 120,
    align: 'right',
    sorter: () => 0, // 服务端排序（见 Table onChange），no-op 防止本地重排
    sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '平均占基金股票市值比',
    dataIndex: 'avg_stk_mkv_ratio',
    key: 'avg_stk_mkv_ratio',
    width: 170,
    align: 'right',
    render: (v?: number | null) => <span className="text-sm text-secondary-text">{fmtPct(v)}</span>,
  },
];

// ── 行业仓位视图 ──────────────────────────────────────────────

const industryColumns: ColumnsType<PublicFundIndustryItem> = [
  {
    title: '#',
    dataIndex: 'rank',
    key: 'rank',
    width: 56,
    render: (rank: number) => (
      <span className={rank <= 10 ? 'font-semibold text-foreground' : 'text-secondary-text'}>{rank}</span>
    ),
  },
  {
    title: '行业',
    dataIndex: 'industry',
    key: 'industry',
    render: (name: string) => <span className="font-medium text-foreground">{name}</span>,
  },
  {
    title: '仓位占比',
    dataIndex: 'share_pct',
    key: 'share_pct',
    width: 220,
    align: 'right',
    defaultSortOrder: 'descend',
    sorter: (a, b) => a.share_pct - b.share_pct,
    render: (v: number) => (
      <div className="flex items-center justify-end gap-2">
        <div className="h-1.5 w-20 overflow-hidden rounded-full bg-tertiary-text/20">
          <div
            className="h-full rounded-full bg-current opacity-70"
            style={{ width: `${Math.min(v * 4, 100)}%` }}
          />
        </div>
        <span className="w-16 font-mono text-sm font-medium text-foreground">{fmtPct(v)}</span>
      </div>
    ),
  },
  {
    title: '持仓市值（亿元）',
    dataIndex: 'total_mkv',
    key: 'total_mkv',
    width: 140,
    align: 'right',
    sorter: (a, b) => a.total_mkv - b.total_mkv,
    render: (mkv: number) => (
      <span className="font-mono text-sm font-medium text-foreground">{fmtYi(mkv)}</span>
    ),
  },
  {
    title: '市值环比',
    dataIndex: 'mkv_change_pct',
    key: 'mkv_change_pct',
    width: 95,
    align: 'right',
    sorter: (a, b) => (a.mkv_change_pct ?? -9999) - (b.mkv_change_pct ?? -9999),
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '占比环比',
    dataIndex: 'share_change_pp',
    key: 'share_change_pp',
    width: 95,
    align: 'right',
    sorter: (a, b) => (a.share_change_pp ?? -9999) - (b.share_change_pp ?? -9999),
    render: (v?: number | null) => <ChangeText value={v} unit="pp" />,
  },
  {
    title: '持仓个股数',
    dataIndex: 'stock_count',
    key: 'stock_count',
    width: 105,
    align: 'right',
    sorter: (a, b) => a.stock_count - b.stock_count,
    render: (cnt: number) => <span className="text-sm">{cnt.toLocaleString('zh-CN')}</span>,
  },
  {
    title: '持仓基金数',
    dataIndex: 'fund_count',
    key: 'fund_count',
    width: 105,
    align: 'right',
    sorter: (a, b) => a.fund_count - b.fund_count,
    render: (cnt: number) => <span className="text-sm">{cnt.toLocaleString('zh-CN')}</span>,
  },
];

const industryStockColumns: ColumnsType<PublicFundIndustryItem['top_stocks'][number]> = [
  {
    title: '#',
    dataIndex: 'rank',
    key: 'rank',
    width: 48,
    render: (rank: number) => <span className="text-secondary-text">{rank}</span>,
  },
  {
    title: '代码',
    dataIndex: 'symbol',
    key: 'symbol',
    width: 110,
    render: (symbol: string) => <span className="font-mono text-xs">{symbol}</span>,
  },
  {
    title: '名称',
    dataIndex: 'name',
    key: 'name',
    render: (name: string | null | undefined, row) => (
      <span className="font-medium text-foreground">{name || row.symbol}</span>
    ),
  },
  {
    title: '持仓市值（亿元）',
    dataIndex: 'total_mkv',
    key: 'total_mkv',
    width: 150,
    align: 'right',
    defaultSortOrder: 'descend',
    sorter: (a, b) => a.total_mkv - b.total_mkv,
    render: (mkv: number) => <span className="font-mono text-sm">{fmtYi(mkv)}</span>,
  },
  {
    title: '市值环比',
    dataIndex: 'mkv_change_pct',
    key: 'mkv_change_pct',
    width: 95,
    align: 'right',
    sorter: (a, b) => (a.mkv_change_pct ?? -9999) - (b.mkv_change_pct ?? -9999),
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '占该行业比',
    dataIndex: 'industry_share_pct',
    key: 'industry_share_pct',
    width: 110,
    align: 'right',
    sorter: (a, b) => a.industry_share_pct - b.industry_share_pct,
    render: (v: number) => (
      <span className="font-mono text-sm text-foreground">{fmtPct(v)}</span>
    ),
  },
  {
    title: '占比环比',
    dataIndex: 'industry_share_change_pp',
    key: 'industry_share_change_pp',
    width: 95,
    align: 'right',
    sorter: (a, b) =>
      (a.industry_share_change_pp ?? -9999) - (b.industry_share_change_pp ?? -9999),
    render: (v?: number | null) => <ChangeText value={v} unit="pp" />,
  },
  {
    title: '持仓基金数',
    dataIndex: 'fund_count',
    key: 'fund_count',
    width: 120,
    align: 'right',
    sorter: (a, b) => a.fund_count - b.fund_count,
    render: (cnt: number) => <span className="text-sm">{cnt.toLocaleString('zh-CN')}</span>,
  },
  {
    title: '基金数环比',
    dataIndex: 'fund_count_change',
    key: 'fund_count_change',
    width: 105,
    align: 'right',
    sorter: (a, b) => (a.fund_count_change ?? -9999) - (b.fund_count_change ?? -9999),
    render: (v?: number | null) => <ChangeText value={v} unit="count" />,
  },
  {
    title: '平均占基金股票市值比',
    dataIndex: 'avg_stk_mkv_ratio',
    key: 'avg_stk_mkv_ratio',
    width: 180,
    align: 'right',
    sorter: (a, b) => (a.avg_stk_mkv_ratio ?? -9999) - (b.avg_stk_mkv_ratio ?? -9999),
    render: (v?: number | null) => <span className="text-sm text-secondary-text">{fmtPct(v)}</span>,
  },
];

// ── 基金全量视图（净值涨跌幅） ────────────────────────────────

const chgSorter = {
  sorter: () => 0, // 服务端排序（见 Table onChange），no-op 防止本地重排
  sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
};

const navColumns: ColumnsType<PublicFundNavItem> = [
  {
    title: '#',
    dataIndex: 'rank',
    key: 'rank',
    width: 56,
    render: (rank: number) => (
      <span className={rank <= 10 ? 'font-semibold text-foreground' : 'text-secondary-text'}>{rank}</span>
    ),
  },
  {
    title: '代码',
    dataIndex: 'ts_code',
    key: 'ts_code',
    width: 100,
    render: (code: string) => <span className="font-mono text-xs">{code}</span>,
  },
  {
    title: '名称',
    dataIndex: 'name',
    key: 'name',
    render: (name: string | null | undefined, row) => (
      <span className="font-medium text-foreground" title={row.ts_code}>{name || row.ts_code}</span>
    ),
  },
  {
    title: '基金类型',
    dataIndex: 'fund_type',
    key: 'fund_type',
    width: 85,
    render: (t: string | null | undefined) =>
      t ? <span className="text-sm text-secondary-text">{t}</span> : <span className="text-xs text-tertiary-text">--</span>,
  },
  {
    title: '最新净值',
    dataIndex: 'unit_nav',
    key: 'unit_nav',
    width: 95,
    render: (v: number | null | undefined) => (
      <span className="font-mono text-sm">{fmtNav(v)}</span>
    ),
  },
  {
    title: '净值日期',
    dataIndex: 'nav_date',
    key: 'nav_date',
    width: 105,
    render: (d: string | null | undefined) => (
      <span className="font-mono text-xs text-secondary-text">{d || '--'}</span>
    ),
  },
  {
    title: '近一周',
    dataIndex: 'chg_1w',
    key: 'chg_1w',
    width: 90,
    align: 'right',
    ...chgSorter,
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '近1月',
    dataIndex: 'chg_1m',
    key: 'chg_1m',
    width: 90,
    align: 'right',
    ...chgSorter,
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '近3月',
    dataIndex: 'chg_3m',
    key: 'chg_3m',
    width: 90,
    align: 'right',
    ...chgSorter,
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '近6月',
    dataIndex: 'chg_6m',
    key: 'chg_6m',
    width: 90,
    align: 'right',
    ...chgSorter,
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '近1年',
    dataIndex: 'chg_1y',
    key: 'chg_1y',
    width: 90,
    align: 'right',
    ...chgSorter,
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '今年来',
    dataIndex: 'chg_ytd',
    key: 'chg_ytd',
    width: 90,
    align: 'right',
    ...chgSorter,
    defaultSortOrder: 'descend',
    render: (v?: number | null) => <ChangeText value={v} />,
  },
];

type ViewKey = 'funds' | 'stocks' | 'industry' | 'margin' | 'etf';

// ── 基金展开：最近 4 个报告期重仓股变化 ──────────────────────

// 客户端缓存：避免重复展开同一基金时重复请求
const fundDetailCache = new Map<string, PublicFundPortfolioDetailResponse>();

// "2026-09-30" → "26Q3"（年份后两位 + 季度；12月为年报期）
const shortPeriod = (d: string) => {
  const m = /^(\d{4})-(\d{2})/.exec(d);
  if (!m) return d;
  const quarter = { '03': 'Q1', '06': 'Q2', '09': 'Q3', '12': 'Q4' }[m[2]] ?? m[2];
  return `${m[1].slice(2)}${quarter}`;
};

const FundHoldingsPanel: React.FC<{ tsCode: string; fundName?: string | null }> = ({
  tsCode,
  fundName,
}) => {
  const [detail, setDetail] = useState<PublicFundPortfolioDetailResponse | null>(
    fundDetailCache.get(tsCode) ?? null,
  );
  const [isLoading, setIsLoading] = useState(!fundDetailCache.has(tsCode));
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const cached = fundDetailCache.get(tsCode);
    if (cached) {
      setDetail(cached);
      setIsLoading(false);
      setError(null);
      return;
    }
    let alive = true;
    setIsLoading(true);
    setError(null);
    fetchFundPortfolioDetail(tsCode)
      .then((d) => {
        fundDetailCache.set(tsCode, d);
        if (alive) setDetail(d);
      })
      .catch((e) => {
        if (alive) setError(e instanceof Error ? e.message : '加载失败');
      })
      .finally(() => {
        if (alive) setIsLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [tsCode]);

  if (isLoading) {
    return (
      <div className="flex items-center py-3 text-xs text-secondary-text">
        <Loader2 className="mr-1.5 h-3.5 w-3.5 animate-spin" />
        加载重仓股变化…
      </div>
    );
  }
  if (error) {
    return <div className="py-3 text-xs text-tertiary-text">重仓股加载失败：{error}</div>;
  }
  if (!detail || detail.periods.length === 0 || detail.items.length === 0) {
    return (
      <div className="py-3 text-xs text-tertiary-text">
        该基金在 public_fund_portfolio 中暂无持仓披露数据
      </div>
    );
  }

  const periods = detail.periods; // 新 → 旧
  const latest = periods[0];
  const prev = periods[1];

  const columns: ColumnsType<PublicFundPortfolioStockItem> = [
    {
      title: '证券代码',
      dataIndex: 'symbol',
      key: 'symbol',
      width: 100,
      render: (s: string) => <span className="font-mono text-xs">{s}</span>,
    },
    {
      title: '名称',
      dataIndex: 'name',
      key: 'name',
      width: 130,
      render: (n: string | null | undefined) => (
        <span className="text-sm text-foreground">{n || '--'}</span>
      ),
    },
    {
      title: '所属行业',
      dataIndex: 'industry',
      key: 'industry',
      width: 110,
      render: (v: string | null | undefined) => (
        <span className="text-sm text-secondary-text">{v || '--'}</span>
      ),
    },
    ...periods.map((p) => ({
      title: (
        <span>
          {shortPeriod(p)}
          {p === latest && (
            <span className="ml-1 text-[10px] text-tertiary-text">最新</span>
          )}
        </span>
      ) as React.ReactNode,
      key: `ratio_${p}`,
      width: 105,
      align: 'right' as const,
      render: (_: unknown, row: PublicFundPortfolioStockItem) => {
        const h = row.holdings[p];
        if (!h || h.ratio == null) {
          return (
            <span className="text-xs text-tertiary-text">
              {p === latest && prev && row.holdings[prev] ? '已退出' : '--'}
            </span>
          );
        }
        const isNew = p === latest && (!prev || !row.holdings[prev]);
        return (
          <span className="inline-flex items-center gap-1">
            <span className="font-mono text-sm">{h.ratio.toFixed(2)}%</span>
            {isNew && (
              <span className="rounded bg-blue-500/15 px-1 text-[10px] text-blue-400">新进</span>
            )}
          </span>
        );
      },
    })),
    {
      title: '最新占比变化',
      key: 'change',
      width: 115,
      align: 'right',
      render: (_: unknown, row: PublicFundPortfolioStockItem) => {
        const cur = row.holdings[latest]?.ratio;
        const base = prev ? row.holdings[prev]?.ratio : undefined;
        if (cur == null || base == null) return <span className="text-xs text-tertiary-text">--</span>;
        return <ChangeText value={cur - base} unit="pp" />;
      },
    },
  ];

  return (
    <div className="px-1 py-1">
      <div className="mb-1.5 flex items-center gap-2 text-xs text-secondary-text">
        <span className="font-medium text-foreground">{fundName || detail.name || tsCode}</span>
        <span>最近 {periods.length} 个报告期重仓股（季报前十大 / 中年报取占比前 20）</span>
      </div>
      <Table<PublicFundPortfolioStockItem>
        rowKey="symbol"
        columns={columns}
        dataSource={detail.items}
        size="small"
        pagination={false}
        scroll={{ y: 300 }}
      />
    </div>
  );
};

// ── 行业仓位变化曲线（行业展开后展示） ────────────────────────

// 客户端缓存：避免重复展开同一行业时重复请求
const industryTrendCache = new Map<string, PublicFundIndustryTrendPoint[]>();

const IndustryTrendChart: React.FC<{ industry: string }> = ({ industry }) => {
  const [points, setPoints] = useState<PublicFundIndustryTrendPoint[] | null>(
    industryTrendCache.get(industry) ?? null,
  );
  const [isLoading, setIsLoading] = useState(!industryTrendCache.has(industry));

  useEffect(() => {
    const cached = industryTrendCache.get(industry);
    if (cached) {
      setPoints(cached);
      setIsLoading(false);
      return;
    }
    let alive = true;
    setIsLoading(true);
    fetchIndustryTrend(industry)
      .then((resp) => {
        const item = resp.items.find((i) => i.industry === industry) ?? null;
        if (item && alive && item.points.length > 0) {
          industryTrendCache.set(industry, item.points);
          setPoints(item.points);
        }
      })
      .catch(() => {})
      .finally(() => {
        if (alive) setIsLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [industry]);

  if (isLoading) {
    return (
      <div className="flex items-center py-3 text-xs text-secondary-text">
        <Loader2 className="mr-1.5 h-3.5 w-3.5 animate-spin" />
        加载仓位变化趋势…
      </div>
    );
  }
  if (!points || points.length < 2) return null;
  return (
    <div className="rounded-lg border border-tertiary-text/20 px-3 py-2">
      <div className="mb-1 flex items-center justify-between">
        <span className="text-xs font-medium text-foreground">仓位占比变化（%）</span>
        <span className="text-[10px] text-tertiary-text">
          季报期仅披露前十大重仓，占比偏低属披露口径差异
        </span>
      </div>
      <ResponsiveContainer width="100%" height={160}>
        <LineChart data={points} margin={{ top: 8, right: 16, bottom: 0, left: 0 }}>
          <XAxis
            dataKey="report_date"
            tick={{ fontSize: 10 }}
            tickFormatter={(v: string) => v.slice(2)}
          />
          <YAxis
            width={44}
            tick={{ fontSize: 10 }}
            tickFormatter={(v: number) => `${v}%`}
            domain={['auto', 'auto']}
          />
          <Tooltip formatter={(v) => [`${Number(v).toFixed(2)}%`, '仓位占比']} />
          <Line
            type="monotone"
            dataKey="share_pct"
            stroke="#f87171"
            strokeWidth={2}
            dot={{ r: 3 }}
            activeDot={{ r: 4 }}
          />
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
};

// ── 行业两融余额网格（x 轴日期 / y 轴行业，红涨绿跌背景） ──────────
type MarginRow = { industry: string; values: Record<string, number>; chg: Record<string, number | null> };

// 行业展开：行业内所有个股逐日融资余额（与外层网格同款红涨绿跌）
// 客户端缓存：避免重复展开同一行业时重复请求
const industryStocksMarginCache = new Map<string, PublicFundIndustryStocksMarginResponse>();

const IndustryStocksPanel: React.FC<{ industry: string; days: number }> = ({ industry, days }) => {
  const [data, setData] = useState<PublicFundIndustryStocksMarginResponse | null>(
    industryStocksMarginCache.get(industry) ?? null,
  );
  const [isLoading, setIsLoading] = useState(!industryStocksMarginCache.has(industry));
  const [error, setError] = useState<string | null>(null);
  const wrapRef = useRef<HTMLDivElement>(null);

  // 默认水平滚动到最新日期（最右列），数据加载完成后执行一次
  useEffect(() => {
    if (!data) return;
    const raf = requestAnimationFrame(() => {
      const el = wrapRef.current?.querySelector<HTMLElement>('.ant-table-body');
      if (el) el.scrollLeft = el.scrollWidth;
    });
    return () => cancelAnimationFrame(raf);
  }, [data]);

  useEffect(() => {
    const cached = industryStocksMarginCache.get(industry);
    if (cached) {
      setData(cached);
      setIsLoading(false);
      setError(null);
      return;
    }
    let alive = true;
    setIsLoading(true);
    setError(null);
    fetchIndustryMarginStocks(industry, days)
      .then((d) => {
        industryStocksMarginCache.set(industry, d);
        if (alive) setData(d);
      })
      .catch((e) => {
        if (alive) setError(e instanceof Error ? e.message : '加载失败');
      })
      .finally(() => {
        if (alive) setIsLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [industry, days]);

  if (isLoading) {
    return (
      <div className="flex items-center py-3 text-xs text-secondary-text">
        <Loader2 className="mr-1.5 h-3.5 w-3.5 animate-spin" />
        加载行业内个股融资余额…
      </div>
    );
  }
  if (error) {
    return <div className="py-3 text-xs text-tertiary-text">个股融资余额加载失败：{error}</div>;
  }
  if (!data || data.items.length === 0) {
    return <div className="py-3 text-xs text-tertiary-text">该行业暂无已映射个股</div>;
  }

  const columns: ColumnsType<PublicFundIndustryStocksMarginResponse['items'][number]> = [
    {
      title: '代码',
      dataIndex: 'code',
      key: 'code',
      fixed: 'left' as const,
      width: 90,
      sorter: (a, b) => a.code.localeCompare(b.code),
      render: (c: string) => <span className="font-mono text-xs">{c}</span>,
    },
    {
      title: '名称',
      dataIndex: 'name',
      key: 'name',
      fixed: 'left' as const,
      width: 110,
      sorter: (a, b) => (a.name ?? '').localeCompare(b.name ?? ''),
      render: (n: string | null | undefined, row) => (
        <span className="text-sm text-foreground" title={row.code}>{n || row.code}</span>
      ),
    },
    ...data.dates.map((date) => ({
      title: <span className="font-mono">{date.slice(5)}</span>,
      key: date,
      width: 84,
      align: 'right' as const,
      onCell: (row: PublicFundIndustryStocksMarginResponse['items'][number]) => ({
        style: { backgroundColor: marginCellBg(row.changes[date], 6) },
      }),
      render: (_: unknown, row: PublicFundIndustryStocksMarginResponse['items'][number]) => {
        const v = row.values[date];
        const chg = row.changes[date];
        return (
          <span
            className="font-mono text-xs text-foreground"
            title={chg != null ? `${chg > 0 ? '+' : ''}${chg.toFixed(2)}%` : ''}
          >
            {v != null ? v.toFixed(1) : '--'}
          </span>
        );
      },
    })),
  ];

  return (
    <div ref={wrapRef} className="px-1 py-1">
      <div className="mb-1.5 text-xs text-secondary-text">
        <span className="font-medium text-foreground">{data.industry}</span>
        {' · '}{data.items.length} 只个股逐日融资余额（亿元，按最新余额降序）·
        无两融标的显示 -- · 悬停单元格可看精确涨跌
      </div>
      <Table<PublicFundIndustryStocksMarginResponse['items'][number]>
        rowKey="code"
        columns={columns}
        dataSource={data.items}
        size="small"
        pagination={false}
        scroll={{ x: 200 + data.dates.length * 84, y: 320 }}
      />
    </div>
  );
};

const IndustryMarginGrid: React.FC<{ data: PublicFundIndustryMarginResponse }> = ({ data }) => {
  const wrapRef = useRef<HTMLDivElement>(null);

  // 默认水平滚动到最新日期（最右列）
  useEffect(() => {
    const raf = requestAnimationFrame(() => {
      const el = wrapRef.current?.querySelector<HTMLElement>('.ant-table-body');
      if (el) el.scrollLeft = el.scrollWidth;
    });
    return () => cancelAnimationFrame(raf);
  }, [data]);

  const lastDate = data.dates[data.dates.length - 1];
  const rows: MarginRow[] = data.industries.map((ind) => ({
    industry: ind,
    values: data.values[ind] ?? {},
    chg: data.changes[ind] ?? {},
  }));

  // 每日合计：统计当前过滤后的行业（随搜索关键词联动）；
  // 首列环比基于基准日合计（base_date），后续列由相邻合计环比
  const totals = useMemo(() => {
    const values: Record<string, number | null> = {};
    for (const d of data.dates) {
      let s = 0;
      let has = false;
      for (const row of rows) {
        const v = row.values[d];
        if (v != null) {
          s += v;
          has = true;
        }
      }
      values[d] = has ? s : null;
    }
    const changes: Record<string, number | null> = {};
    let prev: number | null = null;
    if (data.base_date) {
      let s = 0;
      let has = false;
      for (const row of rows) {
        const v = row.values[data.base_date];
        if (v != null) {
          s += v;
          has = true;
        }
      }
      prev = has ? s : null;
    }
    for (const d of data.dates) {
      const cur = values[d];
      changes[d] = cur != null && prev != null && prev > 0 ? (cur / prev - 1) * 100 : null;
      if (cur != null) prev = cur;
    }
    return { values, changes };
  }, [rows, data]);

  const columns: ColumnsType<MarginRow> = [
    {
      title: '行业',
      dataIndex: 'industry',
      key: 'industry',
      fixed: 'left',
      width: 130,
      sorter: (a, b) => (a.values[lastDate] ?? 0) - (b.values[lastDate] ?? 0),
      render: (ind: string, row) => (
        <div className="flex flex-col leading-tight">
          <span className="text-sm font-medium text-foreground">{ind}</span>
          <span className="font-mono text-xs text-secondary-text">
            {row.values[lastDate] != null ? `${row.values[lastDate].toLocaleString('zh-CN')} 亿` : '--'}
          </span>
        </div>
      ),
    },
    ...data.dates.map((date) => ({
      title: <span className="font-mono">{date.slice(5)}</span>,
      key: date,
      width: 84,
      align: 'right' as const,
      onCell: (row: MarginRow) => ({ style: { backgroundColor: marginCellBg(row.chg[date], 6) } }),
      render: (_: unknown, row: MarginRow) => {
        const v = row.values[date];
        const chg = row.chg[date];
        return (
          <span
            className="font-mono text-xs text-foreground"
            title={chg != null ? `${chg > 0 ? '+' : ''}${chg.toFixed(2)}%` : ''}
          >
            {v != null ? v.toFixed(1) : '--'}
          </span>
        );
      },
    })),
  ];
  return (
    <div ref={wrapRef} className="space-y-2">
      <div className="text-xs text-secondary-text">
        行业融资余额网格（亿元）· <span className="text-red-400">红</span> = 较上一交易日上涨，
        <span className="text-green-400">绿</span> = 下降，颜色深浅代表幅度 ·
        数据来源：Tushare margin_detail（按同花顺行业聚合，仅统计已映射个股，ETF/未映射标的不计入）·
        底部「每日合计」统计当前筛选的行业（随搜索联动）·
        两融数据 T+1 公布，最新交易日 <span className="font-mono">{data.latest_date}</span>，
        悬停单元格可看精确涨跌 · 点击行首箭头展开行业内个股明细
      </div>
      <Table<MarginRow>
        rowKey="industry"
        columns={columns}
        dataSource={rows}
        size="small"
        sticky
        pagination={false}
        expandable={{
          defaultExpandAllRows: false,
          expandedRowRender: (record) => (
            <IndustryStocksPanel industry={record.industry} days={data.dates.length} />
          ),
        }}
        scroll={{ x: 130 + data.dates.length * 84, y: 'calc(100vh - 320px)' }}
        summary={() => (
          <Table.Summary fixed>
            <Table.Summary.Row>
              {/* 展开箭头列占位（antd 为 expandable 表格自动插入，约 48px），否则合计行整体左移一列 */}
              <Table.Summary.Cell index={0} />
              <Table.Summary.Cell index={1} align="left">
                <span className="text-sm font-medium text-foreground">
                  每日合计
                </span>
              </Table.Summary.Cell>
              {data.dates.map((date) => {
                const chg = totals.changes[date];
                const v = totals.values[date];
                return (
                  <Table.Summary.Cell
                    key={date}
                    index={data.dates.indexOf(date) + 2}
                    align="right"
                  >
                    {/* antd v6 Summary.Cell 不透传 style，用内层填充铺满背景 */}
                    <div
                      className="-m-2 p-2"
                      style={{ backgroundColor: marginCellBg(chg, 6) }}
                    >
                      <span
                        className="font-mono text-xs font-medium text-foreground"
                        title={chg != null ? `较上一交易日 ${chg > 0 ? '+' : ''}${chg.toFixed(2)}%` : ''}
                      >
                        {v != null ? v.toFixed(1) : '--'}
                      </span>
                    </div>
                  </Table.Summary.Cell>
                );
              })}
            </Table.Summary.Row>
          </Table.Summary>
        )}
      />
    </div>
  );
};

// ── ETF 两融余额网格（按品种分组，红涨绿跌背景） ──────────────────
const EtfMarginGrid: React.FC<{
  data: PublicFundEtfMarginResponse;
  keyword: string;
  merged: boolean;
  onToggleMerged: (m: boolean) => void;
}> = ({ data, keyword, merged, onToggleMerged }) => {
  const wrapRef = useRef<HTMLDivElement>(null);
  const [group, setGroup] = useState<string>('全部');

  // 默认水平滚动到最新日期（最右列）
  useEffect(() => {
    const raf = requestAnimationFrame(() => {
      const el = wrapRef.current?.querySelector<HTMLElement>('.ant-table-body');
      if (el) el.scrollLeft = el.scrollWidth;
    });
    return () => cancelAnimationFrame(raf);
  }, [data, group, keyword]);

  const lastDate = data.dates[data.dates.length - 1];
  const kw = keyword.toLowerCase();
  const rows = data.items.filter((it) => {
    if (group !== '全部' && it.group !== group) return false;
    if (kw && !it.code.toLowerCase().includes(kw) && !matchKw(kw, it.name)) return false;
    return true;
  });

  // 每日合计：统计当前过滤后的行（随分组 Tab / 搜索关键词联动）；
  // 首列环比基于基准日合计（各行 base_value 加总），后续列由相邻合计环比
  const totals = useMemo(() => {
    const values: Record<string, number | null> = {};
    for (const d of data.dates) {
      let s = 0;
      let has = false;
      for (const it of rows) {
        const v = it.values[d];
        if (v != null) {
          s += v;
          has = true;
        }
      }
      values[d] = has ? s : null;
    }
    const changes: Record<string, number | null> = {};
    let prev: number | null = null;
    for (const it of rows) {
      if (it.base_value != null) prev = (prev ?? 0) + it.base_value;
    }
    for (const d of data.dates) {
      const cur = values[d];
      changes[d] = cur != null && prev != null && prev > 0 ? (cur / prev - 1) * 100 : null;
      if (cur != null) prev = cur;
    }
    return { values, changes };
  }, [rows, data]);

  const groupCounts = useMemo(() => {
    const kw2 = keyword.toLowerCase();
    const cnt: Record<string, number> = { 全部: 0 };
    for (const it of data.items) {
      if (kw2 && !it.code.toLowerCase().includes(kw2) && !matchKw(kw2, it.name)) continue;
      cnt['全部'] = (cnt['全部'] ?? 0) + 1;
      cnt[it.group] = (cnt[it.group] ?? 0) + 1;
    }
    return cnt;
  }, [data, keyword]);

  const columns: ColumnsType<PublicFundEtfMarginItem> = [
    {
      title: '代码',
      dataIndex: 'code',
      key: 'code',
      fixed: 'left',
      width: 92,
      sorter: (a, b) => a.code.localeCompare(b.code),
      render: (c: string) => <span className="font-mono text-sm text-foreground">{c}</span>,
    },
    {
      title: '名称',
      dataIndex: 'name',
      key: 'name',
      fixed: 'left',
      width: 170,
      sorter: (a, b) => (a.values[lastDate] ?? 0) - (b.values[lastDate] ?? 0),
      render: (n: string | null | undefined, row) => (
        <div className="flex flex-col leading-tight">
          <span className="text-sm text-foreground">
            {n ?? '--'}
            {merged && row.etf_count > 1 ? (
              <span className="ml-1 text-xs text-secondary-text">({row.etf_count}只)</span>
            ) : null}
          </span>
          <span className="font-mono text-xs text-secondary-text">
            {row.values[lastDate] != null ? `${row.values[lastDate].toLocaleString('zh-CN')} 亿` : '--'}
            {' · '}{row.group}
          </span>
        </div>
      ),
    },
    ...data.dates.map((date) => ({
      title: <span className="font-mono">{date.slice(5)}</span>,
      key: date,
      width: 84,
      align: 'right' as const,
      onCell: (row: PublicFundEtfMarginItem) => ({
        style: { backgroundColor: marginCellBg(row.changes[date], 6) },
      }),
      render: (_: unknown, row: PublicFundEtfMarginItem) => {
        const v = row.values[date];
        const chg = row.changes[date];
        return (
          <span
            className="font-mono text-xs text-foreground"
            title={chg != null ? `${chg > 0 ? '+' : ''}${chg.toFixed(2)}%` : ''}
          >
            {v != null ? v.toFixed(1) : '--'}
          </span>
        );
      },
    })),
  ];

  return (
    <div ref={wrapRef} className="space-y-2">
      <div className="flex flex-wrap items-center gap-2">
        <Segmented<string>
          value={group}
          onChange={(v) => setGroup(v)}
          options={[{ label: `全部 (${groupCounts['全部'] ?? 0})`, value: '全部' },
            ...data.groups.map((g) => ({ label: `${g} (${groupCounts[g] ?? 0})`, value: g }))]}
        />
        <Segmented<boolean>
          value={merged}
          onChange={(v) => onToggleMerged(v)}
          options={[
            { label: '单只', value: false },
            { label: '按指数合并', value: true },
          ]}
        />
        <span className="text-xs text-secondary-text">
          ETF 融资余额网格（亿元）· <span className="text-red-400">红</span> = 较上一交易日上涨，
          <span className="text-green-400">绿</span> = 下降，颜色深浅代表幅度 ·
          底部「每日合计」统计当前筛选的数据（随分组与搜索联动）·
          两融数据 T+1 公布，最新交易日 <span className="font-mono">{data.latest_date}</span>，
          悬停单元格可看精确涨跌
        </span>
      </div>
      <Table<PublicFundEtfMarginItem>
        rowKey="code"
        columns={columns}
        dataSource={rows}
        size="small"
        sticky
        pagination={false}
        scroll={{ x: 270 + data.dates.length * 84, y: 'calc(100vh - 360px)' }}
        summary={() => (
          <Table.Summary fixed>
            <Table.Summary.Row>
              <Table.Summary.Cell index={0} align="left">
                <span className="text-xs font-medium text-foreground">Σ</span>
              </Table.Summary.Cell>
              <Table.Summary.Cell index={1} align="left">
                <span className="text-sm font-medium text-foreground">
                  每日合计（当前 {rows.length} 条）
                </span>
              </Table.Summary.Cell>
              {data.dates.map((date) => {
                const chg = totals.changes[date];
                const v = totals.values[date];
                return (
                  <Table.Summary.Cell
                    key={date}
                    index={data.dates.indexOf(date) + 2}
                    align="right"
                  >
                    {/* antd v6 Summary.Cell 不透传 style，用内层填充铺满背景 */}
                    <div
                      className="-m-2 p-2"
                      style={{ backgroundColor: marginCellBg(chg, 6) }}
                    >
                      <span
                        className="font-mono text-xs font-medium text-foreground"
                        title={chg != null ? `较上一交易日 ${chg > 0 ? '+' : ''}${chg.toFixed(2)}%` : ''}
                      >
                        {v != null ? v.toFixed(1) : '--'}
                      </span>
                    </div>
                  </Table.Summary.Cell>
                );
              })}
            </Table.Summary.Row>
          </Table.Summary>
        )}
      />
    </div>
  );
};

const PublicFundPage: React.FC = () => {
  const [view, setView] = useState<ViewKey>('funds');
  const [data, setData] = useState<PublicFundPortfolioTopResponse | null>(null);
  const [industryData, setIndustryData] = useState<PublicFundIndustryResponse | null>(null);
  const [navData, setNavData] = useState<PublicFundNavResponse | null>(null);
  const [marginData, setMarginData] = useState<PublicFundIndustryMarginResponse | null>(null);
  const [etfData, setEtfData] = useState<PublicFundEtfMarginResponse | null>(null);
  const [etfLoading, setEtfLoading] = useState(false);
  const [etfMerged, setEtfMerged] = useState(false);
  const [isLoading, setIsLoading] = useState(true);
  const [navLoading, setNavLoading] = useState(false);
  const [marginLoading, setMarginLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(50);
  const [sortBy, setSortBy] = useState<string | null>(null);
  const [sortOrder, setSortOrder] = useState<'asc' | 'desc'>('desc');
  // 基金全量视图独立分页/排序状态
  const [navPage, setNavPage] = useState(1);
  const [navPageSize, setNavPageSize] = useState(50);
  const [navSortBy, setNavSortBy] = useState<string | null>('chg_ytd');
  const [navSortOrder, setNavSortOrder] = useState<'asc' | 'desc'>('desc');
  // 模糊搜索（所有视图共用一个输入框）：searchText 即时回显，keyword 防抖后生效
  // 个股全量/基金全量走服务端过滤；行业仓位/行业两融数据全量在内存，前端过滤
  const [searchText, setSearchText] = useState('');
  const [keyword, setKeyword] = useState('');
  // 行业两融/ETF 数据最近拉取时间（ref 不触发渲染；切回 Tab 超 5 分钟自动重拉）
  const marginFetchedAtRef = useRef(0);
  const etfFetchedAtRef = useRef(0);

  useEffect(() => {
    const timer = setTimeout(() => {
      setKeyword(searchText.trim());
      setPage(1);
      setNavPage(1);
    }, 400);
    return () => clearTimeout(timer);
  }, [searchText]);

  const load = useCallback(async () => {
    setIsLoading(true);
    setError(null);
    try {
      const [topResp, indResp] = await Promise.all([
        fetchPortfolioTop(page, pageSize, sortBy, sortOrder, keyword || null),
        view === 'stocks' && industryData ? Promise.resolve(industryData) : fetchPortfolioIndustry(0).catch(() => null),
      ]);
      setData(topResp);
      setIndustryData(indResp);
    } catch (err) {
      setError(err instanceof Error ? err.message : '加载失败');
    } finally {
      setIsLoading(false);
    }
    // industryData 仅用于判断是否已加载，避免翻页时重复请求
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [page, pageSize, sortBy, sortOrder, keyword]);

  useEffect(() => {
    void load();
  }, [load]);

  const loadFunds = useCallback(async () => {
    setNavLoading(true);
    try {
      const resp = await fetchNavOverview(navPage, navPageSize, navSortBy, navSortOrder, keyword || null);
      setNavData(resp);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : '加载失败');
    } finally {
      setNavLoading(false);
    }
  }, [navPage, navPageSize, navSortBy, navSortOrder, keyword]);

  // 仅在切到基金全量视图或其分页/排序变化时请求
  useEffect(() => {
    if (view === 'funds') void loadFunds();
  }, [view, loadFunds]);

  const loadMargin = useCallback(async () => {
    setMarginLoading(true);
    try {
      const resp = await fetchIndustryMargin(30);
      setMarginData(resp);
      marginFetchedAtRef.current = Date.now();
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : '加载失败');
    } finally {
      setMarginLoading(false);
    }
  }, []);

  const loadEtfMargin = useCallback(async (merged = false) => {
    setEtfLoading(true);
    try {
      const resp = await fetchEtfMargin(30, merged);
      setEtfData(resp);
      etfFetchedAtRef.current = Date.now();
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : '加载失败');
    } finally {
      setEtfLoading(false);
    }
  }, []);

  // 切到行业两融/ETF 视图时：首次请求；已有数据但超过 5 分钟（跨交易日可能已披露新数据）也重拉
  useEffect(() => {
    if (view === 'margin' && Date.now() - marginFetchedAtRef.current > 5 * 60_000) void loadMargin();
    if (view === 'etf' && Date.now() - etfFetchedAtRef.current > 5 * 60_000) void loadEtfMargin(etfMerged);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [view, loadMargin, loadEtfMargin]);

  // 合并方式切换时重新取数
  const toggleEtfMerged = useCallback((m: boolean) => {
    setEtfMerged(m);
    void loadEtfMargin(m);
  }, [loadEtfMargin]);

  const activeReportDate = view === 'funds'
    ? navData?.nav_date
    : view === 'margin' || view === 'etf'
      ? null
      : view === 'industry' ? industryData?.report_date : data?.report_date;

  // 刷新按钮按当前 Tab 分发（此前只调 load()，对 ETF/行业两融无效）
  const anyLoading = isLoading || navLoading || marginLoading || etfLoading;
  const handleRefresh = useCallback(() => {
    if (view === 'funds') void loadFunds();
    else if (view === 'etf') void loadEtfMargin(etfMerged);
    else if (view === 'margin') void loadMargin();
    else void load(); // stocks / industry：load 会同时刷新行业仓位数据
  }, [view, load, loadFunds, loadMargin, loadEtfMargin, etfMerged]);

  // 行业仓位：前端模糊过滤行业名称（数据全量在内存，无需请求；支持拼音）
  const filteredIndustryData = useMemo(() => {
    const kw = keyword.toLowerCase();
    if (!kw || !industryData) return industryData;
    return {
      ...industryData,
      industries: industryData.industries.filter((i) => matchKw(kw, i.industry)),
    };
  }, [industryData, keyword]);

  // 行业两融：前端模糊过滤行业名称（支持拼音）
  const filteredMarginData = useMemo(() => {
    const kw = keyword.toLowerCase();
    if (!kw || !marginData) return marginData;
    const inds = marginData.industries.filter((i) => matchKw(kw, i));
    return {
      ...marginData,
      industries: inds,
      values: Object.fromEntries(inds.map((i) => [i, marginData.values[i]])),
      changes: Object.fromEntries(inds.map((i) => [i, marginData.changes[i]])),
    };
  }, [marginData, keyword]);

  const searchPlaceholder = view === 'funds'
    ? '搜索基金代码/名称'
    : view === 'stocks'
      ? '搜索代码/名称/行业'
      : view === 'etf'
        ? '搜索ETF代码/名称'
        : '搜索行业';

  return (
    <AppPage className="max-w-none px-2 md:px-3">
      <div className="space-y-4">
        <div className="flex items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            <Landmark className="h-5 w-5 text-tertiary-text" />
            <h1 className="text-lg font-semibold">公募</h1>
            {activeReportDate ? (
              <span className="text-xs text-secondary-text">报告期 {activeReportDate}</span>
            ) : null}
          </div>
          <div className="flex items-center gap-2">
            <Segmented<ViewKey>
              value={view}
              onChange={(v) => setView(v)}
              options={[
                { label: '基金全量', value: 'funds' },
                { label: '个股全量', value: 'stocks' },
                { label: 'ETF两融', value: 'etf' },
                { label: '行业两融', value: 'margin' },
                { label: '行业仓位', value: 'industry' },
              ]}
            />
            <div className="w-44 shrink-0">
              <Input
                allowClear
                value={searchText}
                onChange={(e) => setSearchText(e.target.value)}
                placeholder={searchPlaceholder}
                prefix={<Search className="h-3.5 w-3.5 shrink-0 text-tertiary-text" />}
              />
            </div>
            <Button variant="secondary" size="sm" disabled={anyLoading} onClick={handleRefresh} className="shrink-0 whitespace-nowrap">
              <RefreshCw className={`mr-1.5 h-3.5 w-3.5 ${anyLoading ? 'animate-spin' : ''}`} />
              刷新
            </Button>
          </div>
        </div>

        {error ? (
          <EmptyState title="加载失败" description={error} />
        ) : isLoading && !data && !industryData ? (
          // 仅首次加载显示全屏 loading；排序/翻页触发的刷新用表格内 loading 遮罩，避免表格闪没
          <div className="flex items-center justify-center py-16 text-secondary-text">
            <Loader2 className="mr-2 h-4 w-4 animate-spin" />
            加载中…
          </div>
        ) : view === 'funds' ? (
          navLoading && !navData ? (
            <div className="flex items-center justify-center py-16 text-secondary-text">
              <Loader2 className="mr-2 h-4 w-4 animate-spin" />
              加载中…
            </div>
          ) : !navData ? (
            <EmptyState
              title="暂无基金净值数据"
              description="public_fund_nav 表为空，请先运行 scripts/backfill_public_fund_nav.py"
            />
          ) : navData.items.length === 0 ? (
            <EmptyState
              title="无匹配基金"
              description={`没有基金匹配关键词「${navData.keyword ?? ''}」，请更换关键词或清空搜索`}
            />
          ) : (
            <>
              <div className="text-xs text-secondary-text">
                {navData.keyword ? (
                  <>关键词「<span className="font-medium text-foreground">{navData.keyword}</span>」匹配{' '}
                  <span className="font-medium text-foreground">{navData.total.toLocaleString('zh-CN')}</span> 只基金</>
                ) : (
                  <>共 {navData.total.toLocaleString('zh-CN')} 只基金</>
                )}
                {' '}· 最新净值日期{' '}
                <span className="font-mono">{navData.nav_date}</span> ·
                区间涨跌幅按复权净值计算（口径异常自动退化用累计/单位净值） · 红涨绿跌
              </div>
              <Table<PublicFundNavItem>
                rowKey="ts_code"
                columns={navColumns}
                dataSource={navData.items}
                size="small"
                loading={navLoading}
                sticky
                expandable={{
                  defaultExpandAllRows: false,
                  expandedRowRender: (record) => (
                    <FundHoldingsPanel tsCode={record.ts_code} fundName={record.name} />
                  ),
                }}
                scroll={{ y: 'calc(100vh - 300px)' }}
                pagination={{
                  current: navData.page,
                  pageSize: navData.page_size,
                  total: navData.total,
                  showSizeChanger: true,
                  pageSizeOptions: [20, 50, 100, 200],
                  showTotal: (t, range) => `第 ${range[0]}-${range[1]} 条，共 ${t.toLocaleString('zh-CN')} 只`,
                }}
                onChange={(pag, _filters, sorter) => {
                  const s = Array.isArray(sorter) ? sorter[0] : sorter;
                  if (s && s.order) {
                    setNavSortBy(String(s.field));
                    setNavSortOrder(s.order === 'ascend' ? 'asc' : 'desc');
                  } else if (s && !s.order) {
                    setNavSortBy(null);
                  }
                  if (pag.current !== navPage || pag.pageSize !== navPageSize) {
                    setNavPage(pag.current ?? 1);
                    setNavPageSize(pag.pageSize ?? 50);
                  } else if (s) {
                    // 仅排序变化时回到第 1 页
                    setNavPage(1);
                  }
                }}
              />
            </>
          )
        ) : view === 'industry' ? (
          !industryData || industryData.industries.length === 0 ? (
            <EmptyState
              title="暂无行业仓位数据"
              description="行业聚合失败或 public_fund_portfolio 表为空"
            />
          ) : filteredIndustryData.industries.length === 0 ? (
            <EmptyState
              title="无匹配行业"
              description={`没有行业匹配关键词「${keyword}」，请更换关键词或清空搜索`}
            />
          ) : (
            <>
              <div className="text-xs text-secondary-text">
                公募持仓总市值 {fmtYi(industryData.total_mkv)} 亿元 ·{' '}
                {keyword ? (
                  <>关键词「<span className="font-medium text-foreground">{keyword}</span>」匹配{' '}
                  <span className="font-medium text-foreground">{filteredIndustryData.industries.length}</span> 个行业
                  （共 {industryData.industries.length} 个）</>
                ) : (
                  <>{industryData.industries.length} 个行业</>
                )} ·
                行业分类：同花顺（已映射 {industryData.mapped_symbols.toLocaleString('zh-CN')} 只，
                未分类 {industryData.unmapped_symbols.toLocaleString('zh-CN')} 只）· 点击行首箭头展开重仓个股
                {industryData.prev_report_date ? (
                  <> · 环比对比报告期 <span className="font-mono">{industryData.prev_report_date}</span></>
                ) : (
                  <> · 暂无上期数据，环比不可用</>
                )}
              </div>
              <Table<PublicFundIndustryItem>
                rowKey="industry"
                columns={industryColumns}
                dataSource={filteredIndustryData.industries}
                size="small"
                loading={isLoading}
                pagination={false}
                sticky
                scroll={{ y: 'calc(100vh - 260px)' }}
                expandable={{
                  defaultExpandAllRows: false,
                  expandedRowRender: (record) => (
                    <div className="space-y-3">
                      <IndustryTrendChart industry={record.industry} />
                      <Table<PublicFundIndustryItem['top_stocks'][number]>
                        rowKey="symbol"
                        columns={industryStockColumns}
                        dataSource={record.top_stocks}
                        size="small"
                        pagination={false}
                        scroll={{ y: 360 }}
                      />
                    </div>
                  ),
                  rowExpandable: (record) => record.top_stocks.length > 0,
                }}
              />
            </>
          )
        ) : view === 'margin' ? (
          marginLoading && !marginData ? (
            <div className="flex items-center justify-center py-16 text-secondary-text">
              <Loader2 className="mr-2 h-4 w-4 animate-spin" />
              加载中…
            </div>
          ) : !marginData ? (
            <EmptyState
              title="暂无行业两融数据"
              description="industry_margin_daily 表为空，请先运行 scripts/backfill_industry_margin.py"
            />
          ) : filteredMarginData.industries.length === 0 ? (
            <EmptyState
              title="无匹配行业"
              description={`没有行业匹配关键词「${keyword}」，请更换关键词或清空搜索`}
            />
          ) : (
            <IndustryMarginGrid data={filteredMarginData} />
          )
        ) : view === 'etf' ? (
          etfLoading && !etfData ? (
            <div className="flex items-center justify-center py-16 text-secondary-text">
              <Loader2 className="mr-2 h-4 w-4 animate-spin" />
              加载中…
            </div>
          ) : !etfData || etfData.items.length === 0 ? (
            <EmptyState
              title="暂无 ETF 两融数据"
              description="margin_detail 表中无 ETF 记录（沪 51/56/58、深 15 开头代码）"
            />
          ) : (
            <EtfMarginGrid data={etfData} keyword={keyword} merged={etfMerged} onToggleMerged={toggleEtfMerged} />
          )
        ) : !data || data.items.length === 0 ? (
          <EmptyState
            title="暂无公募持仓数据"
            description="public_fund_portfolio 表为空，请先运行 scripts/backfill_public_fund_portfolio.py"
          />
        ) : (
          <>
            <div className="text-xs text-secondary-text">
              {data.keyword ? (
                <>关键词「<span className="font-medium text-foreground">{data.keyword}</span>」匹配{' '}
                <span className="font-medium text-foreground">{data.total_symbols.toLocaleString('zh-CN')}</span> 只个股 ·
                （全报告期 {data.total_rows.toLocaleString('zh-CN')} 条持仓记录）</>
              ) : (
                <>共 {data.total_symbols.toLocaleString('zh-CN')} 只个股 · {data.total_rows.toLocaleString('zh-CN')} 条持仓记录 ·
                按持仓市值降序</>
              )}
              {data.prev_report_date ? (
                <> · 环比对比报告期 <span className="font-mono">{data.prev_report_date}</span></>
              ) : (
                <> · 暂无上期数据，环比不可用</>
              )}
              {data.margin_date ? (
                <> · 融资余额数据日 <span className="font-mono">{data.margin_date}</span>，
                <span className="text-red-400">红</span> = 较上一交易日上涨，
                <span className="text-green-400">绿</span> = 下降</>
              ) : null}
              · 数据来源：Tushare fund_portfolio / margin_detail
              <span className="ml-1 text-tertiary-text">
                （季报仅披露前十大重仓，与中/年报全量持仓的环比数值偏保守，仅供参考）
              </span>
            </div>
            <Table<PublicFundPortfolioTopItem>
              rowKey="symbol"
              columns={stockColumns(data.margin_date)}
              dataSource={data.items}
              size="small"
              loading={isLoading}
              sticky
              scroll={{ y: 'calc(100vh - 300px)' }}
              pagination={{
                current: data.page,
                pageSize: data.page_size,
                total: data.total_symbols,
                showSizeChanger: true,
                pageSizeOptions: [20, 50, 100, 200],
                showTotal: (t, range) => `第 ${range[0]}-${range[1]} 条，共 ${t.toLocaleString('zh-CN')} 只`,
              }}
              onChange={(pag, _filters, sorter) => {
                const s = Array.isArray(sorter) ? sorter[0] : sorter;
                if (s && s.order) {
                  setSortBy(String(s.field));
                  setSortOrder(s.order === 'ascend' ? 'asc' : 'desc');
                } else if (s && !s.order) {
                  setSortBy(null);
                }
                if (pag.current !== page || pag.pageSize !== pageSize) {
                  setPage(pag.current ?? 1);
                  setPageSize(pag.pageSize ?? 50);
                } else if (s) {
                  // 仅排序变化时回到第 1 页
                  setPage(1);
                }
              }}
            />
          </>
        )}
      </div>
    </AppPage>
  );
};

export default PublicFundPage;

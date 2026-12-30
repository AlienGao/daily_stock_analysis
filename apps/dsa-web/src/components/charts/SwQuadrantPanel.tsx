// 申万行业位置象限：2×2 散点图（市盈率×成交额 / 市盈率×换手率 / 市盈率×价格 / 成交额×换手率）
// 数据源：/api/v1/market/sw-quadrant（申万二级行业 sw_daily 四指标滚动分位轨迹）
// 交互：分级下拉选行业（一级分组 + 二级行业）→ 橙色高亮其最新点位；点击任意点切换选中行业；右上角切换轨迹时间间段
import type React from 'react';
import { useEffect, useMemo, useRef, useState } from 'react';
import { Segmented, Select, Spin, Table } from 'antd';
import { Loader2 } from 'lucide-react';
import * as echarts from 'echarts/core';
import { LinesChart, ScatterChart } from 'echarts/charts';
import {
  GridComponent,
  MarkLineComponent,
  TooltipComponent,
} from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import {
  fetchSwQuadrant,
  fetchSwQuadrantMembers,
  type SwMemberResponse,
  type SwQuadrantResponse,
  type SwQuadrantSeries,
  type SwQuadrantSpan,
} from '../../api/publicFund';
import { isDelistedSwMemberName } from '../../utils/swMemberDelisting';

echarts.use([CanvasRenderer, ScatterChart, LinesChart, GridComponent, TooltipComponent, MarkLineComponent]);

const DOT_BLUE = '#60a5fa';
const ORANGE = '#f59e0b';
const GOLD = '#f3ca86';
const AXIS_TEXT = '#64748b';
const SPLIT_LINE = 'rgba(148,163,184,0.12)';

// 轨迹时间间段 → 请求 span
const SPAN_OPTIONS: { label: string; value: SwQuadrantSpan }[] = [
  { label: '近1个月', value: '1m' },
  { label: '近3个月', value: '3m' },
  { label: '近半年', value: '6m' },
  { label: '近1年', value: '1y' },
  { label: '近3年', value: '3y' },
  { label: '近5年', value: '5y' },
  { label: '全部', value: 'all' },
];

const METRIC_NAMES = ['市盈率', '成交额', '换手率', '价格'];

// 四张图的指标组合：[x 指标, y 指标]（vals 下标：0 日期, 1 市盈率, 2 成交额, 3 换手率, 4 价格）
const CHARTS: { xi: number; yi: number; title: string }[] = [
  { xi: 1, yi: 2, title: '市盈率 × 成交额' },
  { xi: 1, yi: 3, title: '市盈率 × 换手率' },
  { xi: 1, yi: 4, title: '市盈率 × 价格' },
  { xi: 2, yi: 3, title: '成交额 × 换手率' },
];

// 模块级缓存：span → 响应（切 tab 回来不重拉）
const respCache = new Map<SwQuadrantSpan, SwQuadrantResponse>();

const fmtDate = (d: string) => (d.length === 8 ? `${d.slice(0, 4)}-${d.slice(4, 6)}-${d.slice(6)}` : d);
const fmtPct = (v: number | null | undefined) => (v == null ? '--' : `${v.toFixed(1)}%`);
const fmtSignedPct = (v: number | null | undefined) => (
  v == null ? '--' : `${v >= 0 ? '+' : ''}${v.toFixed(2)}%`
);

type Val = [string, number | null, number | null, number | null, number | null];

// 单张象限图
const QuadrantChart: React.FC<{
  title: string;
  xi: number;
  yi: number;
  series: SwQuadrantSeries[];
  industries: Record<string, string>; // code → 行业名
  selected: string | null;
  onPick: (code: string) => void;
}> = ({ title, xi, yi, series, industries, selected, onPick }) => {
  const ref = useRef<HTMLDivElement>(null);
  const chartRef = useRef<echarts.ECharts | null>(null);

  const option = useMemo(() => {
    // 全行业散点：每个行业仅取最新一个有效交易日点位（时段选择决定分位回看窗口，
    // 不再绘制时段内逐日点云——短时段下点阵噪声大，历史信息由选中行业橙色高亮承担）
    const dotData: { value: [number, number]; code: string; name: string; date: string }[] = [];
    for (const s of series) {
      for (let i = s.vals.length - 1; i >= 0; i--) {
        const v = s.vals[i];
        const x = v[xi];
        const y = v[yi];
        if (x == null || y == null) continue;
        dotData.push({ value: [x, y], code: s.code, name: industries[s.code] ?? s.code, date: fmtDate(v[0]) });
        break;
      }
    }

    const opt: Record<string, unknown> = {
      animation: false,
      grid: { left: 46, right: 18, top: 14, bottom: 44 },
      tooltip: {
        trigger: 'item',
        backgroundColor: 'rgba(15,20,30,0.95)',
        borderColor: 'rgba(255,255,255,0.15)',
        textStyle: { color: '#e2e8f0', fontSize: 12 },
        formatter: (p: { data?: { name?: string; date?: string; value?: [number, number] } }) => {
          const d = p.data;
          if (!d?.value) return '';
          return `<div style="font-weight:600;margin-bottom:2px">${d.name}</div>` +
            `<div>${METRIC_NAMES[xi - 1]} ${fmtPct(d.value[0])} · ${METRIC_NAMES[yi - 1]} ${fmtPct(d.value[1])}</div>` +
            (d.date ? `<div style="color:#94a3b8">${d.date}</div>` : '');
        },
      },
      xAxis: {
        type: 'value', min: 0, max: 100,
        axisLabel: { color: AXIS_TEXT, fontSize: 10, formatter: (v: number) => (v === 0 ? '低' : v === 100 ? '高' : String(v)) },
        splitLine: { lineStyle: { color: SPLIT_LINE } },
        name: `${METRIC_NAMES[xi - 1]} 分位`, nameLocation: 'middle', nameGap: 26,
        nameTextStyle: { color: '#94a3b8', fontSize: 11 },
        axisLine: { show: false }, axisTick: { show: false },
      },
      yAxis: {
        type: 'value', min: 0, max: 100,
        axisLabel: { color: AXIS_TEXT, fontSize: 10, formatter: (v: number) => (v === 0 ? '低' : v === 100 ? '高' : String(v)) },
        splitLine: { lineStyle: { color: SPLIT_LINE } },
        name: `${METRIC_NAMES[yi - 1]} 分位`, nameLocation: 'middle', nameGap: 30,
        nameTextStyle: { color: '#94a3b8', fontSize: 11 },
        axisLine: { show: false }, axisTick: { show: false },
      },
      series: [] as Record<string, unknown>[],
    };

    const seriesList = opt.series as Record<string, unknown>[];
    // 背景：全行业最新交易日散点（每行业 1 点）——有选中行业时不显示其余行业
    if (!selected || !series.some((s) => s.code === selected)) {
      seriesList.push({
        type: 'scatter', data: dotData, z: 3,
        itemStyle: { color: DOT_BLUE, opacity: 0.55 }, symbolSize: 3.5,
      });
    }

    // 选中行业：时段内逐日点位按交易日顺序连线（蓝色）+ 最新点橙色高亮 + 虚线十字准线
    const sel = series.find((s) => s.code === selected);
    if (sel) {
      const selName = industries[sel.code] ?? sel.code;
      const selCoords: [number, number][] = [];
      const selDots: { value: [number, number]; code: string; name: string; date: string }[] = [];
      const selPts: { x: number; y: number; date: string }[] = [];
      for (const v of sel.vals) {
        const x = v[xi];
        const y = v[yi];
        if (x == null || y == null) continue;
        const date = fmtDate(v[0]);
        selCoords.push([x, y]);
        selDots.push({ value: [x, y], code: sel.code, name: selName, date });
        selPts.push({ x, y, date });
      }
      const lastPt = selPts[selPts.length - 1] ?? null;
      if (selCoords.length >= 2) {
        // 历史连线（不含最后一段）
        const histCoords = selCoords.slice(0, -1);
        if (histCoords.length >= 2) {
          seriesList.push({
            type: 'lines', coordinateSystem: 'cartesian2d', polyline: true, z: 6,
            data: [{ coords: histCoords }],
            lineStyle: { color: DOT_BLUE, opacity: 0.35, width: 0.8 },
          });
        }
        // 最新一段：金色箭头，起点金色光晕圆点，箭头尖端停在最新点前
        const prev = selPts[selPts.length - 2];
        const last = selPts[selPts.length - 1];
        const plotW = Math.max(100, (ref.current?.clientWidth ?? 680) - 64);
        const plotH = Math.max(100, (ref.current?.clientHeight ?? 300) - 58);
        const dx = last.x - prev.x;
        const dy = last.y - prev.y;
        const segPx = Math.hypot((dx * plotW) / 100, (dy * plotH) / 100);
        const ratio = segPx > 0 ? Math.max(0.55, 1 - Math.min(9, segPx * 0.35) / segPx) : 1;
        const arrowEnd: [number, number] = [prev.x + dx * ratio, prev.y + dy * ratio];
        seriesList.push({
          type: 'lines', coordinateSystem: 'cartesian2d', polyline: false, z: 10, silent: true,
          symbol: ['none', 'arrow'], symbolSize: [0, 12],
          data: [{ coords: [[prev.x, prev.y], arrowEnd] }],
          lineStyle: { color: GOLD, opacity: 0.98, width: 2.4, cap: 'round' },
        });
        seriesList.push({
          type: 'scatter', z: 8, silent: true,
          data: [{ value: [prev.x, prev.y] }],
          symbolSize: 10,
          itemStyle: { color: GOLD, borderColor: 'rgba(243,202,134,0.28)', borderWidth: 7 },
        });
      }
      if (selDots.length > 1) {
        seriesList.push({
          type: 'scatter', data: selDots, z: 7,
          itemStyle: { color: DOT_BLUE, opacity: 0.85 }, symbolSize: 2.5,
        });
      }
      if (lastPt) {
        seriesList.push({
          type: 'scatter', z: 9, silent: false,
          data: [{ value: [lastPt.x, lastPt.y], code: sel.code, name: selName, date: lastPt.date }],
          symbolSize: 8,
          itemStyle: { color: ORANGE, borderColor: '#fff7ed', borderWidth: 1 },
          label: { show: true, formatter: industries[sel.code] ?? sel.code, position: 'top',
            color: '#fbbf24', fontSize: 11, fontWeight: 600 },
          markLine: {
            silent: true, symbol: 'none', animation: false,
            lineStyle: { color: ORANGE, opacity: 0.55, type: 'dashed', width: 1 },
            label: { show: false },
            data: [{ xAxis: lastPt.x }, { yAxis: lastPt.y }],
          },
        } as Record<string, unknown>);
      }
    }
    return opt;
  }, [series, industries, selected, xi, yi]);

  useEffect(() => {
    if (!ref.current) return;
    if (!chartRef.current) {
      chartRef.current = echarts.init(ref.current);
      chartRef.current.on('click', (params: { data?: { code?: string } }) => {
        const code = params?.data?.code;
        if (code) onPick(code);
      });
    }
    chartRef.current.setOption(option, true);
    const onResize = () => chartRef.current?.resize();
    window.addEventListener('resize', onResize);
    const ro = new ResizeObserver(onResize);
    ro.observe(ref.current);
    return () => {
      window.removeEventListener('resize', onResize);
      ro.disconnect();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [option]);

  return (
    <div className="flex flex-col rounded-lg border border-white/10 bg-black/10 px-3 pb-2 pt-2.5">
      <div className="mb-1 text-xs font-semibold text-foreground">{title}</div>
      <div ref={ref} className="h-[300px] w-full" />
    </div>
  );
};

// ── 二级行业指标列表 ──────────────────────────────────────────────
type IndustryRow = {
  code: string; name: string; parent: string;
  pe: number | null; pePct: number | null; peChg: number | null; closeChg: number | null;
  amtYi: number | null; amtPct: number | null;
  tr: number | null; trPct: number | null;
  close: number | null; pricePct: number | null;
  date: string;
};

const PCT_LOW = 3;   // 分位低于该值红色高亮
const PCT_HIGH = 95; // 分位高于该值绿色高亮
const isLowPct = (v: number | null) => v != null && v < PCT_LOW;
const isHighPct = (v: number | null) => v != null && v > PCT_HIGH;

// 分位单元格：低于 3% 红色、高于 98% 绿色加粗
const pctCell = (v: number | null) => {
  if (v == null) return '--';
  const cls = isLowPct(v)
    ? 'font-semibold text-red-400'
    : isHighPct(v)
      ? 'font-semibold text-green-400'
      : '';
  return <span className={`font-mono tabular-nums ${cls}`}>{v.toFixed(1)}%</span>;
};
const numCell = (v: number | null, digits = 2) => (v == null ? '--' : v.toFixed(digits));

// 较上月末变化单元格：涨红跌绿
const chgCell = (v: number | null) => {
  if (v == null) return <span className="text-tertiary-text">--</span>;
  const cls = v > 0 ? 'text-red-400' : v < 0 ? 'text-green-400' : 'text-tertiary-text';
  return <span className={`font-mono tabular-nums ${cls}`}>{v > 0 ? '+' : ''}{v.toFixed(2)}%</span>;
};

// 行背景：四个分位中 ≥2 个极低 → 整行红色背景；≥2 个极高 → 整行绿色背景（红色优先）
const rowExtremes = (r: IndustryRow) => {
  const vals = [r.pePct, r.amtPct, r.trPct, r.pricePct];
  const low = vals.filter(isLowPct).length;
  const high = vals.filter(isHighPct).length;
  if (low >= 2) return 'swq-row-red';
  if (high >= 2) return 'swq-row-green';
  return '';
};

const IndustryTable: React.FC<{
  rows: IndustryRow[];
  selected: string | null;
  onPick: (code: string) => void;
  onStockJump?: (code: string) => void;
}> = ({ rows, selected, onPick, onStockJump }) => {
  // 成分股懒加载：l2_code → 请求状态
  const [members, setMembers] = useState<Record<string, SwMemberResponse | 'loading' | 'error'>>({});
  const onExpand = (expanded: boolean, r: IndustryRow) => {
    if (!expanded || members[r.code]) return;
    setMembers((m) => ({ ...m, [r.code]: 'loading' }));
    fetchSwQuadrantMembers(r.code)
      .then((resp) => setMembers((m) => ({ ...m, [r.code]: resp })))
      .catch(() => setMembers((m) => ({ ...m, [r.code]: 'error' })));
  };
  const expandedRowRender = (r: IndustryRow) => {
    const st = members[r.code];
    if (st === 'loading' || st === undefined) {
      return <div className="px-2 py-2 text-xs text-tertiary-text"><Loader2 className="mr-1.5 inline h-3.5 w-3.5 animate-spin" />成分股加载中…</div>;
    }
    if (st === 'error') return <div className="px-2 py-2 text-xs text-red-400">成分股加载失败，请重试（收起再展开）</div>;
    const visibleStocks = st.stocks.filter((s) => !isDelistedSwMemberName(s.name));
    const hiddenDelistedCount = st.stocks.length - visibleStocks.length;
    const indexMonthPct = r.closeChg;
    // 同行业内将超额涨幅（个股−指数，百分点）按最大正超额归一化到 5%~30% 红色背景。
    const maxExcess = indexMonthPct == null
      ? 0
      : visibleStocks.reduce((max, item) => (
        item.month_end_pct != null ? Math.max(max, item.month_end_pct - indexMonthPct) : max
      ), 0);
    return (
      <div className="max-h-[260px] overflow-y-auto pr-1">
        <div className="mb-1 text-[11px] text-tertiary-text">
          {st.industry_name}现任成分股 {visibleStocks.length} 只 · 收盘价与涨跌幅为最新交易日（{visibleStocks[0]?.date ?? '--'}）
          {hiddenDelistedCount > 0 ? <> · 已隐藏退市股 {hiddenDelistedCount} 只</> : null}
          · 括号内为距上月末涨幅 · 点击个股跳转「个股全量」
          {indexMonthPct != null ? (
            <span className="ml-1 inline-flex items-center gap-1 align-middle">
              · <span className="inline-block h-2 w-8 rounded-sm" style={{ background: 'linear-gradient(90deg, rgba(239,68,68,0.05), rgba(239,68,68,0.30))' }} />
              同行业内红底越深=跑赢指数幅度越大（指数 {fmtSignedPct(indexMonthPct)}）
            </span>
          ) : null}
        </div>
        {visibleStocks.length === 0 ? (
          <div className="px-2 py-2 text-xs text-tertiary-text">暂无未退市成分股</div>
        ) : (
          <div className="grid grid-cols-2 gap-x-4 gap-y-1 md:grid-cols-3 lg:grid-cols-4">
          {visibleStocks.map((s) => {
            const displayName = s.name ?? s.code;
            const excess = indexMonthPct != null && s.month_end_pct != null
              ? s.month_end_pct - indexMonthPct
              : 0;
            const beatsIndexMonth = excess > 0 && maxExcess > 0;
            const beatAlpha = beatsIndexMonth
              ? 0.05 + (excess / maxExcess) * 0.25
              : 0;
            const monthCls = s.month_end_pct == null
              ? 'text-tertiary-text'
              : s.month_end_pct >= 0 ? 'text-red-400' : 'text-green-400';
            return (
              <button
                type="button"
                key={s.code}
                onClick={() => onStockJump?.(s.code.split('.')[0])}
                aria-label={`${displayName}，查看个股全量`}
                style={beatsIndexMonth
                  ? ({ '--swq-beat-alpha': beatAlpha.toFixed(3) } as React.CSSProperties)
                  : undefined}
                className={`flex w-full items-center justify-between border-b border-white/5 py-0.5 text-left text-[11px] transition-colors ${
                  beatsIndexMonth ? 'swq-stock-beat' : 'hover:bg-white/5'
                }`}
              >
                <span className="flex min-w-0 items-center gap-1 overflow-hidden">
                  <span className="truncate text-foreground">{displayName}</span>
                  {s.name ? (
                    <span className="shrink-0 font-mono text-[10px] text-tertiary-text">{s.code}</span>
                  ) : null}
                </span>
                <span className="ml-2 flex shrink-0 items-center gap-1.5 font-mono tabular-nums">
                  <span className="text-tertiary-text">{s.close?.toFixed(2) ?? '--'}</span>
                  <span className={s.pct_chg == null ? 'text-tertiary-text' : s.pct_chg >= 0 ? 'text-red-400' : 'text-green-400'}>
                    {fmtSignedPct(s.pct_chg)}
                  </span>
                  <span
                    className={`text-[10px] ${monthCls}`}
                  >
                    ({fmtSignedPct(s.month_end_pct)})
                  </span>
                </span>
              </button>
            );
          })}
          </div>
        )}
      </div>
    );
  };
  const columns = [
    {
      title: '二级行业', dataIndex: 'name', key: 'name', width: 110,
      sorter: (a: IndustryRow, b: IndustryRow) => a.name.localeCompare(b.name, 'zh-CN'),
      render: (_: unknown, r: IndustryRow) => (
        <div className="leading-tight">
          <div className="text-foreground">{r.name}</div>
          <div className="text-[10px] text-tertiary-text">{r.parent}</div>
        </div>
      ),
    },
    { title: '指数较上月末', dataIndex: 'closeChg', key: 'closeChg', align: 'right' as const, width: 100,
      sorter: (a: IndustryRow, b: IndustryRow) => (a.closeChg ?? -999) - (b.closeChg ?? -999),
      render: chgCell },
    { title: 'PE较上月末', dataIndex: 'peChg', key: 'peChg', align: 'right' as const, width: 100,
      sorter: (a: IndustryRow, b: IndustryRow) => (a.peChg ?? -999) - (b.peChg ?? -999),
      render: chgCell },
    { title: '市盈率', dataIndex: 'pe', key: 'pe', align: 'right' as const, width: 80,
      sorter: (a: IndustryRow, b: IndustryRow) => (a.pe ?? -1) - (b.pe ?? -1),
      render: (v: number | null) => <span className="font-mono tabular-nums">{numCell(v, 1)}</span> },
    { title: 'PE分位', dataIndex: 'pePct', key: 'pePct', align: 'right' as const, width: 80,
      defaultSortOrder: 'ascend' as const,
      sorter: (a: IndustryRow, b: IndustryRow) => (a.pePct ?? -1) - (b.pePct ?? -1),
      render: pctCell },
    { title: '成交额(亿)', dataIndex: 'amtYi', key: 'amtYi', align: 'right' as const, width: 95,
      sorter: (a: IndustryRow, b: IndustryRow) => (a.amtYi ?? -1) - (b.amtYi ?? -1),
      render: (v: number | null) => <span className="font-mono tabular-nums">{numCell(v, 1)}</span> },
    { title: '成交额分位', dataIndex: 'amtPct', key: 'amtPct', align: 'right' as const, width: 90,
      sorter: (a: IndustryRow, b: IndustryRow) => (a.amtPct ?? -1) - (b.amtPct ?? -1),
      render: pctCell },
    { title: '换手率%', dataIndex: 'tr', key: 'tr', align: 'right' as const, width: 85,
      sorter: (a: IndustryRow, b: IndustryRow) => (a.tr ?? -1) - (b.tr ?? -1),
      render: (v: number | null) => <span className="font-mono tabular-nums">{numCell(v, 2)}</span> },
    { title: '换手分位', dataIndex: 'trPct', key: 'trPct', align: 'right' as const, width: 85,
      sorter: (a: IndustryRow, b: IndustryRow) => (a.trPct ?? -1) - (b.trPct ?? -1),
      render: pctCell },
    { title: '收盘点位', dataIndex: 'close', key: 'close', align: 'right' as const, width: 90,
      sorter: (a: IndustryRow, b: IndustryRow) => (a.close ?? -1) - (b.close ?? -1),
      render: (v: number | null) => <span className="font-mono tabular-nums">{numCell(v, 0)}</span> },
    { title: '价格分位', dataIndex: 'pricePct', key: 'pricePct', align: 'right' as const, width: 85,
      sorter: (a: IndustryRow, b: IndustryRow) => (a.pricePct ?? -1) - (b.pricePct ?? -1),
      render: pctCell },
  ];
  return (
    <>
      <style>{`
        .swq-row-red > td { background: rgba(239,68,68,0.13) !important; }
        .swq-row-green > td { background: rgba(34,197,94,0.13) !important; }
        .swq-sel-row > td { background: rgba(245,158,11,0.18) !important; }
        .swq-stock-beat { background: rgba(239,68,68,var(--swq-beat-alpha, 0.12)); }
        .swq-stock-beat:hover { background: rgba(239,68,68,calc(var(--swq-beat-alpha, 0.12) + 0.06)); }
      `}</style>
      <Table<IndustryRow>
        size="small"
        rowKey="code"
        columns={columns}
        dataSource={rows}
        pagination={false}
        scroll={{ y: 380 }}
        rowClassName={(r) => (r.code === selected ? 'swq-sel-row' : rowExtremes(r))}
        onRow={(r) => ({ onClick: () => onPick(r.code), style: { cursor: 'pointer' } })}
        expandable={{
          expandedRowRender,
          onExpand,
          expandRowByClick: false,
        }}
      />
    </>
  );
};

// ── 主面板 ──────────────────────────────────────────────────────
const SwQuadrantPanel: React.FC<{ onStockJump?: (code: string) => void }> = ({ onStockJump }) => {
  const [span, setSpan] = useState<SwQuadrantSpan>('3y');
  const [data, setData] = useState<SwQuadrantResponse | null>(respCache.get(span) ?? null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [selected, setSelected] = useState<string | null>(null);

  useEffect(() => {
    let alive = true;
    const cached = respCache.get(span);
    if (cached) {
      setData(cached);
      return () => { alive = false; };
    }
    setLoading(true);
    setError(null);
    fetchSwQuadrant(span)
      .then((resp) => {
        if (!alive) return;
        respCache.set(span, resp);
        setData(resp);
      })
      .catch((err) => {
        if (alive) setError(err instanceof Error ? err.message : '加载失败');
      })
      .finally(() => {
        if (alive) setLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [span]);

  const industries = useMemo(() => {
    const m: Record<string, string> = {};
    for (const it of data?.industries ?? []) m[it.code] = it.name;
    return m;
  }, [data]);

  // 默认选中半导体（有则选），否则第一个行业
  useEffect(() => {
    if (!data) return;
    setSelected((prev) => {
      if (prev && data.industries.some((i) => i.code === prev)) return prev;
      const semi = data.industries.find((i) => i.name === '半导体');
      return (semi ?? data.industries[0])?.code ?? null;
    });
  }, [data]);

  // 分级下拉：一级分组 → 二级行业
  const selectOptions = useMemo(() => {
    if (!data) return [];
    const groups = new Map<string, { value: string; label: string }[]>();
    for (const it of data.industries) {
      const g = it.parent_name ?? '其他';
      if (!groups.has(g)) groups.set(g, []);
      groups.get(g)!.push({ value: it.code, label: it.name });
    }
    return [...groups.entries()]
      .sort((a, b) => a[0].localeCompare(b[0], 'zh-CN'))
      .map(([parent, children]) => ({
        label: parent,
        title: parent,
        options: children.sort((a, b) => a.label.localeCompare(b.label, 'zh-CN')),
      }));
  }, [data]);

  // 指标列表行：全部二级行业最新交易日原始值 + 分位
  const industryRows = useMemo<IndustryRow[]>(() => {
    if (!data) return [];
    return data.industries
      .filter((it) => it.latest)
      .map((it) => ({
        code: it.code,
        name: it.name,
        parent: it.parent_name ?? '—',
        pe: it.latest!.pe,
        pePct: it.latest!.pe_pct,
        peChg: it.latest!.pe_chg,
        closeChg: it.latest!.close_chg,
        amtYi: it.latest!.amount_yi,
        amtPct: it.latest!.amt_pct,
        tr: it.latest!.turnover,
        trPct: it.latest!.tr_pct,
        close: it.latest!.close,
        pricePct: it.latest!.price_pct,
        date: it.latest!.date,
      }));
  }, [data]);

  const selSeries = data?.series.find((s) => s.code === selected) ?? null;
  const selLatest = selSeries?.vals[selSeries.vals.length - 1] ?? null;
  const selName = selected ? industries[selected] : null;

  return (
    <div className="rounded-xl border border-white/10 bg-white/[0.03] p-4">
      {/* 头部：标题 + 行业选择框 + 轨迹时间间段 */}
      <div className="mb-3 flex flex-wrap items-center justify-between gap-3">
        <div className="flex items-center gap-3">
          <h3 className="text-base font-semibold text-foreground">位置象限</h3>
          <Select
            showSearch
            value={selected ?? undefined}
            onChange={(v: string) => setSelected(v)}
            placeholder="选择申万二级行业"
            optionFilterProp="label"
            size="small"
            style={{ minWidth: 220 }}
            options={selectOptions}
            notFoundContent={loading ? <Spin size="small" /> : '无匹配行业'}
          />
          {selName ? (
            <span className="text-xs text-secondary-text">
              当前：<span className="font-medium text-foreground">{selName}</span>
            </span>
          ) : null}
        </div>
        <div className="flex items-center gap-2">
          <span className="text-xs text-tertiary-text">轨迹时间间段</span>
          <Segmented
            size="small"
            value={span}
            onChange={(v) => setSpan(v as SwQuadrantSpan)}
            options={SPAN_OPTIONS.map((o) => ({ label: o.label, value: o.value }))}
          />
        </div>
      </div>

      {error ? (
        <div className="px-1 py-6 text-xs text-secondary-text">申万行业数据加载失败：{error}</div>
      ) : !data ? (
        <div className="flex items-center justify-center px-1 py-10 text-xs text-secondary-text">
          <Loader2 className="mr-1.5 h-4 w-4 animate-spin" />
          申万二级行业分位轨迹计算中…
        </div>
      ) : (
        <>
          <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
            {CHARTS.map((c) => (
              <QuadrantChart
                key={c.title}
                title={c.title}
                xi={c.xi}
                yi={c.yi}
                series={data.series}
                industries={industries}
                selected={selected}
                onPick={setSelected}
              />
            ))}
          </div>

          {/* 全部二级行业指标列表 */}
          <div className="mt-3">
            <div className="mb-1.5 text-xs font-semibold text-foreground">
              全部二级行业指标（{data.latest_date}） · 共 {industryRows.length} 个行业 · 分位 &lt;3% 红色 / &gt;95% 绿色（2 个及以上极低整行红底、反之绿底） · 点击行切换选中行业
            </div>
            <IndustryTable
              rows={industryRows}
              selected={selected}
              onPick={setSelected}
              onStockJump={onStockJump}
            />
          </div>
        </>
      )}

      {/* 选中行业当前读数（沿用截图卡片底部样式） */}
      {selLatest ? (
        <div className="mt-2 flex items-center justify-between rounded-md border border-white/10 bg-black/20 px-3 py-1.5 text-xs">
          <span className="text-secondary-text">
            {selName}：
            <span className="text-tertiary-text">市盈率 </span>
            <span className="font-mono font-semibold text-foreground">{fmtPct(selLatest[1])}</span>
            {'  '}<span className="text-tertiary-text">成交额 </span>
            <span className="font-mono font-semibold text-foreground">{fmtPct(selLatest[2])}</span>
            {'  '}<span className="text-tertiary-text">换手率 </span>
            <span className="font-mono font-semibold text-foreground">{fmtPct(selLatest[3])}</span>
            {'  '}<span className="text-tertiary-text">价格 </span>
            <span className="font-mono font-semibold text-foreground">{fmtPct(selLatest[4])}</span>
          </span>
          <span className="text-tertiary-text">{fmtDate(selLatest[0])}</span>
        </div>
      ) : null}

      {/* 口径说明（放最后） */}
      {data ? (
        <div className="mt-2 text-[11px] leading-relaxed text-tertiary-text">{data.metric_note} · 未选行业时蓝点=各行业最新交易日分位 · 选中行业按交易日顺序连线（蓝色，最新点橙色高亮，悬停查看数值）</div>
      ) : null}
    </div>
  );
};

export default SwQuadrantPanel;

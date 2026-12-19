import type { EChartsOption } from 'echarts';
import type React from 'react';
import { useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import * as echarts from 'echarts/core';
import { CandlestickChart, LineChart } from 'echarts/charts';
import {
  GridComponent,
  DataZoomComponent,
  TooltipComponent,
  MarkLineComponent,
  MarkPointComponent,
  MarkAreaComponent,
} from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';

// Register ECharts modules (tree-shakeable)
echarts.use([
  CanvasRenderer,
  CandlestickChart,
  LineChart,
  GridComponent,
  DataZoomComponent,
  TooltipComponent,
  MarkLineComponent,
  MarkPointComponent,
  MarkAreaComponent,
]);

type OhlcPoint = {
  date: string;
  price?: number | null;
  open?: number | null;
  high?: number | null;
  low?: number | null;
};

type ChartSeries = Extract<NonNullable<EChartsOption['series']>, unknown[]>;

/** Normalize date string to YYYY-MM-DD or YYYY-MM-DD HH:mm for ECharts axis. */
const normalizeDate = (date: string): string => {
  const digits = date.replace(/\D/g, '');
  if (digits.length >= 12) {
    return `${digits.slice(0, 4)}-${digits.slice(4, 6)}-${digits.slice(6, 8)} ${digits.slice(8, 10)}:${digits.slice(10, 12)}`;
  }
  if (digits.length >= 8) {
    return `${digits.slice(0, 4)}-${digits.slice(4, 6)}-${digits.slice(6, 8)}`;
  }
  return date;
};

const UP_COLOR = '#ef4444';
const DOWN_COLOR = '#10b981';
const DRAW_COLOR = '#f472b6';

/** 用户手画线段：两个数据坐标（x 为日期字符串，与轴 category 值一致） */
export type DrawLine = { x1: string; y1: number; x2: string; y2: number };

/** lineMode 附加曲线（趋势线/通道/右轴叠加指数等）：values 与主 data 按下标对齐，null 处断线 */
export type MiniExtraLine = {
  name: string;
  values: (number | null)[];
  color: string;
  width?: number;
  dashed?: boolean;
  yAxisIndex?: 0 | 1; // 1 = 右侧副轴（如上证指数点位）
};

const hasValidOhlc = (d: OhlcPoint): boolean =>
  d.open != null && d.open > 0 && d.high != null && d.low != null && d.high >= d.low && d.high > 0;

const computeMA = (closes: number[], period: number): (number | null)[] =>
  closes.map((_, i) => {
    if (i < period - 1) return null;
    const slice = closes.slice(i - period + 1, i + 1);
    return slice.reduce((a, b) => a + b, 0) / period;
  });

const computeStd = (closes: number[], period: number): (number | null)[] =>
  closes.map((_, i) => {
    if (i < period - 1) return null;
    const slice = closes.slice(i - period + 1, i + 1);
    const mean = slice.reduce((a, b) => a + b, 0) / period;
    const variance = slice.reduce((a, b) => a + (b - mean) ** 2, 0) / period;
    return Math.sqrt(variance);
  });

const CandlestickMiniChart: React.FC<{
  data: Array<{ date: string; price?: number | null; open?: number | null; high?: number | null; low?: number | null }>;
  height?: number;
  longSeriesScroll?: boolean;
  barPitch?: number; // kept for API compat, ignored in echarts mode
  overlay?: 'ma5' | 'boll';
  windowBars?: number;
  initialStart?: number; // dataZoom 初始起点百分比（默认 60，传 0 可全量展示）
  tooltipExtra?: (string | null)[]; // 与 data 对齐的附加 tooltip 行（HTML 字符串）
  refLines?: Array<{ value: number; label: string; color: string; labelSide?: 'top' | 'bottom' }>; // 水平参考线（如 10%/90% 分位）
  drawMode?: boolean; // 开启后可点击两个点画线段
  drawLines?: DrawLine[]; // 已画线段（外部持久化）
  onDrawLine?: (line: DrawLine) => void; // 完成一条线段时回调
  deleteMode?: boolean; // 开启后点击某条已画线段即删除该条
  onDeleteLine?: (index: number) => void; // 删除指定下标的线段时回调
  lineMode?: boolean; // 纯折线模式（单序列指标曲线，如平均维持担保比例），不画蜡烛、无 MA/BOLL overlay
  lineColor?: string; // lineMode 折线颜色（默认 #2dd4bf）
  lineLabel?: string; // lineMode tooltip 首行标签（如「平均担保比例」），提供后 tooltip 首行渲染为 标签+值+环比点数
  extraLines?: MiniExtraLine[]; // lineMode 附加曲线（趋势线/上轨/下轨/右轴叠加指数）
  markAreas?: { from: string; to: string; color: string }[]; // lineMode 区域背景（x 轴为日期字符串，如极端时段着色）
  markPoints?: { x: string; y: number; label: string; color?: string; position?: 'top' | 'bottom'; offset?: [number, number] }[]; // lineMode 极端点位标注（coord 为 [日期, 值]，offset 为标签像素偏移）
  onVisibleRangeChange?: (startIndex: number, endIndex: number) => void; // dataZoom 缩放时回调当前可见数据下标范围（用于面板统计随可见窗口联动）
}> = ({
  data,
  height = 160,
  overlay = 'ma5',
  windowBars = 0,
  initialStart = 60,
  tooltipExtra,
  refLines,
  drawMode = false,
  drawLines,
  onDrawLine,
  deleteMode = false,
  onDeleteLine,
  lineMode = false,
  lineColor = '#2dd4bf',
  lineLabel,
  extraLines,
  markAreas,
  markPoints,
  onVisibleRangeChange,
}) => {
  const chartDomRef = useRef<HTMLDivElement>(null);
  // 派生数组 useMemo：父组件重渲染（如缩放可见窗口联动）时 data 引用不变则不重建 option，
  // 避免 notMerge 整体重建打断滑块拖动手势
  const validData = useMemo(() => data.filter(d => d.price != null), [data]);
  const count = validData.length;

  const dates = useMemo(() => validData.map(d => normalizeDate(d.date)), [validData]);

  // OHLC data: [open, close, low, high]
  const ohlcData: number[][] = useMemo(
    () =>
      validData.map(d => [
        hasValidOhlc(d) ? d.open! : d.price!,
        d.price!,
        hasValidOhlc(d) ? d.low! : d.price!,
        hasValidOhlc(d) ? d.high! : d.price!,
      ]),
    [validData],
  );

  const closes = useMemo(() => validData.map(d => d.price!), [validData]);

  const getOverlaySeries = (): ChartSeries => {
    if (overlay === 'boll') {
      const ma20: (number | null)[] = [];
      const upper: (number | null)[] = [];
      const lower: (number | null)[] = [];
      for (let i = 0; i < closes.length; i++) {
        if (i < 19) {
          ma20.push(null);
          upper.push(null);
          lower.push(null);
        } else {
          const slice = closes.slice(i - 19, i + 1);
          const mean = slice.reduce((a, b) => a + b, 0) / 20;
          const variance = slice.reduce((a, b) => a + (b - mean) ** 2, 0) / 20;
          const std = Math.sqrt(variance);
          ma20.push(mean);
          upper.push(mean + 2 * std);
          lower.push(mean - 2 * std);
        }
      }
      return [
        {
          name: 'BOLL Upper',
          type: 'line',
          data: upper,
          symbol: 'none',
          lineStyle: { width: 1, type: 'dashed', color: '#94a3b8' },
          z: 1,
        },
        {
          name: 'BOLL Mid',
          type: 'line',
          data: ma20,
          symbol: 'none',
          lineStyle: { width: 1, color: '#64748b' },
          z: 1,
        },
        {
          name: 'BOLL Lower',
          type: 'line',
          data: lower,
          symbol: 'none',
          lineStyle: { width: 1, type: 'dashed', color: '#94a3b8' },
          z: 1,
        },
      ];
    }

    // MA5
    const sma5: (number | null)[] = [];
    for (let i = 0; i < closes.length; i++) {
      if (i < 4) {
        sma5.push(null);
      } else {
        const slice = closes.slice(i - 4, i + 1);
        sma5.push(slice.reduce((a, b) => a + b, 0) / 5);
      }
    }
    return [
      {
        name: 'MA5',
        type: 'line',
        data: sma5,
        symbol: 'none',
        lineStyle: { width: 1.2, color: '#f59e0b' },
        z: 1,
      },
    ];
  };

  // 用户手动缩放的记忆：其他状态变化触发整体重建时恢复窗口；外部初始窗口变化（如数据首次加载）时才重置
  const zoomRef = useRef<{ start: number; end: number }>({ start: initialStart, end: 100 });
  const initialStartRef = useRef(initialStart);
  if (initialStart !== initialStartRef.current) {
    initialStartRef.current = initialStart;
    zoomRef.current = { start: initialStart, end: 100 };
  }
  // 可见窗口回调去抖定时器（拖动滑块期间高频触发，尾部去抖后再通知父组件）
  const visCbTimerRef = useRef<number | null>(null);

  const showSlider = count >= 30 && windowBars === 0;
  const start = windowBars > 0 ? Math.max(0, 100 - (windowBars / count) * 100) : zoomRef.current.start;
  // 右边界沿用用户拖动后的值（写死 100 会在任何 option 重建时把右把手弹回最右端）
  const end = windowBars > 0 ? 100 : (zoomRef.current.end ?? 100);

  // 水平参考线：挂在 candlestick series 的 markLine 上（value 类型，dataZoom 缩放时仍为固定值线）
  const markLineData = (refLines ?? []).map((r) => ({
    yAxis: r.value,
    lineStyle: { color: r.color, type: 'dashed' as const, width: 1, opacity: 0.9 },
    label: {
      formatter: r.label,
      position: (r.labelSide ?? 'top') === 'top' ? 'insideStartTop' : 'insideStartBottom',
      color: r.color,
      fontSize: 10,
      fontFamily: 'monospace',
    },
  }));

  // 手画线段交互状态：pending = 已点第一个点，hover = 画线模式下鼠标位置（用于虚线预览）
  const [pendingPt, setPendingPt] = useState<{ idx: number; val: number } | null>(null);
  const [hoverPt, setHoverPt] = useState<{ idx: number; val: number } | null>(null);

  // ── 延伸线构建（纯函数）：按缩放窗口对每条线做 Liang-Barsky 裁剪，端点落在窗口边界 ──
  const visRangeOf = (zoom: { start: number; end: number }) => {
    const n = dates.length;
    if (!n) return null;
    const startPct = windowBars > 0 ? Math.max(0, 100 - (windowBars / count) * 100) : zoom.start;
    const i0 = Math.max(0, Math.round((startPct / 100) * (n - 1)));
    const i1 = Math.min(n - 1, Math.round(((zoom.end ?? 100) / 100) * (n - 1)));
    const vis = closes.slice(i0, i1 + 1).filter((v) => v != null) as number[];
    if (!vis.length) return null;
    return { i0, i1, yMin: Math.min(...vis), yMax: Math.max(...vis) };
  };
  const clipTo = (
    range: { i0: number; i1: number; yMin: number; yMax: number },
    i1: number,
    y1: number,
    i2: number,
    y2: number,
  ) => {
    const { i0, i1: iN, yMin, yMax } = range;
    const di = i2 - i1;
    const dy = y2 - y1;
    let t0 = -Infinity;
    let t1 = Infinity;
    const check = (p: number, q: number) => {
      if (p === 0) return q >= 0; // 直线与该边界平行：只要起点在界内即可
      const t = q / p;
      if (p < 0) {
        if (t > t1) return false;
        if (t > t0) t0 = t;
      } else {
        if (t < t0) return false;
        if (t < t1) t1 = t;
      }
      return true;
    };
    if (!check(-di, i1 - i0)) return null;
    if (!check(di, iN - i1)) return null;
    if (!check(-dy, y1 - yMin)) return null;
    if (!check(dy, yMax - y1)) return null;
    return {
      a: { i: i1 + t0 * di, y: y1 + t0 * dy },
      b: { i: i1 + t1 * di, y: y1 + t1 * dy },
    };
  };
  const buildDrawnData = (
    zoom: { start: number; end: number },
    lines: DrawLine[] | undefined,
    deleteModeNow: boolean,
  ) => {
    const range = visRangeOf(zoom);
    const clampIdx = (i: number) => Math.max(0, Math.min(dates.length - 1, Math.round(i)));
    return (lines ?? []).map((l) => {
      const i1 = dates.indexOf(l.x1);
      const i2 = dates.indexOf(l.x2);
      // 删线模式：红色加粗提示可点击删除
      const lineStyle = deleteModeNow
        ? { color: '#f87171', type: 'solid' as const, width: 2.5 }
        : { color: DRAW_COLOR, type: 'solid' as const, width: 1.4 };
      const fallback = [
        { coord: [l.x1, l.y1], lineStyle, label: { show: false } },
        { coord: [l.x2, l.y2] },
      ];
      if (i1 < 0 || i2 < 0 || !range) return fallback;
      const clipped = clipTo(range, i1, l.y1, i2, l.y2);
      if (!clipped) return fallback;
      return [
        { coord: [dates[clampIdx(clipped.a.i)], clipped.a.y], lineStyle, label: { show: false } },
        { coord: [dates[clampIdx(clipped.b.i)], clipped.b.y] },
      ];
    });
  };
  const buildPreviewData = (zoom: { start: number; end: number }) => {
    if (!drawMode || !pendingPt) return [];
    const range = visRangeOf(zoom);
    if (!range) return [];
    const clampIdx = (i: number) => Math.max(0, Math.min(dates.length - 1, Math.round(i)));
    const p = pendingPt;
    const h = hoverPt ?? pendingPt;
    const clipped = clipTo(range, p.idx, p.val, h.idx, h.val);
    if (!clipped) return [];
    return [[
      { coord: [dates[clampIdx(clipped.a.i)], clipped.a.y], lineStyle: { color: DRAW_COLOR, type: 'dashed' as const, width: 1, opacity: 0.7 }, label: { show: false } },
      { coord: [dates[clampIdx(clipped.b.i)], clipped.b.y] },
    ]];
  };
  const pendingDotData =
    drawMode && pendingPt
      ? [{ coord: [dates[Math.max(0, Math.min(dates.length - 1, Math.round(pendingPt.idx)))], pendingPt.val], symbolSize: 6, itemStyle: { color: DRAW_COLOR } }]
      : [];

  const drawnLineData = buildDrawnData(zoomRef.current, drawLines, deleteMode);
  const previewLineData = buildPreviewData(zoomRef.current);

  // refs：dataZoom 事件里不走 React 重渲染，直接局部 merge 更新延伸线（不触碰 dataZoom，不打断拖动）
  const drawStateRef = useRef({ drawLines, deleteMode, drawMode, pendingPt, hoverPt });
  drawStateRef.current = { drawLines, deleteMode, drawMode, pendingPt, hoverPt };
  const markLineDataRef = useRef(markLineData);
  markLineDataRef.current = markLineData;
  const applyDrawnUpdateRef = useRef<() => void>(() => {});
  applyDrawnUpdateRef.current = () => {
    const dom = chartDomRef.current;
    if (!dom) return;
    const inst = echarts.getInstanceByDom(dom);
    if (!inst) return;
    const s = drawStateRef.current;
    const data = [
      ...markLineDataRef.current,
      ...buildDrawnData(zoomRef.current, s.drawLines, s.deleteMode),
      ...buildPreviewData(zoomRef.current),
    ];
    inst.setOption(
      { series: [{ markLine: { silent: !s.deleteMode, symbol: 'none', data } }] } as any,
      { notMerge: false, lazyUpdate: true },
    );
  };

  const hasRightAxis = lineMode && (extraLines ?? []).some((l) => l.yAxisIndex === 1);

  // refs：极端区域/点位标注走独立 merge 更新（不进主 option deps）。
  // 缩放滑块拖动 → 父组件可见窗口联动 → 标注数组变化，若走主 option 重建（notMerge）会打断拖动手势；
  // merge 更新不触碰 dataZoom，与延伸线的处理模式一致。
  const marksStateRef = useRef({ markAreas, markPoints, pendingDotData });
  marksStateRef.current = { markAreas, markPoints, pendingDotData };
  const applyMarkUpdateRef = useRef<() => void>(() => {});
  applyMarkUpdateRef.current = () => {
    const dom = chartDomRef.current;
    if (!dom) return;
    const inst = echarts.getInstanceByDom(dom);
    if (!inst) return;
    const s = marksStateRef.current;
    const mpData = [
      ...s.pendingDotData,
      ...(s.markPoints ?? []).map(
        (mp) =>
          ({
            coord: [mp.x, mp.y],
            symbol: 'circle',
            symbolSize: 5,
            itemStyle: { color: mp.color ?? '#e2e8f0' },
            label: {
              show: true,
              formatter: mp.label,
              color: mp.color ?? '#e2e8f0',
              fontSize: 10,
              fontFamily: 'monospace',
              fontWeight: 'bold',
              position: mp.position ?? 'top',
              distance: 6,
              ...(mp.offset ? { offset: mp.offset } : {}),
            },
          }) as any,
      ),
    ];
    inst.setOption(
      {
        series: [
          {
            markPoint: { silent: true, data: mpData },
            markArea: {
              silent: true,
              data: (s.markAreas ?? []).map(
                (a) =>
                  [
                    { xAxis: a.from, itemStyle: { color: a.color } },
                    { xAxis: a.to },
                  ] as any,
              ),
            },
          },
        ],
      } as any,
      { notMerge: false, lazyUpdate: true },
    );
  };

  const option: EChartsOption = useMemo(() => ({
    animation: false,
    backgroundColor: 'transparent',
    grid: { top: 14, right: hasRightAxis ? 52 : 6, bottom: 20, left: 42 },
    xAxis: {
      type: 'category',
      data: dates,
      axisLine: { lineStyle: { color: '#1f2937' } },
      axisLabel: { color: '#6b7280', fontSize: 9, fontFamily: 'monospace' },
      splitLine: { show: false },
    },
    yAxis: hasRightAxis
      ? [
          {
            scale: true,
            splitLine: { lineStyle: { color: '#1f2937', width: 0.8 } },
            axisLabel: { color: '#6b7280', fontSize: 9, fontFamily: 'monospace' },
          },
          {
            scale: true,
            position: 'right',
            min: 1000,
            max: 6000,
            interval: 1000,
            splitLine: { show: false },
            axisLabel: { color: '#475569', fontSize: 9, fontFamily: 'monospace' },
          },
        ]
      : {
          scale: true,
          splitLine: { lineStyle: { color: '#1f2937', width: 0.8 } },
          axisLabel: { color: '#6b7280', fontSize: 9, fontFamily: 'monospace' },
        },
    tooltip: {
      trigger: 'axis',
      axisPointer: { type: 'cross' },
      backgroundColor: 'var(--chart-tooltip-bg, #1e293b)',
      borderColor: 'var(--chart-tooltip-border, #334155)',
      textStyle: { color: '#e2e8f0', fontSize: 11 },
      formatter: (params: any) => {
        if (!params || params.length === 0) return '';
        if (lineMode) {
          // 纯折线模式：主 series 为 line，params.value 即该点数值
          const linePt = params.find((p: any) => p.seriesIndex === 0 && p.seriesType === 'line');
          if (!linePt) return '';
          const val = closes[linePt.dataIndex];
          if (val == null) return '';
          const extra = tooltipExtra?.[linePt.dataIndex];
          const prev = linePt.dataIndex > 0 ? closes[linePt.dataIndex - 1] : null;
          const chg = prev != null && prev !== 0 ? ((val - prev) / prev) * 100 : null;
          const chgHtml =
            chg != null
              ? `&nbsp;&nbsp;<span style="color:${chg >= 0 ? '#ef4444' : '#10b981'}">${chg >= 0 ? '+' : ''}${chg.toFixed(2)}%</span>`
              : '';
          const head = lineLabel
            ? // 标签行结构：标签在左、值+环比点数在右（与参考图一致）
              `<div style="font-family:monospace;font-size:9px;color:#94a3b8">${linePt.axisValue}</div>` +
              `<div style="display:flex;justify-content:space-between;gap:16px;font-family:monospace;font-size:11px;margin-top:2px">` +
              `<span style="color:#94a3b8">${lineLabel}</span>` +
              `<span style="color:${lineColor};font-weight:bold">${val.toFixed(2)}%${
                prev != null
                  ? `&nbsp;&nbsp;<span style="color:${val >= prev ? '#ef4444' : '#10b981'}">${val >= prev ? '+' : ''}${(val - prev).toFixed(2)}</span>`
                  : ''
              }</span></div>`
            : `<div style="font-family:monospace;font-size:9px;color:#94a3b8">${linePt.axisValue}</div>` +
              `<div style="font-family:monospace;font-size:11px;color:${lineColor};font-weight:bold">${val.toFixed(2)}%${chgHtml}</div>`;
          return [
            head,
            extra ? `<div style="margin-top:3px">${extra}</div>` : '',
          ].join('');
        }
        const candle = params.find((p: any) => p.seriesType === 'candlestick');
        if (!candle) return '';
        // ECharts 在 category x 轴且无显式 encode 时会给 candlestick 数据项前置序号，
        // params.data/value 形如 [dataIndex, open, close, lowest, highest]，按索引取数不可靠。
        // 因此按 params.dataIndex 直接读 ohlcData（与图表绘制同一份数据，已含 fallback 语义）。
        const val = ohlcData[candle.dataIndex];
        if (!val) return '';
        const open = val[0], close = val[1], low = val[2], high = val[3];
        if (open == null || close == null) return '';
        const isUp = close >= open;
        const chg = open > 0 ? ((close - open) / open * 100) : 0;
        const chgStr = `${chg >= 0 ? '+' : ''}${chg.toFixed(2)}%`;
        const extra = tooltipExtra?.[candle.dataIndex];
        return [
          `<div style="font-family:monospace;font-size:9px;color:#94a3b8">${candle.axisValue}&nbsp;&nbsp;<span style="font-weight:bold;color:${isUp ? '#ef4444' : '#10b981'};font-size:10px;margin-top:2px">${chgStr}</span></div>`,
          '<table style="width:100%;font-family:monospace;font-size:10px"><tr>',
          `<td style="padding-right:8px">开 <b>${Number(open).toFixed(2)}</b></td>`,
          `<td>收 <b style="color:${isUp ? '#ef4444' : '#10b981'}">${Number(close).toFixed(2)}</b></td>`,
          '</tr><tr>',
          `<td>高 <b>${Number(high).toFixed(2)}</b></td>`,
          `<td>低 <b>${Number(low).toFixed(2)}</b></td>`,
          '</tr></table>',
          extra ? `<div style="font-family:monospace;font-size:10px;color:#2dd4bf;margin-top:3px">${extra}</div>` : '',
        ].join('');
      },
    },
    dataZoom: showSlider
      ? [
          {
            type: 'inside',
            start,
            end,
          },
          {
            type: 'slider',
            start,
            end,
            height: 12,
            bottom: 0,
            borderColor: '#334155',
            backgroundColor: '#1e293b',
            fillerColor: 'rgba(59,130,246,0.15)',
            handleStyle: { color: '#3b82f6' },
            textStyle: { color: '#94a3b8', fontSize: 9 },
          },
        ]
      : undefined,
    series: lineMode
      ? [
          {
            type: 'line',
            data: closes,
            symbol: 'none',
            lineStyle: { color: lineColor, width: 1.2 },
            itemStyle: { color: lineColor },
            z: 3,
            ...(markLineData.length || drawnLineData.length || previewLineData.length
              ? {
                  markLine: {
                    silent: !deleteMode,
                    symbol: 'none',
                    data: [...markLineData, ...drawnLineData, ...previewLineData],
                  },
                }
              : {}),
            ...(pendingDotData.length
              ? { markPoint: { silent: true, data: pendingDotData } }
              : {}),
          },
          ...(extraLines ?? []).map((l) => ({
            name: l.name,
            type: 'line' as const,
            yAxisIndex: l.yAxisIndex ?? 0,
            data: l.values,
            symbol: 'none',
            lineStyle: { color: l.color, width: l.width ?? 1, type: (l.dashed ? 'dashed' : 'solid') as const },
            itemStyle: { color: l.color },
            z: 2,
            silent: true,
          })),
        ]
      : [
      {
        type: 'candlestick',
        data: ohlcData,
        itemStyle: {
          color: UP_COLOR,
          color0: DOWN_COLOR,
          borderColor: UP_COLOR,
          borderColor0: DOWN_COLOR,
        },
        ...(markLineData.length || drawnLineData.length || previewLineData.length
          ? {
              markLine: {
                // 删线模式需接收点击事件，其余时候静默
                silent: !deleteMode,
                symbol: 'none',
                data: [...markLineData, ...drawnLineData, ...previewLineData],
              },
            }
          : {}),
        ...(pendingDotData.length
          ? { markPoint: { silent: true, data: pendingDotData } }
          : {}),

      },
      ...getOverlaySeries(),
    ],
  }), [dates, ohlcData, overlay, showSlider, tooltipExtra, refLines, drawMode, drawLines, pendingPt, hoverPt, deleteMode, lineMode, lineColor, lineLabel, extraLines, hasRightAxis]);

  useLayoutEffect(() => {
    const dom = chartDomRef.current;
    if (!dom) return;
    const instance = echarts.getInstanceByDom(dom) || echarts.init(dom, undefined, { renderer: 'canvas' });
    instance.setOption(option, { notMerge: true, lazyUpdate: true });
    // notMerge 重建会清掉独立 merge 的标注（markArea/markPoint），重建后立即补回
    applyMarkUpdateRef.current();
    // 记录用户手动缩放的窗口（其他状态触发整体重建时据此恢复，避免回跳）；
    // 延伸线端点跟随新窗口：走局部 merge 更新，绝不整体 setOption（会打断拖动手势导致滑块拖不动/放手弹回）
    instance.off('dataZoom');
    instance.on('dataZoom', (e: any) => {
      const b = e?.batch?.[0] ?? e;
      if (b && b.start != null) {
        zoomRef.current = { start: b.start, end: b.end ?? 100 };
        applyDrawnUpdateRef.current();
        // 通知外部当前可见窗口（百分比 → 数据下标）：拖动过程连续触发高频 tick，
        // 尾部去抖 200ms —— 拖动期间不重渲染父页面，松手停顿后才联动统计卡片
        if (onVisibleRangeChange && count > 0) {
          const s = Math.max(0, Math.min(Math.round(((count - 1) * b.start) / 100), count - 1));
          const e2 = Math.max(0, Math.min(Math.round(((count - 1) * (b.end ?? 100)) / 100), count - 1));
          const cb = onVisibleRangeChange;
          if (visCbTimerRef.current != null) window.clearTimeout(visCbTimerRef.current);
          visCbTimerRef.current = window.setTimeout(() => {
            visCbTimerRef.current = null;
            cb(s, e2);
          }, 200);
        }
      }
    });
  }, [option]);

  // 标注数据变化（如缩放可见窗口联动重算的极端时段/极值点）时仅做 merge 更新，不重建图表
  useEffect(() => {
    applyMarkUpdateRef.current();
    return () => {
      if (visCbTimerRef.current != null) {
        window.clearTimeout(visCbTimerRef.current);
        visCbTimerRef.current = null;
      }
    };
  }, [markAreas, markPoints]);

  // 删线模式：点击已画线段（markLine）触发删除；跳过前面的参考线（分位线等）
  useLayoutEffect(() => {
    const dom = chartDomRef.current;
    if (!dom) return;
    const instance = echarts.getInstanceByDom(dom);
    if (!instance) return;
    if (!deleteMode) {
      dom.style.cursor = 'default';
      return;
    }
    dom.style.cursor = 'pointer';
    const onClick = (params: any) => {
      if (params?.componentType !== 'markLine' || params?.seriesIndex !== 0) return;
      const drawnIdx = (params.dataIndex as number) - markLineData.length;
      if (drawnIdx >= 0) onDeleteLine?.(drawnIdx);
    };
    instance.on('click', onClick);
    return () => { instance.off('click', onClick); };
  }, [deleteMode, onDeleteLine, markLineData.length]);

  // 组件卸载时释放实例（option 变化时复用同一实例，不重复 dispose）
  useEffect(() => {
    return () => {
      const dom = chartDomRef.current;
      if (dom) {
        const inst = echarts.getInstanceByDom(dom);
        if (inst) inst.dispose();
      }
    };
  }, []);

  useLayoutEffect(() => {
    const dom = chartDomRef.current;
    if (!dom) return;
    const instance = echarts.getInstanceByDom(dom);
    if (!instance) return;
    const ro = new ResizeObserver(() => { instance.resize(); });
    ro.observe(dom);
    return () => ro.disconnect();
  }, []);

  // 画线模式：click 取两点坐标成线，mousemove 更新预览虚线
  useLayoutEffect(() => {
    const dom = chartDomRef.current;
    if (!dom) return;
    const instance = echarts.getInstanceByDom(dom);
    if (!instance) return;
    if (!drawMode) {
      setPendingPt(null);
      setHoverPt(null);
      dom.style.cursor = 'default';
      return;
    }
    dom.style.cursor = 'crosshair';

    const toCoord = (offsetX: number, offsetY: number) => {
      if (!instance.containPixel({ gridIndex: 0 }, [offsetX, offsetY])) return null;
      const xIdx = instance.convertFromPixel({ xAxisIndex: 0 }, offsetX);
      const yVal = instance.convertFromPixel({ yAxisIndex: 0 }, offsetY);
      if (xIdx == null || yVal == null || xIdx < 0 || xIdx > dates.length - 1) return null;
      return { idx: Math.round(xIdx), val: yVal };
    };

    // 注意：instance.on('click') 只在图形元素上触发，点空白区域不触发；
    // 必须用底层 zrender 事件才能在网格任意位置取点
    const zr = instance.getZr();
    const onClick = (e: any) => {
      const pt = toCoord(e.offsetX ?? 0, e.offsetY ?? 0);
      if (!pt) return;
      setPendingPt((prev) => {
        if (prev) {
          const x1 = dates[prev.idx];
          const x2 = dates[pt.idx];
          if (x1 !== x2) onDrawLine?.({ x1, y1: prev.val, x2, y2: pt.val });
          return null; // 完成一条线；同一点双击则取消
        }
        return pt; // 记录第一个点
      });
    };
    const onMouseMove = (e: any) => {
      setHoverPt(toCoord(e.offsetX ?? 0, e.offsetY ?? 0));
    };

    zr.on('click', onClick);
    zr.on('mousemove', onMouseMove);
    return () => {
      zr.off('click', onClick);
      zr.off('mousemove', onMouseMove);
    };
  }, [drawMode, dates, onDrawLine]);

  if (count < 1) return null;

  return (
    <div className="w-full min-w-0">
      <div ref={chartDomRef} style={{ width: '100%', height: `${height}px` }} />
    </div>
  );
};

export { CandlestickMiniChart, computeMA, computeStd };

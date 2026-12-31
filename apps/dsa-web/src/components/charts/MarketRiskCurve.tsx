// 市场风控曲线：市场级风控值（红线）+ 20日跑赢上证个股占比（黄线）+ 上证指数（右轴灰线）
// 红线 v6 = 全市场 MACD 金叉占比原始值（当日 DIF>DEA 个股占比，标准参数 12,26,9）——短期情绪宽度温度计；
//        经参考看板验证：2026 窗口像素提取全曲线 corr 0.965 / MAE 4.5，5 个 tooltip 零误差锚点差 ≤3.2；
//        参数扫描 (12,26,9) 最优（更快参数锚点/全曲线均劣化）；旧 v5.3 五成分加权退役（百分位抹平极值、2025-06 前缺金叉失真）
// 黄线 = 过去 20 个交易日累计收益跑赢上证指数的个股占比（「贝塔与阿尔法」口径，衡量赚钱效应宽度）
// 下方「风控趋势与均线系统」：风控原值 + MA5/MA10/MA20（交易日简单移动平均）+ 上证指数右轴
// 金叉/死叉与阶段涨跌改用风控原值 MACD(12,26,9) 的 DIF 上穿/下穿 DEA 判定
import type React from 'react';
import { useEffect, useMemo, useRef, useState } from 'react';
import { Card, Spin } from 'antd';
import { Crosshair, Loader2, RefreshCw, TrendingUp } from 'lucide-react';
import * as echarts from 'echarts/core';
import { LineChart, ScatterChart } from 'echarts/charts';
import {
  GridComponent,
  DataZoomComponent,
  TooltipComponent,
  LegendComponent,
} from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import { fetchIndexRiskCurve, type IndexRiskCurveResponse } from '../../api/publicFund';
import { findCrossEvents, findCrossPeriodsFromEvents, keepLastConsecutiveCrossEvents, macd, macdZeroAxisFilter, movingAverage } from '../../utils/marketRiskMa';

echarts.use([CanvasRenderer, LineChart, ScatterChart, GridComponent, DataZoomComponent, TooltipComponent, LegendComponent]);

const RISK_COLOR = '#f43f5e'; // 风控值红
const OUT_COLOR = '#facc15'; // 跑赢占比黄
const SH_COLOR = '#94a3b8'; // 上证灰
const MA5_COLOR = '#38bdf8';
const MA10_COLOR = '#22c55e';
const MA20_COLOR = '#f59e0b';
const GOLDEN_CROSS_COLOR = '#f43f5e';
const DEATH_CROSS_COLOR = '#22c55e';

// 两张图共用同一组时间范围按钮（并集），切换时同步作用于两张图
type RangeKey = '1m' | '3m' | '6m' | '1y' | '3y';
const RANGE_DAYS: Record<RangeKey, number> = { '1m': 31, '3m': 92, '6m': 183, '1y': 366, '3y': 1096 };
const RANGE_LABEL: Record<RangeKey, string> = { '1m': '1月', '3m': '3月', '6m': '半年', '1y': '1年', '3y': '3年' };

// 曲线下方说明卡的小节标题
const NoteSection: React.FC<{ color: string; title: string }> = ({ color, title }) => (
  <div className="flex items-center gap-1.5 text-xs font-semibold" style={{ color }}>
    <span className="inline-block h-1.5 w-4 rounded-full" style={{ background: color }} />
    {title}
  </div>
);

const MarketRiskCurve: React.FC = () => {
  const containerRef = useRef<HTMLDivElement>(null);
  const chartRef = useRef<echarts.ECharts | null>(null);
  const maContainerRef = useRef<HTMLDivElement>(null);
  const maChartRef = useRef<echarts.ECharts | null>(null);
  // 记录用户通过底部滑条/滚轮手动调整后的 dataZoom 窗口；
  // 开关（金叉死叉/阶段涨跌）重建 option 时沿用该窗口，避免时间范围被重置回默认
  const zoomRef = useRef<{ start?: number; end?: number; startValue?: string | number; endValue?: string | number } | null>(null);
  const maZoomRef = useRef<{ start?: number; end?: number; startValue?: string | number; endValue?: string | number } | null>(null);
  const [data, setData] = useState<IndexRiskCurveResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [range, setRange] = useState<RangeKey>('1y');
  const [showPhases, setShowPhases] = useState(true);
  const [maShowPhases, setMaShowPhases] = useState(true);
  const [maShowCrosses, setMaShowCrosses] = useState(false);

  const load = async () => {
    setLoading(true);
    try {
      const resp = await fetchIndexRiskCurve();
      setData(resp);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : '加载失败');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void load();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // 仅展示近 3 年（更早的数据留在后端仅作百分位预热，前端窗口不放开）
  const pts = useMemo(() => {
    const all = data?.points ?? [];
    if (!all.length) return [];
    const lastD = all[all.length - 1].date;
    const cutoff = new Date(new Date(`${lastD}T00:00:00`).getTime() - RANGE_DAYS['3y'] * 86400_000)
      .toISOString()
      .slice(0, 10);
    const si = all.findIndex((p) => p.date >= cutoff);
    return si < 0 ? all : all.slice(si);
  }, [data]);

  const allPts = useMemo(() => data?.points ?? [], [data]);

  // MA 用完整历史序列计算，再与展示序列对齐：区间最左端也能拿到区间前的预热样本
  const riskMa = useMemo(() => {
    const risk = allPts.map((p) => p.risk);
    return {
      ma5: movingAverage(risk, 5),
      ma10: movingAverage(risk, 10),
      ma20: movingAverage(risk, 20),
    };
  }, [allPts]);

  // MACD(12,26,9) 同样基于完整历史风控原值计算，用于金叉/死叉与阶段涨跌判定
  const riskMacd = useMemo(() => macd(allPts.map((p) => p.risk)), [allPts]);
  // 只展示零轴下方的金叉、零轴上方的死叉（DIF 相对 0 判定）
  const zeroAxisFilter = useMemo(() => macdZeroAxisFilter(riskMacd.dif), [riskMacd]);

  const maRows = useMemo(() => {
    if (!pts.length) return [];
    const posByDate = new Map(allPts.map((p, i) => [p.date, i]));
    return pts.map((p) => {
      const idx = posByDate.get(p.date);
      return {
        ...p,
        ma5: idx == null ? null : riskMa.ma5[idx] ?? null,
        ma10: idx == null ? null : riskMa.ma10[idx] ?? null,
        ma20: idx == null ? null : riskMa.ma20[idx] ?? null,
        dif: idx == null ? null : riskMacd.dif[idx] ?? null,
        dea: idx == null ? null : riskMacd.dea[idx] ?? null,
        hist: idx == null ? null : riskMacd.hist[idx] ?? null,
      };
    });
  }, [pts, allPts, riskMa, riskMacd]);

  // 底部时间滑块的预设窗口（与主图共用同一 range 状态，保持两图时间范围同步）
  const maRangeWindow = useMemo(() => {
    if (!maRows.length) return null;
    const lastDate = maRows[maRows.length - 1].date;
    const startFrom = new Date(
      new Date(`${lastDate}T00:00:00`).getTime() - RANGE_DAYS[range] * 86400_000,
    )
      .toISOString()
      .slice(0, 10);
    const si = maRows.findIndex((p) => p.date >= startFrom);
    return { start: si < 0 ? maRows[0].date : maRows[si].date, end: lastDate };
  }, [maRows, range]);

  // 金叉→死叉标记：MACD 零轴过滤后，连续同向交叉只保留最后一个
  const maCrossEvents = useMemo(
    () => keepLastConsecutiveCrossEvents(
      findCrossEvents(allPts, riskMacd.dif, riskMacd.dea, zeroAxisFilter),
    ),
    [allPts, riskMacd, zeroAxisFilter],
  );

  // 阶段背景直接用同一份标记信号划分，保证阶段涨跌随最新金叉/死叉自动更新
  // 基于完整序列计算，再裁剪到当前可见范围
  const maBackgroundSegments = useMemo(
    () => findCrossPeriodsFromEvents(allPts, maCrossEvents),
    [allPts, maCrossEvents],
  );

  // 金叉→死叉阶段的阶段涨跌：按阶段首末上证收盘计算；亏损阶段使用绿色背景
  const maStagePeriods = useMemo(() => {
    if (!maBackgroundSegments.length || !maRows.length || !allPts.length) return [];
    const closeByDate = new Map(allPts.map((p) => [p.date, p.sh_close]));
    const firstDate = maRows[0].date;
    const lastDate = maRows[maRows.length - 1].date;
    return maBackgroundSegments
      .filter((s) => s.end >= firstDate && s.start <= lastDate)
      .map((s) => {
        const startClose = closeByDate.get(s.start);
        const endClose = closeByDate.get(s.end);
        const pct = startClose != null && endClose != null && startClose > 0
          ? (endClose / startClose - 1) * 100
          : null;
        return {
          start: s.start,
          end: s.end,
          pct,
          drawStart: s.start < firstDate ? firstDate : s.start,
          drawEnd: s.end > lastDate ? lastDate : s.end,
        };
      });
  }, [maBackgroundSegments, maRows, allPts]);

  const maVisibleCrossEvents = useMemo(() => {
    if (!maRows.length) return [];
    const firstDate = maRows[0].date;
    const lastDate = maRows[maRows.length - 1].date;
    return maCrossEvents.filter((e) => e.date >= firstDate && e.date <= lastDate);
  }, [maCrossEvents, maRows]);

  // 当前时间范围的起始日期（dataZoom 预设窗口）
  const rangeWindow = useMemo(() => {
    if (!pts.length) return null;
    const lastDate = pts[pts.length - 1].date;
    const startFrom = new Date(new Date(`${lastDate}T00:00:00`).getTime() - RANGE_DAYS[range] * 86400_000)
      .toISOString()
      .slice(0, 10);
    const si = pts.findIndex((p) => p.date >= startFrom);
    return { start: si < 0 ? pts[0].date : pts[si].date, end: lastDate };
  }, [pts, range]);

  // 顶部「最新」取风控值最新的点：跑赢占比可能因个股数据晚同步而暂时缺失（显示 —），
  // 不能要求两者同时有值，否则曲线已画到最新日而顶部文字停在旧日期
  const validPts = useMemo(() => pts.filter((p) => p.risk != null), [pts]);
  const last = validPts.length ? validPts[validPts.length - 1] : null;
  const lastIdx = last ? pts.indexOf(last) : -1;
  const riskColor = last?.risk != null
    ? last.risk >= 80 ? '#ef4444' : last.risk >= 60 ? '#f97316' : last.risk >= 40 ? '#eab308' : '#22c55e'
    : '#e2e8f0';

  // 风控值上升阶段：5 日平滑 + zigzag 拐点（回撤 ≥8 分确认峰，反弹 ≥8 分确认谷），谷→峰为一段
  // 每段标注对应上证区间涨跌幅（A股配色：涨红/跌绿）；尾部未确认段（正处上升中）也纳入
  const rallyPhases = useMemo(() => {
    const arr = pts
      .map((p) => ({ date: p.date, risk: p.risk, sh: p.sh_close }))
      .filter((d): d is { date: string; risk: number; sh: number } => d.risk != null && d.sh != null);
    if (arr.length < 40) return [];
    const n = arr.length;
    const sm = arr.map((_, k) => {
      const a = Math.max(0, k - 2);
      const b = Math.min(n - 1, k + 2);
      let s = 0;
      for (let j = a; j <= b; j++) s += arr[j].risk;
      return s / (b - a + 1);
    });
    const DELTA = 15; // 折返 ≥15 分才算拐点，只保留主要上升波段（近 1 年约 8 段）
    const segs: { si: number; ei: number }[] = [];
    let mode: 'up' | 'down' = 'down';
    let lo = 0;
    let hi = 0;
    for (let k = 1; k < n; k++) {
      const v = sm[k];
      if (mode === 'down') {
        if (v < sm[lo]) lo = k;
        else if (v >= sm[lo] + DELTA) { mode = 'up'; hi = k; }
      } else {
        if (v > sm[hi]) hi = k;
        else if (v <= sm[hi] - DELTA) { segs.push({ si: lo, ei: hi }); mode = 'down'; lo = k; }
      }
    }
    if (mode === 'up') segs.push({ si: lo, ei: hi }); // 尾部仍在上升、峰未确认
    return segs.map(({ si, ei }) => ({
      start: arr[si].date,
      end: arr[ei].date,
      pct: (arr[ei].sh / arr[si].sh - 1) * 100,
    }));
  }, [pts]);

  // 近一年分位：每个点取过去 366 天（含当日）窗口内的有效值，计算当前值所处的分位（0-100）
  // 样本不足 30 个（预热期附近）不展示，返回 null
  const pctRank = useMemo(() => {
    const n = pts.length;
    const times = pts.map((p) => new Date(`${p.date}T00:00:00`).getTime());
    const riskRank: (number | null)[] = new Array<number | null>(n).fill(null);
    const outRank: (number | null)[] = new Array<number | null>(n).fill(null);
    for (let i = 0; i < n; i++) {
      const cutoff = times[i] - RANGE_DAYS['1y'] * 86400_000;
      const rVals: number[] = [];
      const oVals: number[] = [];
      for (let j = i; j >= 0 && times[j] >= cutoff; j--) {
        if (pts[j].risk != null) rVals.push(pts[j].risk as number);
        if (pts[j].outperform != null) oVals.push(pts[j].outperform as number);
      }
      if (rVals.length >= 30 && pts[i].risk != null) {
        const v = pts[i].risk as number;
        riskRank[i] = (rVals.filter((x) => x <= v).length / rVals.length) * 100;
      }
      if (oVals.length >= 30 && pts[i].outperform != null) {
        const v = pts[i].outperform as number;
        outRank[i] = (oVals.filter((x) => x <= v).length / oVals.length) * 100;
      }
    }
    return { riskRank, outRank };
  }, [pts]);

  // 与上一交易日比较的差值：风控值（分）、跑赢占比（百分点）
  // 向前找最近一个有值的点（跑赢占比可能因数据晚同步出现 null，跳过后再比）
  const dayDelta = useMemo(() => {
    const n = pts.length;
    const riskDelta: (number | null)[] = new Array<number | null>(n).fill(null);
    const outDelta: (number | null)[] = new Array<number | null>(n).fill(null);
    for (let i = 1; i < n; i++) {
      if (pts[i].risk != null) {
        for (let j = i - 1; j >= 0; j--) {
          if (pts[j].risk != null) {
            riskDelta[i] = (pts[i].risk as number) - (pts[j].risk as number);
            break;
          }
        }
      }
      if (pts[i].outperform != null) {
        for (let j = i - 1; j >= 0; j--) {
          if (pts[j].outperform != null) {
            outDelta[i] = (pts[i].outperform as number) - (pts[j].outperform as number);
            break;
          }
        }
      }
    }
    return { riskDelta, outDelta };
  }, [pts]);

  // 差值展示：+2.31 / -1.05（涨红跌绿），无值返回空串
  const deltaStr = (d: number | null | undefined, digits = 2) => {
    if (d == null) return '';
    return `${d >= 0 ? '+' : ''}${d.toFixed(digits)}`;
  };
  const deltaColor = (d: number | null | undefined) => (d == null ? '' : d >= 0 ? '#f87171' : '#4ade80');

  // 括号内仅展示分位百分数（如 87%），无文字说明
  const rankStr = (r: number | null | undefined) => (r != null ? `${Math.round(r)}%` : '—');

  const option = useMemo(() => {
    if (!pts.length) return null;
    const dates = pts.map((p) => p.date);
    return {
      grid: { left: 52, right: 64, top: 32, bottom: 56 },
      legend: {
        top: 0,
        textStyle: { fontSize: 12 },
        itemWidth: 14,
        data: ['风控值', '跑赢市场家数占比', '上证指数'],
      },
      tooltip: {
        trigger: 'axis',
        confine: true,
        backgroundColor: 'rgba(15,20,30,0.95)',
        borderColor: 'rgba(255,255,255,0.15)',
        textStyle: { color: '#e2e8f0', fontSize: 12 },
        formatter: (params: unknown) => {
          const arr = (params as { name: string; value: number | null; seriesName: string }[]).filter(
            (q) => q.value != null && q.seriesName !== '金叉死叉',
          );
          const idx = dates.indexOf(arr[0]?.name ?? '');
          const p = pts[idx];
          const rr = idx >= 0 ? pctRank.riskRank[idx] : null;
          const oo = idx >= 0 ? pctRank.outRank[idx] : null;
          const dR = idx >= 0 ? dayDelta.riskDelta[idx] : null;
          const dO = idx >= 0 ? dayDelta.outDelta[idx] : null;
          const row = (name: string, color: string, val: string) =>
            `<div>${name} <span style="color:${color};font-weight:600">${val}</span></div>`;
          const deltaHtml = (d: number | null, unit: string) =>
            d == null
              ? ''
              : `，<span style="color:${deltaColor(d)}" title="与上一交易日比较">较上日 ${deltaStr(d)}${unit}</span>`;
          const hoverDate = arr[0]?.name ?? '';
          const phase = showPhases
            ? rallyPhases.find((s) => hoverDate >= s.start && hoverDate <= s.end)
            : undefined;
          let html = `<div style="font-weight:600;margin-bottom:4px">${hoverDate}</div>`;
          for (const q of arr) {
            if (q.seriesName === '风控值') html += row('风控值', RISK_COLOR, `${q.value!.toFixed(2)}（${rankStr(rr)}${deltaHtml(dR, ' 分')}）`);
            else if (q.seriesName === '跑赢市场家数占比') html += row('跑赢市场家数占比', OUT_COLOR, `${q.value!.toFixed(2)}%（${rankStr(oo)}${deltaHtml(dO, ' 个百分点')}）`);
            else if (q.seriesName === '上证指数') {
              const pct = p?.sh_pct;
              const pctHtml = pct != null
                ? ` <span style="color:${pct >= 0 ? '#f87171' : '#4ade80'};font-size:11px">（${pct >= 0 ? '+' : ''}${pct.toFixed(2)}%）</span>`
                : '';
              html += row('上证指数', '#fde68a', `${q.value!.toFixed(2)}${pctHtml}`);
            }
          }
          if (phase) {
            const up = phase.pct >= 0;
            const tone = up ? '#f87171' : '#4ade80';
            html += `<div style="margin-top:5px;padding-top:5px;border-top:1px solid rgba(255,255,255,0.12);font-size:11px">风控值上升段 <span style="font-weight:600">${phase.start} → ${phase.end}</span> · 上证 <span style="color:${tone};font-weight:600">${up ? '+' : ''}${phase.pct.toFixed(1)}%</span></div>`;
          }
          return html;
        },
      },
      xAxis: {
        type: 'category',
        data: dates,
        axisLabel: { fontSize: 10, formatter: (v: string) => v.slice(2) },
        boundaryGap: false,
      },
      yAxis: [
        {
          type: 'value',
          name: '0-100',
          nameTextStyle: { fontSize: 10, color: '#64748b' },
          min: 0,
          max: 100,
          axisLabel: { fontSize: 10 },
          splitLine: { lineStyle: { color: 'rgba(255,255,255,0.08)' } },
        },
        {
          type: 'value',
          name: '上证指数',
          nameTextStyle: { fontSize: 10, color: '#64748b' },
          scale: true,
          axisLabel: { fontSize: 10, formatter: (v: number) => Math.round(v).toLocaleString('zh-CN') },
          splitLine: { show: false },
        },
      ],
      dataZoom: [
        { type: 'inside', ...(zoomRef.current ?? { startValue: rangeWindow?.start, endValue: rangeWindow?.end }) },
        {
          type: 'slider',
          height: 18,
          bottom: 8,
          ...(zoomRef.current ?? { startValue: rangeWindow?.start, endValue: rangeWindow?.end }),
          labelFormatter: (v: string | number) => String(v).slice(2),
        },
      ],
      series: [
        {
          name: '风控值',
          type: 'line',
          yAxisIndex: 0,
          data: pts.map((p) => p.risk),
          symbol: 'none',
          connectNulls: true,
          lineStyle: { color: RISK_COLOR, width: 1.8 },
          itemStyle: { color: RISK_COLOR },
          z: 3,
          // 风控值上升阶段的背景标注：区间内上证涨跌幅，涨红/跌绿
          markArea: showPhases && rallyPhases.length ? {
            silent: true,
            data: rallyPhases.map((s) => {
              const up = s.pct >= 0;
              return [
                {
                  xAxis: s.start,
                  itemStyle: { color: up ? 'rgba(244,63,94,0.10)' : 'rgba(34,197,94,0.12)' },
                  label: {
                    show: true,
                    formatter: `${up ? '+' : ''}${s.pct.toFixed(1)}%`,
                    color: up ? '#f87171' : '#4ade80',
                    fontSize: 10,
                    position: 'insideTop',
                    distance: 3,
                  },
                },
                { xAxis: s.end },
              ];
            }),
          } : undefined,
          // 参考线：低风险 20%（绿）/ 机会 30%（黄）/ 警戒 70%（粉红）/ 高风险 80%（红）
          markLine: {
            silent: true,
            symbol: 'none',
            animation: false,
            data: [
              { yAxis: 20, lineStyle: { color: '#22c55e', type: 'dashed', width: 1, opacity: 0.7 }, label: { show: true, position: 'end', distance: 2, formatter: '低风险 20', color: '#4ade80', fontSize: 10, backgroundColor: 'rgba(15,23,42,0.75)', padding: [1, 3], borderRadius: 2 } },
              { yAxis: 30, lineStyle: { color: '#eab308', type: 'dashed', width: 1, opacity: 0.7 }, label: { show: true, position: 'end', distance: 2, formatter: '机会 30', color: '#facc15', fontSize: 10, backgroundColor: 'rgba(15,23,42,0.75)', padding: [1, 3], borderRadius: 2 } },
              { yAxis: 70, lineStyle: { color: '#fb7185', type: 'dashed', width: 1, opacity: 0.6 }, label: { show: true, position: 'end', distance: 2, formatter: '警戒 70', color: '#fda4af', fontSize: 10, backgroundColor: 'rgba(15,23,42,0.75)', padding: [1, 3], borderRadius: 2 } },
              { yAxis: 80, lineStyle: { color: '#ef4444', type: 'dashed', width: 1, opacity: 0.7 }, label: { show: true, position: 'end', distance: 2, formatter: '高风险 80', color: '#f87171', fontSize: 10, backgroundColor: 'rgba(15,23,42,0.75)', padding: [1, 3], borderRadius: 2 } },
            ],
          },
        },
        {
          name: '跑赢市场家数占比',
          type: 'line',
          yAxisIndex: 0,
          data: pts.map((p) => p.outperform),
          symbol: 'none',
          connectNulls: true,
          lineStyle: { color: OUT_COLOR, width: 1.4 },
          itemStyle: { color: OUT_COLOR },
          z: 2,
        },
        {
          name: '上证指数',
          type: 'line',
          yAxisIndex: 1,
          data: pts.map((p) => p.sh_close),
          symbol: 'none',
          connectNulls: true,
          lineStyle: { color: SH_COLOR, width: 1.1, opacity: 0.65 },
          itemStyle: { color: SH_COLOR, opacity: 0.65 },
          z: 1,
        },
      ],
    };
  }, [pts, rangeWindow, showPhases, rallyPhases, pctRank, dayDelta]);

  const maOption = useMemo(() => {
    if (!maRows.length) return null;
    const rows = maRows;
    const dates = rows.map((p) => p.date);
    return {
      grid: { left: 48, right: 64, top: 36, bottom: 56 },
      legend: {
        top: 0,
        textStyle: { fontSize: 11 },
        itemWidth: 14,
        itemHeight: 8,
        data: ['风控原值', 'MA5', 'MA10', 'MA20', '上证指数'],
      },
      tooltip: {
        trigger: 'axis',
        confine: true,
        backgroundColor: 'rgba(15,20,30,0.95)',
        borderColor: 'rgba(255,255,255,0.15)',
        textStyle: { color: '#e2e8f0', fontSize: 12 },
        formatter: (params: unknown) => {
          const arr = (params as { name: string; value: number | null; seriesName: string }[]).filter(
            (q) => q.value != null,
          );
          const hoverDate = arr[0]?.name ?? '';
          if (!hoverDate) return '';
          const point = rows.find((p) => p.date === hoverDate);
          const byName = new Map(arr.map((q) => [q.seriesName, q.value]));
          const line = (name: string, color: string, value: number | null | undefined) =>
            `<div>${name} <span style="color:${color};font-weight:600">${value == null ? '—' : value.toFixed(2)}</span></div>`;
          let html = `<div style="font-weight:600;margin-bottom:4px">${hoverDate}</div>`;
          html += line('风控原值', RISK_COLOR, byName.get('风控原值'));
          html += line('MA5', MA5_COLOR, byName.get('MA5'));
          html += line('MA10', MA10_COLOR, byName.get('MA10'));
          html += line('MA20', MA20_COLOR, byName.get('MA20'));
          if (point?.dif != null && point?.dea != null && point?.hist != null) {
            const h = point.hist;
            html += `<div>MACD(12,26,9) <span style="color:#c084fc;font-weight:600">DIF ${point.dif.toFixed(2)}</span> / <span style="color:#38bdf8;font-weight:600">DEA ${point.dea.toFixed(2)}</span> / <span style="color:${h >= 0 ? '#f87171' : '#4ade80'};font-weight:600">柱 ${h >= 0 ? '+' : ''}${h.toFixed(2)}</span> <span style="color:#94a3b8;font-size:11px">· 零轴${point.dif >= 0 ? '上' : '下'}</span></div>`;
          }
          const sh = byName.get('上证指数');
          const pct = point?.sh_pct;
          const pctHtml = pct != null
            ? ` <span style="color:${pct >= 0 ? '#f87171' : '#4ade80'};font-size:11px">（${pct >= 0 ? '+' : ''}${pct.toFixed(2)}%）</span>`
            : '';
          html += `<div>上证指数 <span style="color:#fde68a;font-weight:600">${sh == null ? '—' : sh.toFixed(2)}</span>${sh == null ? '' : pctHtml}</div>`;
          const stage = maShowPhases
            ? maStagePeriods.find((s) => hoverDate >= s.start && hoverDate <= s.end)
            : undefined;
          if (stage) {
            const up = (stage.pct ?? 0) >= 0;
            const tone = stage.pct == null ? '#94a3b8' : up ? '#f87171' : '#4ade80';
            const pctText = stage.pct == null ? '—' : `${up ? '+' : ''}${stage.pct.toFixed(1)}%`;
            html += `<div style="margin-top:5px;padding-top:5px;border-top:1px solid rgba(255,255,255,0.12);font-size:11px">阶段涨跌 <span style="font-weight:600">${stage.start} → ${stage.end}</span> · 上证 <span style="color:${tone};font-weight:600">${pctText}</span></div>`;
          } else {
            const period = maBackgroundSegments.find((s) => hoverDate >= s.start && hoverDate <= s.end);
            if (period) {
              html += `<div style="margin-top:5px;padding-top:5px;border-top:1px solid rgba(255,255,255,0.12);font-size:11px">连续时段 <span style="font-weight:600">${period.start} → ${period.end}</span></div>`;
            }
          }
          return html;
        },
      },
      xAxis: {
        type: 'category',
        data: dates,
        axisLabel: { fontSize: 10, formatter: (v: string) => v.slice(2) },
        boundaryGap: false,
      },
      dataZoom: [
        { type: 'inside', ...(maZoomRef.current ?? { startValue: maRangeWindow?.start, endValue: maRangeWindow?.end }) },
        {
          type: 'slider',
          height: 18,
          bottom: 8,
          ...(maZoomRef.current ?? { startValue: maRangeWindow?.start, endValue: maRangeWindow?.end }),
          labelFormatter: (v: string | number) => String(v).slice(2),
        },
      ],
      yAxis: [
        {
          type: 'value',
          min: 0,
          max: 100,
          axisLabel: { fontSize: 10 },
          splitLine: { lineStyle: { color: 'rgba(255,255,255,0.08)' } },
        },
        {
          type: 'value',
          name: '上证指数',
          nameTextStyle: { fontSize: 10, color: '#64748b' },
          scale: true,
          axisLabel: { fontSize: 10, formatter: (v: number) => Math.round(v).toLocaleString('zh-CN') },
          splitLine: { show: false },
        },
      ],
      series: [
        {
          name: '风控原值',
          type: 'line',
          yAxisIndex: 0,
          data: rows.map((p) => p.risk ?? null),
          symbol: 'none',
          connectNulls: true,
          lineStyle: { color: RISK_COLOR, width: 1.8 },
          itemStyle: { color: RISK_COLOR },
          markArea: maShowPhases && maStagePeriods.length ? {
            silent: true,
            data: maStagePeriods.map((s) => {
              const up = (s.pct ?? 0) >= 0;
              const bg = s.pct == null
                ? 'rgba(148,163,184,0.10)'
                : up ? 'rgba(244,63,94,0.14)' : 'rgba(34,197,94,0.16)';
              const labelColor = s.pct == null ? '#94a3b8' : up ? '#f87171' : '#4ade80';
              const pctText = s.pct == null ? '—' : `${up ? '+' : ''}${s.pct.toFixed(1)}%`;
              return [
                {
                  xAxis: s.drawStart,
                  itemStyle: { color: bg },
                  label: {
                    show: true,
                    formatter: pctText,
                    color: labelColor,
                    fontSize: 10,
                    position: 'insideTop',
                    distance: 3,
                  },
                },
                { xAxis: s.drawEnd },
              ];
            }),
          } : undefined,
          z: 4,
          // 参考线：低风险 20 / 机会 30 / 警戒 70 / 高风险 80
          markLine: {
            silent: true,
            symbol: 'none',
            animation: false,
            data: [
              { yAxis: 80, lineStyle: { color: '#ef4444', type: 'dashed', width: 1, opacity: 0.65 }, label: { show: true, position: 'end', distance: 2, formatter: '高风险 80', color: '#f87171', fontSize: 10, backgroundColor: 'rgba(15,23,42,0.75)', padding: [1, 3], borderRadius: 2 } },
              { yAxis: 70, lineStyle: { color: '#fb7185', type: 'dashed', width: 1, opacity: 0.55 }, label: { show: true, position: 'end', distance: 2, formatter: '警戒 70', color: '#fda4af', fontSize: 10, backgroundColor: 'rgba(15,23,42,0.75)', padding: [1, 3], borderRadius: 2 } },
              { yAxis: 30, lineStyle: { color: '#eab308', type: 'dashed', width: 1, opacity: 0.65 }, label: { show: true, position: 'end', distance: 2, formatter: '机会 30', color: '#facc15', fontSize: 10, backgroundColor: 'rgba(15,23,42,0.75)', padding: [1, 3], borderRadius: 2 } },
              { yAxis: 20, lineStyle: { color: '#22c55e', type: 'dashed', width: 1, opacity: 0.65 }, label: { show: true, position: 'end', distance: 2, formatter: '低风险 20', color: '#4ade80', fontSize: 10, backgroundColor: 'rgba(15,23,42,0.75)', padding: [1, 3], borderRadius: 2 } },
            ],
          },
        },
        {
          name: 'MA5',
          type: 'line',
          yAxisIndex: 0,
          data: rows.map((p) => p.ma5),
          symbol: 'none',
          connectNulls: false,
          lineStyle: { color: MA5_COLOR, width: 1.3 },
          itemStyle: { color: MA5_COLOR },
          z: 3,
        },
        {
          name: 'MA10',
          type: 'line',
          yAxisIndex: 0,
          data: rows.map((p) => p.ma10),
          symbol: 'none',
          connectNulls: false,
          lineStyle: { color: MA10_COLOR, width: 1.3 },
          itemStyle: { color: MA10_COLOR },
          z: 2,
        },
        {
          name: 'MA20',
          type: 'line',
          yAxisIndex: 0,
          data: rows.map((p) => p.ma20),
          symbol: 'none',
          connectNulls: false,
          lineStyle: { color: MA20_COLOR, width: 1.3 },
          itemStyle: { color: MA20_COLOR },
          z: 2,
        },
        {
          name: '上证指数',
          type: 'line',
          yAxisIndex: 1,
          data: rows.map((p) => p.sh_close ?? null),
          symbol: 'none',
          connectNulls: true,
          lineStyle: { color: SH_COLOR, width: 1.1, opacity: 0.65 },
          itemStyle: { color: SH_COLOR, opacity: 0.65 },
          z: 1,
        },
        {
          name: '金叉死叉',
          type: 'scatter',
          yAxisIndex: 0,
          symbol: 'circle',
          symbolSize: 7,
          silent: true,
          tooltip: { show: false },
          z: 6,
          data: maShowCrosses ? maVisibleCrossEvents.map((e) => {
            const isGolden = e.type === 'golden';
            const color = isGolden ? GOLDEN_CROSS_COLOR : DEATH_CROSS_COLOR;
            return {
              name: isGolden ? '金叉' : '死叉',
              value: [e.date, e.risk],
              itemStyle: { color, borderColor: '#fff', borderWidth: 1.5 },
              label: {
                show: true,
                formatter: isGolden ? '金叉' : '死叉',
                position: isGolden ? 'top' : 'bottom',
                distance: 8,
                color: '#fff',
                backgroundColor: color,
                borderRadius: 10,
                padding: [3, 7],
                fontSize: 10,
                fontWeight: 600,
                shadowBlur: 6,
                shadowColor: 'rgba(0,0,0,0.35)',
              },
            };
          }) : [],
        },
      ],
    };
  }, [maRows, maRangeWindow, maStagePeriods, maBackgroundSegments, maVisibleCrossEvents, maShowPhases, maShowCrosses]);

  useEffect(() => {
    if (!containerRef.current) return;
    if (!chartRef.current) {
      const chart = echarts.init(containerRef.current);
      chart.on('datazoom', () => {
        const dz = (chart.getOption().dataZoom as Array<{ start?: number; end?: number; startValue?: string | number; endValue?: string | number }> | undefined)?.[0];
        if (dz) zoomRef.current = { start: dz.start, end: dz.end, startValue: dz.startValue, endValue: dz.endValue };
      });
      chartRef.current = chart;
    }
    if (option) {
      chartRef.current.setOption(option, true);
    }
  }, [option]);

  useEffect(() => {
    const onResize = () => chartRef.current?.resize();
    window.addEventListener('resize', onResize);
    return () => {
      window.removeEventListener('resize', onResize);
      chartRef.current?.dispose();
      chartRef.current = null;
    };
  }, []);

  useEffect(() => {
    if (!maContainerRef.current) return;
    if (!maChartRef.current) {
      const chart = echarts.init(maContainerRef.current);
      chart.on('datazoom', () => {
        const dz = (chart.getOption().dataZoom as Array<{ start?: number; end?: number; startValue?: string | number; endValue?: string | number }> | undefined)?.[0];
        if (dz) maZoomRef.current = { start: dz.start, end: dz.end, startValue: dz.startValue, endValue: dz.endValue };
      });
      maChartRef.current = chart;
      // 两图联动：tooltip 同日期联动 + dataZoom（底部滑条/滚轮）互相同步；共用 x 轴日期序列
      if (chartRef.current) {
        echarts.connect([chartRef.current, chart]);
      }
    }
    if (maOption) {
      maChartRef.current.setOption(maOption, true);
    }
  }, [maOption]);

  useEffect(() => {
    const onResize = () => maChartRef.current?.resize();
    window.addEventListener('resize', onResize);
    return () => {
      window.removeEventListener('resize', onResize);
      maChartRef.current?.dispose();
      maChartRef.current = null;
    };
  }, []);

  // 共享时间范围切换：清空两图的手动缩放窗口，两图同步重置到新按钮的默认窗口
  const applySharedRange = (k: RangeKey) => {
    zoomRef.current = null;
    maZoomRef.current = null;
    setRange(k);
  };

  const rangeButtons = (
    <div className="flex overflow-hidden rounded-md border border-white/10">
      {(Object.keys(RANGE_LABEL) as RangeKey[]).map((k) => (
        <button
          key={k}
          onClick={() => applySharedRange(k)}
          className="px-2 py-0.5 text-[11px]"
          style={{
            color: range === k ? '#e2e8f0' : '#94a3b8',
            background: range === k ? 'rgba(255,255,255,0.12)' : 'transparent',
          }}
        >
          {RANGE_LABEL[k]}
        </button>
      ))}
    </div>
  );

  return (
    <div className="flex flex-col gap-3">
      <Card>
        <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
          <div className="flex flex-wrap items-center gap-x-4 gap-y-1">
            <span className="text-sm font-semibold text-foreground">市场风控曲线</span>
            {last && (
              <span className="text-xs text-secondary-text">
                最新（{last.date}）：风控值{' '}
                <span className="font-mono font-bold" style={{ color: riskColor }}>{last.risk?.toFixed(1)}</span>
                （{rankStr(lastIdx >= 0 ? pctRank.riskRank[lastIdx] : null)}
                {lastIdx >= 0 && dayDelta.riskDelta[lastIdx] != null && (
                  <span
                    className="font-mono text-[10px]"
                    style={{ color: deltaColor(dayDelta.riskDelta[lastIdx]) }}
                    title="与上一交易日比较（单位：分）"
                  >
                    ，较上日 {deltaStr(dayDelta.riskDelta[lastIdx])} 分
                  </span>
                )}
                ）
                {' '}· 跑赢占比{' '}
                {last.outperform != null ? (
                  <>
                    <span className="font-mono font-bold" style={{ color: OUT_COLOR }}>{last.outperform.toFixed(1)}%</span>
                    （{rankStr(lastIdx >= 0 ? pctRank.outRank[lastIdx] : null)}
                    {lastIdx >= 0 && dayDelta.outDelta[lastIdx] != null && (
                      <span
                        className="font-mono text-[10px]"
                        style={{ color: deltaColor(dayDelta.outDelta[lastIdx]) }}
                        title="与上一交易日比较（单位：百分点）"
                      >
                        ，较上日 {deltaStr(dayDelta.outDelta[lastIdx])} 个百分点
                      </span>
                    )}
                    ）
                  </>
                ) : (
                  <span title="个股 20 日收益数据尚未同步到最新交易日，稍后自动补上">—</span>
                )}
                {last.sh_close != null && (
                  <>
                    {' '}· 上证{' '}
                    <span className="font-mono" style={{ color: '#fde68a' }}>{last.sh_close.toFixed(2)}</span>
                    {last.sh_pct != null && (
                      <span style={{ color: last.sh_pct >= 0 ? '#f87171' : '#4ade80' }}>
                        （{last.sh_pct >= 0 ? '+' : ''}{last.sh_pct.toFixed(2)}%）
                      </span>
                    )}
                  </>
                )}
              </span>
            )}
          </div>
          <div className="flex items-center gap-2">
            <button
              onClick={() => setShowPhases((v) => !v)}
              className="flex items-center gap-1 text-[11px]"
              style={{ color: showPhases ? '#f43f5e' : '#94a3b8' }}
              title="风控值上升阶段对应上证指数涨跌幅（涨红/跌绿背景）"
            >
              <TrendingUp className="h-3 w-3" />
              阶段涨跌{showPhases ? ' ✓' : ''}
            </button>
            {rangeButtons}
            <button
              onClick={() => void load()}
              className="flex items-center gap-1 text-[11px] text-secondary-text hover:text-foreground"
            >
              <RefreshCw className={`h-3 w-3 ${loading ? 'animate-spin' : ''}`} />
              刷新
            </button>
          </div>
        </div>

        {error ? (
          <div className="flex items-center gap-1.5 py-6 text-xs text-tertiary-text">
            <Loader2 className="h-3.5 w-3.5" />
            加载失败：{error}
          </div>
        ) : loading && !data ? (
          <div className="flex items-center justify-center py-10 text-xs text-secondary-text">
            <Spin size="small" className="mr-2" />
            市场风控曲线计算中（首次约 30-60 秒，之后 10 分钟缓存秒回）…
          </div>
        ) : (
          <div ref={containerRef} className="h-[420px] w-full" />
        )}
      </Card>

      {data && pts.length > 0 ? (
        <Card>
          <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
            <span className="text-sm font-semibold text-foreground">风控趋势与均线系统</span>
            <div className="flex items-center gap-2">
              <button
                onClick={() => setMaShowCrosses((v) => !v)}
                className="flex items-center gap-1 text-[11px]"
                style={{ color: maShowCrosses ? '#f43f5e' : '#94a3b8' }}
                title="显示/隐藏 MACD 金叉、死叉标记（只标零轴下方金叉与零轴上方死叉，连续同向交叉只标最后一个，默认不展示）"
              >
                <Crosshair className="h-3 w-3" />
                金叉死叉{maShowCrosses ? ' ✓' : ''}
              </button>
              <button
                onClick={() => setMaShowPhases((v) => !v)}
                className="flex items-center gap-1 text-[11px]"
                style={{ color: maShowPhases ? '#f43f5e' : '#94a3b8' }}
                title="MACD 零轴下方金叉→零轴上方死叉阶段的上证指数涨跌幅（按图上显示的折叠后金叉/死叉自动更新，阶段上涨红、亏损绿背景）"
              >
                <TrendingUp className="h-3 w-3" />
                阶段涨跌{maShowPhases ? ' ✓' : ''}
              </button>
              {rangeButtons}
            </div>
          </div>
          <div ref={maContainerRef} className="h-[420px] w-full" />
          <div className="mt-1.5 text-[11px] leading-relaxed text-tertiary-text">
            风控原值 + MA5 / MA10 / MA20（交易日简单移动平均，仅作趋势参照） · 阶段背景 = 按图上显示的折叠后金叉/死叉自动划分（金叉买入至死叉卖出，上证阶段上涨红 / 亏损绿；连续同向只取最后一个；下穿次日即拉回视为连续；少于 3 个交易日不计） · 金叉=DIF 上穿 DEA 且 DIF&lt;0 · 死叉=DIF 下穿 DEA 且 DIF&gt;0（零轴上金叉、零轴下死叉不显示） · 金叉/死叉标记默认隐藏，可右上角开启
          </div>
        </Card>
      ) : null}

      {/* 曲线含义和公式 */}
      <Card>
        <div className="space-y-3 text-xs leading-relaxed text-secondary-text">
          <div className="text-sm font-semibold text-foreground">曲线含义与公式</div>

          <div className="space-y-1.5">
            <NoteSection color={RISK_COLOR} title="红线：风控值（A股全市场 MACD 金叉占比）" />
            <p>
              衡量「当前市场情绪有多亢奋」，0~100，越高越危险。口径为 A股全市场（沪深 A 股，不含北交所、港股）MACD 金叉占比原始值：当日
              DIF&gt;DEA（金叉状态、短期多头）的个股占 A股个股比例。普涨时个股集体金叉→冲上 80+（情绪亢奋、风险积累）；
              连跌时集体死叉→砸到 20 以下（情绪冰点、反而常是底部区域）。经参考看板验证：全曲线相关 0.965、
              5 个 tooltip 锚点差 ≤3.2；参数扫描确认标准 (12,26,9) 最优。
            </p>
            <div className="rounded-md border border-white/10 bg-black/20 px-3 py-2 font-mono text-[11px] text-foreground">
              风控值 = 当日 DIF&gt;DEA 个股数 / A股个股数 × 100（沪深 A 股、不含北交所、港股；MACD 12,26,9，未复权收盘价）
            </div>
            <ul className="ml-4 list-disc space-y-0.5">
              <li><span className="text-foreground">&gt;80 亢奋区</span>：几乎全部个股金叉状态，普涨把情绪推至极端，历史上易出现回调</li>
              <li><span className="text-foreground">&lt;20 冰点区</span>：集体死叉、情绪冰点，反而常是底部区域</li>
              <li><span className="text-foreground">急升/急跌</span>：情绪开关打开/关闭（少数股拉动 ↔ 全面开花 ↔ 全面退潮），转折比指数本身更灵敏</li>
              <li><span className="text-foreground">不做平滑/百分位变换</span>：变换会抹平极值、钝化转折；原始值即情绪宽度本身</li>
            </ul>
          </div>

          <div className="space-y-1.5">
            <NoteSection color={OUT_COLOR} title="黄线：跑赢市场家数占比（市场宽度）" />
            <p>
              过去 20 个交易日里，累计收益跑赢上证指数的个股占 A股全市场（沪深 A 股，不含北交所、港股）的百分比。比如 73.8% =
              约四分之三的股票最近 20 天涨幅超过上证指数本身（有效样本 ≥1000 只）。
            </p>
            <ul className="ml-4 list-disc space-y-0.5">
              <li><span className="text-foreground">黄线高</span>：普涨行情，钱分散在大多数股票里，赚钱效应好</li>
              <li><span className="text-foreground">黄线低</span>：指数可能还在涨，但只有少数权重股在拉（「赚了指数不赚钱」）</li>
              <li><span className="text-foreground">黄线从低位急拉</span>：行情从「少数股拉动」切换成「全面开花」，往往是个股层面行情启动的信号</li>
            </ul>
          </div>

          <div className="space-y-1.5">
            <NoteSection color="#38bdf8" title="两条线配合看" />
            <ul className="ml-4 list-disc space-y-0.5">
              <li>红线冲高 + 黄线急跌 → 指数虚涨，风险在积累</li>
              <li>红线回落 + 黄线急升 → 指数降温但个股普涨，健康轮动</li>
              <li>红线 &gt;80 为情绪亢奋区（普涨金叉），历史上易出现回调；&lt;20 为冰点区（集体死叉），反而常是底部区域</li>
            </ul>
          </div>
        </div>
      </Card>
    </div>
  );
};

export default MarketRiskCurve;

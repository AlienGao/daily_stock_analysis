// 持仓偏移散点图：x = 持仓估算收益，y = 实际净值收益，45° 虚线 = 估算=实际。
// 点在斜线上方 → 实际跑赢估算（偏移>0，红）；下方 → 跑输（绿）。离线越远漂移越大。
import type React from 'react';
import { useEffect, useMemo, useRef } from 'react';
import * as echarts from 'echarts/core';
import { ScatterChart } from 'echarts/charts';
import {
  GridComponent,
  TooltipComponent,
  MarkLineComponent,
  DataZoomComponent,
} from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import type { PublicFundNavDevScatterPoint } from '../../api/publicFund';

echarts.use([CanvasRenderer, ScatterChart, GridComponent, TooltipComponent, MarkLineComponent, DataZoomComponent]);

const UP_COLOR = '#ef4444'; // 偏移>0：实际跑赢估算（红，与偏移列表同色约定）
const DOWN_COLOR = '#10b981'; // 偏移<0：跑输（绿）

type Props = {
  points: PublicFundNavDevScatterPoint[];
  /** 点击散点回调（再次点击同一点传 null） */
  onSelectPoint?: (p: PublicFundNavDevScatterPoint | null) => void;
  /** 当前选中基金代码（用于高亮） */
  selectedCode?: string | null;
};

const NavDevScatterChart: React.FC<Props> = ({ points, onSelectPoint, selectedCode }) => {
  const containerRef = useRef<HTMLDivElement>(null);
  const chartRef = useRef<echarts.ECharts | null>(null);
  // 点击回调经 ref 转发，避免重复绑定 chart 事件
  const onSelectRef = useRef(onSelectPoint);
  onSelectRef.current = onSelectPoint;

  // 对称轴范围：让 45° 参考线真正呈对角
  const lim = useMemo(() => {
    let m = 0;
    for (const p of points) {
      if (p.e != null && Number.isFinite(p.e)) m = Math.max(m, Math.abs(p.e));
      if (p.a != null && Number.isFinite(p.a)) m = Math.max(m, Math.abs(p.a));
    }
    return Math.max(0.5, Math.ceil(m * 105) / 100);
  }, [points]);

  const option = useMemo(() => {
    const data = points.map((p) => {
      const d = p.d ?? 0;
      const selected = selectedCode != null && p.c === selectedCode;
      return {
        value: [p.e, p.a, p.n, p.c, p.t, p.d, p.cov],
        itemStyle: {
          color: d >= 0 ? UP_COLOR : DOWN_COLOR,
          opacity: selected ? 1 : 0.55,
          ...(selected ? { borderColor: '#ffffff', borderWidth: 1.5 } : {}),
        },
        symbolSize: (selected ? 10 : 4) + Math.min(7, Math.abs(d) * 3), // 漂移越大点越大
      };
    });
    return {
      grid: { left: 56, right: 24, top: 36, bottom: 44 },
      xAxis: {
        type: 'value',
        name: '估算收益 %',
        nameLocation: 'middle',
        nameGap: 26,
        min: -lim,
        max: lim,
        splitLine: { show: true, lineStyle: { opacity: 0.25 } },
        axisLabel: { formatter: (v: number) => v.toFixed(1) },
      },
      yAxis: {
        type: 'value',
        name: '实际收益 %',
        nameLocation: 'end',
        nameGap: 10,
        min: -lim,
        max: lim,
        splitLine: { show: true, lineStyle: { opacity: 0.25 } },
        axisLabel: { formatter: (v: number) => v.toFixed(1) },
      },
      tooltip: {
        trigger: 'item',
        confine: true,
        backgroundColor: 'rgba(15,20,30,0.95)',
        borderColor: 'rgba(255,255,255,0.15)',
        textStyle: { color: '#e2e8f0', fontSize: 12 },
        formatter: (params: { value: [number, number, string, string, string, number, number] }) => {
          const [, , name, code, type, d, cov] = params.value;
          const fmt = (v: number | undefined | null) =>
            v == null ? '--' : `${v >= 0 ? '+' : ''}${v.toFixed(2)}%`;
          const dColor = d == null ? undefined : d >= 0 ? UP_COLOR : DOWN_COLOR;
          const dText = d == null ? '--' : `${d >= 0 ? '+' : ''}${d.toFixed(2)}%`;
          return [
            `<div style="font-weight:600">${name || code}</div>`,
            `<div style="opacity:.7;font-size:12px">${code}${type ? ` · ${type}` : ''}${cov != null ? ` · 覆盖 ${cov.toFixed(0)}%` : ''}</div>`,
            `<div style="margin-top:4px">估算 ${fmt(params.value[0])} · 实际 ${fmt(params.value[1])}</div>`,
            `<div style="color:${dColor ?? 'inherit'};font-weight:600">偏移 ${dText}</div>`,
          ].join('');
        },
      },
      dataZoom: [
        { type: 'inside', xAxisIndex: 0, yAxisIndex: 0, filterMode: 'none' }, // 滚轮缩放看密集中心
      ],
      series: [
        {
          type: 'scatter',
          data,
          cursor: 'pointer',
          emphasis: { scale: 1.6, itemStyle: { opacity: 1 } },
          markLine: {
            silent: true,
            symbol: 'none',
            animation: false,
            lineStyle: { type: 'dashed', color: '#94a3b8', opacity: 0.7 },
            label: { formatter: '估算=实际', color: '#94a3b8', position: 'end' },
            data: [
              [
                { coord: [-lim, -lim] },
                { coord: [lim, lim] },
              ],
            ],
          },
        },
      ],
    };
  }, [points, lim, selectedCode]);

  // 初始化：幂等复用实例（StrictMode/HMR 重挂载时 dispose 会留下死 canvas 挡住鼠标事件，
  // 与 CandlestickMiniChart 相同采用 getInstanceByDom || init，不主动 dispose）
  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;
    const chart = echarts.getInstanceByDom(el) || echarts.init(el);
    chartRef.current = chart;
    const observer = new ResizeObserver(() => chart.resize());
    observer.observe(el);
    return () => {
      observer.disconnect();
      chartRef.current = null;
    };
  }, []);

  useEffect(() => {
    chartRef.current?.setOption(option, { notMerge: true });
  }, [option]);

  // 点击散点 → 回调选中基金；重复点击同一点视为取消
  const prevClickCodeRef = useRef<string | null>(null);
  useEffect(() => {
    const chart = chartRef.current;
    if (!chart) return;
    if (selectedCode == null) prevClickCodeRef.current = null; // 外部清除选中后重置点击状态
    const handler = (params: { componentType: string; seriesType?: string; dataIndex: number }) => {
      if (params.componentType !== 'series' || params.seriesType !== 'scatter') return;
      const p = points[params.dataIndex];
      if (!p || !onSelectRef.current) return;
      if (prevClickCodeRef.current === p.c) {
        prevClickCodeRef.current = null;
        onSelectRef.current(null);
      } else {
        prevClickCodeRef.current = p.c;
        onSelectRef.current(p);
      }
    };
    chart.off('click');
    chart.on('click', handler);
    return () => chart.off('click');
  }, [points, selectedCode]);

  return <div ref={containerRef} className="h-[420px] w-full" />;
};

export default NavDevScatterChart;

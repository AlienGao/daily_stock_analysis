import React, { useEffect, useRef, useState } from 'react';
import * as echarts from 'echarts/core';
import { BarChart, LineChart } from 'echarts/charts';
import {
  DataZoomComponent,
  GridComponent,
  LegendComponent,
  TooltipComponent,
} from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import { Loader2 } from 'lucide-react';
import { fetchEtfFlowBoard, type EtfFlowBoardResponse } from '../../api/publicFund';

echarts.use([
  BarChart,
  LineChart,
  GridComponent,
  LegendComponent,
  TooltipComponent,
  DataZoomComponent,
  CanvasRenderer,
]);

const fmtYi = (v: number | null): string => (v == null ? '--' : `${v > 0 ? '+' : ''}${v.toFixed(1)} 亿`);

/** 资金看板顶部：成交额前 20 宽基 ETF 每日净买入（柱） × 上证综指收盘（线） */
const WideBaseFlowChart: React.FC = () => {
  const [range, setRange] = useState<'1y' | '3y'>('3y');
  const [data, setData] = useState<EtfFlowBoardResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [err, setErr] = useState<string | null>(null);
  const chartRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    let cancelled = false;
    fetchEtfFlowBoard(range === '3y' ? 730 : 260)
      .then((resp) => {
        if (!cancelled) setData(resp);
      })
      .catch((e: unknown) => {
        if (!cancelled) setErr(e instanceof Error ? e.message : String(e));
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [range]);

  useEffect(() => {
    if (!chartRef.current || !data) return;
    const rowsAsc = [...data.rows].reverse();
    if (rowsAsc.length === 0) return;
    const dates = rowsAsc.map((r) => r.date);
    // 成交额前 20 宽基 ETF 的当日净买入合计（后端按最新交易日成交额排名选出的固定名单）
    const topMap = new Map((data.top20?.rows ?? []).map((r) => [r.date, r.net_buy ?? null]));
    const netBuy = rowsAsc.map((r) => topMap.get(r.date) ?? null);
    const shClose = rowsAsc.map((r) => data.sh_close?.[r.date] ?? null);
    const shPct = rowsAsc.map((r, i) => {
      const direct = data.sh_pct_chg?.[r.date];
      if (direct != null) return direct;
      // 个别日缺 pct_chg 时按前一有值收盘价推算，保持 tooltip 完整
      let prev: number | null = null;
      for (let j = i - 1; j >= 0; j--) {
        if (shClose[j] != null) {
          prev = shClose[j];
          break;
        }
      }
      const cur = shClose[i];
      return cur != null && prev != null && prev !== 0 ? (cur / prev - 1) * 100 : null;
    });

    const chart = echarts.init(chartRef.current);
    chart.setOption({
      legend: {
        top: 0,
        left: 'center',
        itemWidth: 14,
        itemHeight: 10,
        textStyle: { color: '#cbd5e1', fontSize: 11 },
        data: ['前20宽基ETF每日净买入', '上证综指收盘'],
      },
      grid: { left: 62, right: 62, top: 44, bottom: 54 },
      tooltip: {
        trigger: 'axis',
        confine: true,
        backgroundColor: 'rgba(15,20,30,0.95)',
        borderColor: 'rgba(255,255,255,0.15)',
        textStyle: { color: '#e2e8f0', fontSize: 12 },
        formatter: (params: unknown) => {
          const arr = params as { dataIndex: number; seriesName: string; value: number | null }[];
          const idx = arr[0]?.dataIndex ?? 0;
          const nb = netBuy[idx];
          const cl = shClose[idx];
          const pct = shPct[idx];
          const nbColor = nb == null ? '#e2e8f0' : nb > 0 ? '#ef4444' : nb < 0 ? '#22c55e' : '#e2e8f0';
          const pctColor = pct == null ? '#94a3b8' : pct > 0 ? '#ef4444' : pct < 0 ? '#22c55e' : '#e2e8f0';
          const pctHtml = pct == null ? '' : ` <span style="color:${pctColor}">(${pct > 0 ? '+' : ''}${pct.toFixed(2)}%)</span>`;
          return [
            `<div style="font-weight:600;margin-bottom:4px">${dates[idx]}</div>`,
            `<div>前20宽基ETF每日净买入：<span style="color:${nbColor}">${fmtYi(nb)}</span></div>`,
            `<div>上证综指收盘：<span style="color:#e2e8f0">${cl == null ? '--' : cl.toFixed(2)}</span>${pctHtml}</div>`,
          ].join('');
        },
      },
      xAxis: {
        type: 'category',
        data: dates,
        axisLabel: { color: '#94a3b8', fontSize: 10 },
        axisLine: { lineStyle: { color: 'rgba(255,255,255,0.15)' } },
        axisTick: { show: false },
      },
      yAxis: [
        {
          type: 'value',
          name: '亿元',
          nameGap: 14,
          nameTextStyle: { color: '#94a3b8', fontSize: 10, align: 'left' },
          axisLabel: { color: '#94a3b8', fontSize: 10 },
          splitLine: { lineStyle: { color: 'rgba(255,255,255,0.06)' } },
        },
        {
          type: 'value',
          name: '点位',
          nameGap: 14,
          nameTextStyle: { color: '#94a3b8', fontSize: 10, align: 'right' },
          axisLabel: { color: '#94a3b8', fontSize: 10 },
          splitLine: { show: false },
          scale: true,
        },
      ],
      dataZoom: [
        { type: 'inside', start: 0, end: 100 },
        {
          type: 'slider',
          height: 16,
          bottom: 8,
          borderColor: 'rgba(255,255,255,0.15)',
          textStyle: { color: '#94a3b8', fontSize: 10 },
        },
      ],
      series: [
        {
          name: '前20宽基ETF每日净买入',
          type: 'bar',
          data: netBuy.map((v) => ({
            value: v,
            itemStyle: { color: v == null ? 'transparent' : v >= 0 ? '#ef4444' : '#22c55e' },
          })),
          itemStyle: { color: '#ef4444' },
          barMaxWidth: 8,
        },
        {
          name: '上证综指收盘',
          type: 'line',
          yAxisIndex: 1,
          data: shClose,
          symbol: 'none',
          connectNulls: true,
          itemStyle: { color: '#f8fafc' },
          lineStyle: { color: '#f8fafc', width: 1.8 },
          z: 10,
        },
      ],
    });
    const onResize = () => chart.resize();
    window.addEventListener('resize', onResize);
    return () => {
      window.removeEventListener('resize', onResize);
      chart.dispose();
    };
  }, [data]);

  return (
    <div className="rounded-lg border border-white/10 bg-black/20 p-3">
      <div className="flex items-center justify-between">
        <div>
          <h3 className="text-sm font-semibold text-foreground">
            成交额前 20 宽基 ETF 每日净买入 × 上证综指收盘
          </h3>
          <p className="mt-0.5 text-[11px] text-tertiary-text">
            {data?.top20?.selection_date
              ? `按 ${data.top20.selection_date} 成交额排名前 20 的宽基 ETF；`
              : '成交额排名前 20 的宽基 ETF；'}
            柱=当日净买入额合计（规模差，亿元），红=净流入/绿=净流出；线=上证综指收盘（右轴）
          </p>
        </div>
        <div className="flex overflow-hidden rounded-md border border-white/10">
          {([['1y', '近一年'], ['3y', '近3年']] as const).map(([v, label]) => (
            <button
              key={v}
              onClick={() => {
                if (v === range) return;
                setLoading(true);
                setErr(null);
                setRange(v);
              }}
              className="px-2.5 py-1 text-xs"
              style={{
                color: range === v ? '#e2e8f0' : '#94a3b8',
                background: range === v ? 'rgba(255,255,255,0.12)' : 'transparent',
              }}
            >
              {label}
            </button>
          ))}
        </div>
      </div>
      {loading && !data ? (
        <div className="flex h-64 items-center justify-center text-secondary-text">
          <Loader2 className="mr-2 h-5 w-5 animate-spin" />
          行情图数据加载中…
        </div>
      ) : err ? (
        <div className="mt-2 rounded-lg border border-red-500/30 bg-red-500/10 px-3 py-2 text-sm text-red-400">
          加载失败：{err}
        </div>
      ) : (
        <div ref={chartRef} style={{ height: 380, marginTop: 4 }} />
      )}
    </div>
  );
};

export default WideBaseFlowChart;

import type React from 'react';
import { Tooltip as AntTooltip } from 'antd';
import { Check, Minus, X } from 'lucide-react';
import type { StockIndicatorSignals } from '../../api/publicFund';

// ── 技术指标信号（个股全量 / 行业仓位 / 港股通列表共用 · 红勾绿叉，悬浮展示 5 项详情） ──

export const TECH_SCORE_TOOLTIP =
  '技术评分 v2（0-100）= 机会分 ×80% + 趋势确认分 ×20% - 过热分 ×10%。'
  + '机会分为 KDJ 多信号机会分（0-100）；趋势确认分为 MACD DIF/DEA>0、RSI(14)>50、OBV>MA20、MA5>MA20 四项条件按 25/25/15/15 归一化到 0-100；'
  + '过热分由 RSI 高位、20 日涨幅、MA20 乖离三者的最大值映射到 0-100。数据不足的指标按 0 分计。';

export type TechnicalScoreParts = {
  trend_score?: number | null;
  opportunity_score?: number | null;
  overheat_score?: number | null;
};

export const TechnicalScorePartsInline: React.FC<{
  parts?: TechnicalScoreParts | null;
  className?: string;
}> = ({ parts, className = '' }) => (
  <div className={`flex flex-wrap items-center gap-x-2 gap-y-0.5 text-[11px] ${className}`}>
    <span className="whitespace-nowrap text-tertiary-text">
      趋势确认 <span className="font-mono font-semibold" style={{ color: '#60a5fa' }}>{parts?.trend_score ?? '--'}</span>
    </span>
    <span className="whitespace-nowrap text-tertiary-text">
      机会 <span className="font-mono font-semibold" style={{ color: '#22c55e' }}>{parts?.opportunity_score ?? '--'}</span>
    </span>
    <span className="whitespace-nowrap text-tertiary-text">
      过热 <span className="font-mono font-semibold" style={{ color: '#f97316' }}>{parts?.overheat_score ?? '--'}</span>
    </span>
  </div>
);

const SCORE_PART_TAG_DEFS = [
  { key: 'trend_score', label: '趋势', color: '96,165,250' },
  { key: 'opportunity_score', label: '机会', color: '34,197,94' },
  { key: 'overheat_score', label: '过热', color: '249,115,22' },
] as const;

export const TechnicalScorePartsTags: React.FC<{
  parts?: TechnicalScoreParts | null;
  className?: string;
}> = ({ parts, className = '' }) => {
  if (SCORE_PART_TAG_DEFS.every((part) => parts?.[part.key] == null)) {
    return <span className="text-tertiary-text">--</span>;
  }
  const items = SCORE_PART_TAG_DEFS
    .map((part) => ({ ...part, value: parts?.[part.key] }))
    .filter((part) => part.value !== 0);
  return (
    <span className={`inline-flex flex-wrap gap-1 ${className}`}>
      {items.map((part) => (
        <span
          key={part.label}
          className="whitespace-nowrap rounded border px-1 text-[10px] leading-4"
          style={{
            color: `rgb(${part.color})`,
            borderColor: `rgba(${part.color},0.35)`,
            background: `rgba(${part.color},0.12)`,
          }}
        >
          {part.label} <span className="font-mono font-semibold">{part.value ?? '--'}</span>
        </span>
      ))}
    </span>
  );
};

export const TechnicalScoreTooltipContent: React.FC<{
  score?: number | null;
  parts?: TechnicalScoreParts | null;
}> = ({ score, parts }) => (
  <div className="w-[228px] space-y-1 text-xs">
    <div className="flex items-center justify-between border-b border-white/10 pb-1">
      <span className="font-medium">评分构成</span>
      <span className="font-mono font-semibold">{score ?? '--'}</span>
    </div>
    <div className="grid grid-cols-[1fr_auto] gap-x-3 gap-y-1">
      <span className="opacity-70">趋势确认（20%）</span>
      <span className="font-mono text-right" style={{ color: '#60a5fa' }}>{parts?.trend_score ?? '--'}</span>
      <span className="opacity-70">机会（80%）</span>
      <span className="font-mono text-right" style={{ color: '#22c55e' }}>{parts?.opportunity_score ?? '--'}</span>
      <span className="opacity-70">过热扣分（10%）</span>
      <span className="font-mono text-right" style={{ color: '#f97316' }}>{parts?.overheat_score ?? '--'}</span>
    </div>
    <div className="border-t border-white/10 pt-1 text-[10px] leading-4 opacity-55">
      技术评分 = 机会 ×80% + 趋势确认 ×20% - 过热 ×10%
    </div>
  </div>
);

export const TechnicalScoreBadge: React.FC<{
  score?: number | null;
  parts?: TechnicalScoreParts | null;
  color: string;
  className?: string;
}> = ({ score, parts, color, className }) => {
  if (score == null) return <span className="text-xs text-tertiary-text">--</span>;
  return (
    <AntTooltip
      title={<TechnicalScoreTooltipContent score={score} parts={parts} />}
      mouseEnterDelay={0.05}
      styles={{ root: { maxWidth: 'none' } }}
    >
      <span
        className={`cursor-help rounded px-1.5 py-0.5 font-mono text-sm font-semibold ${className ?? ''}`}
        style={{ color, background: 'rgba(255,255,255,0.06)' }}
      >
        {score}
      </span>
    </AntTooltip>
  );
};

export const INDICATOR_COLUMN_TITLE = (
  <div className="flex flex-col items-center leading-tight">
    <span className="whitespace-nowrap">技术指标</span>
    <span className="whitespace-nowrap font-mono text-[10px] font-normal text-tertiary-text">
      红✓ 绿✗
    </span>
  </div>
) as React.ReactNode;

export const IndicatorSignalIcons: React.FC<{ signals?: StockIndicatorSignals | null }> = ({ signals }) => {
  const items = signals?.items ?? [];
  if (!items.length) return <span className="text-xs text-tertiary-text">--</span>;

  const renderIcon = (passed: boolean | null | undefined, key: string) => {
    if (passed == null) return <Minus key={key} className="h-3 w-3 text-tertiary-text" />;
    if (passed) return <Check key={key} className="h-3 w-3" style={{ color: '#ef4444' }} strokeWidth={3.2} />;
    return <X key={key} className="h-3 w-3" style={{ color: '#22c55e' }} strokeWidth={3.2} />;
  };

  const detail = (
    <div className="space-y-1 text-xs" style={{ width: 430, maxWidth: 'calc(100vw - 40px)' }}>
      <div className="mb-1 flex items-center justify-between gap-3 border-b border-white/10 pb-1">
        <span className="font-medium">技术指标信号</span>
        {signals?.date && <span className="font-mono opacity-70">{signals.date}</span>}
      </div>
      {items.map((s) => (
        <div
          key={s.key}
          className="grid items-center gap-x-2 whitespace-nowrap"
          style={{ gridTemplateColumns: '12px 40px 1fr auto' }}
        >
          {renderIcon(s.passed, `tip-${s.key}`)}
          <span className="font-medium">{s.label}</span>
          <span className="opacity-60">{s.condition}</span>
          <span className="font-mono text-right">{s.passed == null ? '数据不足' : (s.detail || '--')}</span>
        </div>
      ))}
    </div>
  );

  return (
    <AntTooltip title={detail} mouseEnterDelay={0.05} styles={{ root: { maxWidth: 'none' } }}>
      <span className="inline-flex cursor-help items-center justify-center gap-1" aria-label="5 个技术指标信号">
        {items.map((s) => renderIcon(s.passed, s.key))}
      </span>
    </AntTooltip>
  );
};

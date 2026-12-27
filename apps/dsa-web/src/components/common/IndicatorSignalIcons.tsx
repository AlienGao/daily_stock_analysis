import type React from 'react';
import { Tooltip as AntTooltip } from 'antd';
import { Check, Minus, X } from 'lucide-react';
import type { StockIndicatorSignals } from '../../api/publicFund';

// ── 技术指标信号（个股全量 / 行业仓位 / 港股通列表共用 · 红勾绿叉，悬浮展示 5 项详情） ──

export const TECH_SCORE_TOOLTIP =
  '技术评分（0-100）= MACD DIF/DEA>0 ×25% + RSI(14)>50 ×25% + KDJ 多信号分位评分 ×20% + OBV>MA20 ×15% + MA5>MA20 ×15%；条件满足记 100 分，不满足或数据不足记 0 分';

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

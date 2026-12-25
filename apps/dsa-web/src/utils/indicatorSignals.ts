/** 技术指标信号展示（资金看板宽基指标表与个股全量展开行共用）。 */

// 满足红底 / 不满足绿底 / 数据不足灰底
export const indicatorBg = (passed: boolean | null | undefined): string => {
  if (passed == null) return 'rgba(255,255,255,0.03)';
  return passed ? 'rgba(239,68,68,0.72)' : 'rgba(34,197,94,0.72)';
};

export const indicatorStatusText = (passed: boolean | null | undefined): string => {
  if (passed == null) return '数据不足';
  return passed ? '满足' : '不满足';
};

// 指标数值明细按 " · " 拆行并去掉标签（标签见行条件与 tooltip），便于窄单元格展示
export const indicatorDetailValues = (detail?: string | null): string[] =>
  (detail ?? '')
    .split(' · ')
    .map((s) => s.trim())
    .filter(Boolean)
    .map((s) => {
      const idx = s.lastIndexOf(' ');
      return idx >= 0 ? s.slice(idx + 1) : s;
    });

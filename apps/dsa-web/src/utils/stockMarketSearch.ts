export type StockSearchMarket = 'a' | 'hk';

type StockMarketSearchParams = {
  current: StockSearchMarket;
  query: string;
  aMatches: number | null;
  hkMatches: number | null;
  hkCodes: ReadonlySet<string>;
};

/**
 * 根据搜索结果判断是否需要从 A 股/港股切换到另一市场。
 * 只有查询明确指向另一市场时才返回目标市场；两市场都有匹配时保留当前市场。
 */
export function resolveStockSearchMarket({
  current,
  query,
  aMatches,
  hkMatches,
  hkCodes,
}: StockMarketSearchParams): StockSearchMarket | null {
  const q = query.trim().toLowerCase();
  if (!q || aMatches == null || hkMatches == null) return null;

  const hasHkPrefix = q.startsWith('hk');
  const bare = hasHkPrefix ? q.slice(2) : q;
  const numeric = /^\d+$/.test(bare);
  // 港股代码固定 5 位。A 股 6 位代码也是数字字符串，不能仅凭 A 股模糊命中判断市场。
  const hkExact = numeric && bare.length === 5 && hkCodes.has(bare);
  const aCode = numeric && bare.length === 6;

  let target = current;
  if (hasHkPrefix && hkMatches > 0) target = 'hk';
  else if (hkExact && hkMatches > 0) target = 'hk';
  else if (aCode && aMatches > 0) target = 'a';
  else if (current === 'a' && aMatches > 0) target = 'a';
  else if (current === 'hk' && hkMatches > 0) target = 'hk';
  else if (aMatches > 0) target = 'a';
  else if (hkMatches > 0) target = 'hk';

  return target === current ? null : target;
}

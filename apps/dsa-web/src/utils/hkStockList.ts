import type { HkStockListItem } from '../api/hkMonitor';

export type HkStockSortField = 'latest_price' | 'pct_change' | 'kdj_score';
export type HkStockSortOrder = 'asc' | 'desc' | null;

/** 搜索港股代码 / 名称 / 名称拼音；同时支持 HK00700 与 00700 两种写法。 */
export function filterHkStockItems(items: HkStockListItem[], keyword: string): HkStockListItem[] {
  const q = keyword.trim().toLowerCase();
  if (!q) return items;
  return items.filter((item) => {
    const code = String(item.hk_code ?? '').toLowerCase();
    return (
      code.includes(q)
      || `hk${code}`.includes(q)
      || (item.name ?? '').toLowerCase().includes(q)
      || (item.pinyin_full ?? '').toLowerCase().includes(q)
      || (item.pinyin_abbr ?? '').toLowerCase().includes(q)
    );
  });
}

/** 按数值字段排序，缺失值始终排在末尾；order 为 null 时保持原始顺序。 */
export function sortHkStockItems(
  items: HkStockListItem[],
  field: HkStockSortField,
  order: HkStockSortOrder,
): HkStockListItem[] {
  if (!order) return items;
  return [...items].sort((a, b) => {
    const aValue = a[field];
    const bValue = b[field];
    const aMissing = aValue == null || Number.isNaN(aValue);
    const bMissing = bValue == null || Number.isNaN(bValue);
    if (aMissing && bMissing) return 0;
    if (aMissing) return 1;
    if (bMissing) return -1;
    return order === 'asc' ? aValue - bValue : bValue - aValue;
  });
}

import type { KdjBoard } from '../api/publicFund';

const BOARDS: KdjBoard[] = ['all', 'cyb', 'star'];

export interface RiskSortRow {
  cells: Partial<Record<KdjBoard, { rise: number | null; fall: number | null }>>;
  lossTotal: number;
  segTotal: number;
}

// 亏损时段占比（亏损时段 / 个股总时段）升序；无数据（总时段为 0）排最后
export const compareLossRatio = (a: RiskSortRow, b: RiskSortRow): number => {
  if (a.segTotal === 0 || b.segTotal === 0) {
    if (a.segTotal === b.segTotal) return 0;
    return a.segTotal === 0 ? 1 : -1;
  }
  return a.lossTotal * b.segTotal - b.lossTotal * a.segTotal;
};

// 默认排序：无数据排最后 → 亏损时段占比低者优先 → 三板块当前分段模式收益均值降序（收藏列表与 Top 榜共用）
export const favRowDefaultCmp = (x: RiskSortRow, y: RiskSortRow, mode: 'rise' | 'fall'): number => {
  const ratioCmp = compareLossRatio(x, y);
  if (ratioCmp !== 0) return ratioCmp;
  const avgMode = (r: RiskSortRow) => {
    const vals = BOARDS.map((b) => r.cells[b]?.[mode]).filter((v): v is number => v != null);
    return vals.length ? vals.reduce((a, b) => a + b, 0) / vals.length : -Infinity;
  };
  return avgMode(y) - avgMode(x);
};

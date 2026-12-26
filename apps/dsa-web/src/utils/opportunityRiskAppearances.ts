import type { OpriskRankItem, OpriskRiseRankingsResponse } from '../api/publicFund';

export type OpriskRankAppearance = {
  key: string;
  code: string;
  market: OpriskRankItem['market'];
  name: string | null;
  count: number;
  rank: number;
};

/** 统计全榜（3 板块 × 6 时段）个股出现次数；同次数按最高单窗收益降序，取前五。 */
export function collectOpriskTopAppearances(data: OpriskRiseRankingsResponse | null): OpriskRankAppearance[] {
  if (!data) return [];
  const counts = new Map<string, { item: OpriskRankItem; count: number; maxPct: number }>();
  for (const board of data.boards) {
    for (const win of board.windows) {
      for (const it of win.items) {
        const key = `${it.market}:${it.code}`;
        const cur = counts.get(key);
        if (cur) {
          cur.count += 1;
          if (it.pct > cur.maxPct) cur.maxPct = it.pct;
        } else {
          counts.set(key, { item: it, count: 1, maxPct: it.pct });
        }
      }
    }
  }
  return [...counts.entries()]
    .sort(([, a], [, b]) => b.count - a.count || b.maxPct - a.maxPct || a.item.code.localeCompare(b.item.code))
    .slice(0, 5)
    .map(([key, v], i) => ({
      key,
      code: v.item.code,
      market: v.item.market,
      name: v.item.name ?? null,
      count: v.count,
      rank: i + 1,
    }));
}

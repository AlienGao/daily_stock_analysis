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

export type OpriskRankProfitTop = {
  key: string;
  code: string;
  market: OpriskRankItem['market'];
  name: string | null;
  count: number;
  rank: number;
  avgProfitPct: number;
};

/** 全榜各股「时段内盈利时段占比」的算术平均（剔除 1月/3月 维度）；同均值按上榜次数降序，取前五。 */
export function collectOpriskTopProfitRatios(data: OpriskRiseRankingsResponse | null): OpriskRankProfitTop[] {
  if (!data) return [];
  const stats = new Map<string, {
    item: OpriskRankItem;
    count: number;
    validCount: number;
    sumProfitPct: number;
  }>();
  for (const board of data.boards) {
    for (const win of board.windows) {
      if (win.key === '1m' || win.key === '3m') continue;
      for (const it of win.items) {
        const key = `${it.market}:${it.code}`;
        const cur = stats.get(key);
        const target = cur ?? { item: it, count: 0, validCount: 0, sumProfitPct: 0 };
        target.count += 1;
        if (it.segments.length) {
          const profitSegs = it.segments.filter((s) => s.pct >= 0).length;
          target.sumProfitPct += (profitSegs / it.segments.length) * 100;
          target.validCount += 1;
        }
        if (!cur) stats.set(key, target);
      }
    }
  }
  return [...stats.entries()]
    .filter(([, v]) => v.validCount > 0)
    .sort(([, a], [, b]) => (
      b.sumProfitPct / b.validCount - a.sumProfitPct / a.validCount
      || b.count - a.count
      || a.item.code.localeCompare(b.item.code)
    ))
    .slice(0, 5)
    .map(([key, v], i) => ({
      key,
      code: v.item.code,
      market: v.item.market,
      name: v.item.name ?? null,
      count: v.count,
      rank: i + 1,
      avgProfitPct: v.sumProfitPct / v.validCount,
    }));
}

import type { OpriskRankBoard, OpriskRankItem, OpriskRiseRankingsResponse } from '../api/publicFund';

export type OpriskRankMode = 'return' | 'win_rate';

/** 页面按收益/按胜率切换时，把各板块时段榜单替换为对应榜单成员。 */
export function opriskRankViewData(
  data: OpriskRiseRankingsResponse | null,
  mode: OpriskRankMode,
): OpriskRiseRankingsResponse | null {
  if (!data || mode === 'return') return data;
  return {
    ...data,
    boards: data.boards.map((board) => ({
      ...board,
      windows: board.windows.map((win) => ({ ...win, items: win.win_rate_items ?? [] })),
    })),
  };
}

export type OpriskRankAppearance = {
  key: string;
  code: string;
  market: OpriskRankItem['market'];
  name: string | null;
  count: number;
  rank: number;
};

/** 统计全榜（3 板块 × 6 时段）个股出现次数；同次数按平均累计收益、平均盈利时段占比的百分位综合分降序，取前五。 */
export function collectOpriskTopAppearances(data: OpriskRiseRankingsResponse | null): OpriskRankAppearance[] {
  if (!data) return [];
  const counts = new Map<string, {
    item: OpriskRankItem;
    count: number;
    sumPct: number;
    sumWinRate: number;
  }>();
  for (const board of data.boards) {
    for (const win of board.windows) {
      for (const it of win.items) {
        const key = `${it.market}:${it.code}`;
        const cur = counts.get(key);
        if (cur) {
          cur.count += 1;
          cur.sumPct += it.pct;
          cur.sumWinRate += it.win_rate;
        } else {
          counts.set(key, { item: it, count: 1, sumPct: it.pct, sumWinRate: it.win_rate });
        }
      }
    }
  }
  const rows = [...counts.entries()].map(([key, v]) => ({
    key,
    item: v.item,
    count: v.count,
    avgPct: v.sumPct / v.count,
    avgWinRate: v.sumWinRate / v.count,
  }));
  const percentile = (values: number[], value: number) => {
    if (values.length <= 1) return 0;
    const below = values.filter((x) => x < value).length;
    const equal = values.filter((x) => x === value).length;
    return (below + Math.max(0, equal - 1) / 2) / (values.length - 1);
  };
  const pctValues = rows.map((r) => r.avgPct);
  const winRateValues = rows.map((r) => r.avgWinRate);
  const scoreByKey = new Map(rows.map((r) => [
    r.key,
    percentile(pctValues, r.avgPct) + percentile(winRateValues, r.avgWinRate),
  ]));
  return rows
    .sort((a, b) => (
      b.count - a.count
      || (scoreByKey.get(b.key) ?? 0) - (scoreByKey.get(a.key) ?? 0)
      || b.avgPct - a.avgPct
      || b.avgWinRate - a.avgWinRate
      || a.item.code.localeCompare(b.item.code)
    ))
    .slice(0, 5)
    .map((r, i) => ({
      key: r.key,
      code: r.item.code,
      market: r.item.market,
      name: r.item.name ?? null,
      count: r.count,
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

export type OpriskRankProfitPick = OpriskRankProfitTop & { score: number };

/** 在给定 TOP5 榜单中取当前评分最高的一只；同分按代码升序。 */
export function pickHighestScoredProfitTop(
  top: OpriskRankProfitTop[],
  scoreByKey: ReadonlyMap<string, number>,
): OpriskRankProfitPick | null {
  const scored: OpriskRankProfitPick[] = [];
  for (const item of top) {
    const score = scoreByKey.get(item.key);
    if (score == null || !Number.isFinite(score)) continue;
    scored.push({ ...item, score });
  }
  scored.sort((a, b) => (
    b.score - a.score
    || a.code.localeCompare(b.code)
    || a.market.localeCompare(b.market)
  ));
  return scored[0] ?? null;
}

/** 全榜或指定板块各股「时段内盈利时段占比」的算术平均（剔除 1月/3月/1年 维度）；同均值按平均累计收益降序，取前五。 */
export function collectOpriskTopProfitRatios(
  data: OpriskRiseRankingsResponse | null,
  boardFilter?: OpriskRankBoard['board'],
): OpriskRankProfitTop[] {
  if (!data) return [];
  const stats = new Map<string, {
    item: OpriskRankItem;
    count: number;
    validCount: number;
    sumProfitPct: number;
    sumPct: number;
  }>();
  for (const board of data.boards) {
    if (boardFilter && board.board !== boardFilter) continue;
    for (const win of board.windows) {
      if (win.key === '1m' || win.key === '3m' || win.key === '1y') continue;
      for (const it of win.items) {
        const key = `${it.market}:${it.code}`;
        const cur = stats.get(key);
        const target = cur ?? { item: it, count: 0, validCount: 0, sumProfitPct: 0, sumPct: 0 };
        target.count += 1;
        target.sumPct += it.pct;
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
      || b.sumPct / b.count - a.sumPct / a.count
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

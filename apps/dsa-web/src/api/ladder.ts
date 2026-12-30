import type { SectorLeader, SectorRotationDay } from './sectorPhase';

export interface LadderHistoryItem {
  day: string;
  limits: number | null;
  broken: number | null;
  seal: number | null;
  promotion: number | null;
  wins: number | null;
  sample: number | null;
  first: number | null;
  repeat: number | null;
  third: number | null;
  height: number | null;
  caps: Record<string, number>;
}

export interface LadderResponse {
  as_of: string | null;
  active_day: string | null;
  leaders_day: string | null;
  days: number;
  industries: string[];
  heat_industries: string[];
  rotation: SectorRotationDay[];
  history: LadderHistoryItem[];
  leaders: Record<string, SectorLeader>;
  source: string;
}

export async function fetchLadder(day?: string): Promise<LadderResponse> {
  const qs = day ? `?day=${encodeURIComponent(day)}` : '';
  const resp = await fetch(`/api/v1/sector-phase/ladder${qs}`);
  if (!resp.ok) throw new Error(`涨停梯队数据加载失败 (${resp.status})`);
  return resp.json();
}

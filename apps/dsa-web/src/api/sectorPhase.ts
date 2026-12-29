export type SectorStage = '启动期' | '持续走强' | '高潮期' | '退潮期' | '观察中' | '资料不足';

export interface SectorPriceItem {
  name: string;
  amt: number;
  share: number;
  base: number | null;
  relative: number | null;
  pct: number | null;
  excess: number | null;
  change: number | null;
  shift5: number | null;
  excess3: number | null;
  phase: SectorStage;
  reason: string;
}

export interface SectorHeatItem {
  name: string;
  n: number;
  repeat: number;
  share: number;
  path: number[];
  phase: SectorStage | '未上榜';
  reason: string;
}

export interface SectorRotationDay {
  day: string;
  pool_total: number;
  pool_complete: boolean;
  sectors: Record<string, SectorPriceItem>;
  heat: Record<string, SectorHeatItem>;
}

export interface SectorLeader {
  code: string;
  name: string;
  sector: string;
  sub_sector?: string;
  boards: number;
  first: string | null;
  last: string | null;
  openings: number;
  float_value: number | null;
  seal_amount: number | null;
  amount?: number | null;
  pct_chg: number | null;
  turn?: number | null;
  related: boolean;
}

export interface SectorPhasesResponse {
  as_of: string | null;
  days: number;
  industries: string[];
  heat_industries?: string[];
  rotation: SectorRotationDay[];
  leaders: Record<string, SectorLeader>;
  source?: string;
}

export async function fetchSectorPhases(): Promise<SectorPhasesResponse> {
  const resp = await fetch('/api/v1/sector-phase/sector-phases');
  if (!resp.ok) throw new Error(`行业阶段数据加载失败 (${resp.status})`);
  return resp.json();
}

import apiClient from './index';

export interface NbsIndustryRow {
  name: string;
  status: string;
  revenue: number | null;
  revenueGrowth: number | null;
  profit: number | null;
  profitGrowth: number | null;
}

export interface NbsIndustryRelease {
  period: string;
  published: string;
  available: string;
  fetched: string;
  revision: boolean;
  url: string;
  profitGrowth: number | null;
  days: number | null;
  daysChange: number | null;
  inventory: number | null;
  inventoryChange: number | null;
  breadth: number | null;
  median: number | null;
  count: number;
  valid: number;
  positive: number;
  zero: number;
  negative: number;
  turn: number;
  loss: number;
  industries: NbsIndustryRow[];
}

export interface NbsFaiRelease {
  period: string;
  published: string;
  available: string;
  fetched: string;
  revision: boolean;
  url: string;
  all: number | null;
  nonstate: number | null;
  infra: number | null;
  equipment: number | null;
  construction: number | null;
  electronics: number | null;
  info: number | null;
  internet: number | null;
  power: number | null;
  utilities: number | null;
  scope: string | null;
}

export interface NbsDisclosure {
  period: string;
  published: string;
  available: string;
  fetched: string;
  revision: boolean;
  url: string;
  group?: string;
}

export interface NbsGroup<T> {
  releases: T[];
  disclosures: NbsDisclosure[];
}

export interface MacroOverview {
  source: string;
  as_of: string;
  latest_observation_date: string;
  observation_dates: string[];
  span: 'all' | 'year' | 'quarter';
  latest_period: string | null;
  industry: NbsGroup<NbsIndustryRelease>;
  fai: NbsGroup<NbsFaiRelease>;
}

export async function fetchMacroOverview(
  asOf?: string | null,
  span: 'all' | 'year' | 'quarter' = 'all',
): Promise<MacroOverview> {
  const params: Record<string, string> = { span };
  if (asOf) params.as_of = asOf;
  const resp = await apiClient.get<MacroOverview>('/api/v1/nbs-industry/overview', { params });
  return resp.data;
}

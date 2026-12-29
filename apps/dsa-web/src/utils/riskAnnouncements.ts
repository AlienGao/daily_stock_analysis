import type { RiskAnnouncementItem } from '../api/publicFund';

export type PrioritizedRiskAnnouncements = {
  items: RiskAnnouncementItem[];
  matchedCount: number;
};

/**
 * 将命中指定风险标签的公告稳定置顶，两组内部均保持后端返回的日期倒序。
 * 未指定标签时原样返回；没有任何命中时也保持原顺序。
 */
export function prioritizeRiskAnnouncements(
  items: RiskAnnouncementItem[],
  focusTag?: string | null,
): PrioritizedRiskAnnouncements {
  const tag = (focusTag ?? '').trim();
  if (!tag) return { items, matchedCount: 0 };
  const matched: RiskAnnouncementItem[] = [];
  const others: RiskAnnouncementItem[] = [];
  for (const item of items) {
    if (item.tags?.includes(tag)) matched.push(item);
    else others.push(item);
  }
  return { items: [...matched, ...others], matchedCount: matched.length };
}

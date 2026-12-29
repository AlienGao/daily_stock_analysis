import { describe, expect, it } from 'vitest';
import type { RiskAnnouncementItem } from '../../api/publicFund';
import { prioritizeRiskAnnouncements } from '../riskAnnouncements';

const item = (annDate: string, tags: string[]): RiskAnnouncementItem => ({
  ann_date: annDate,
  title: `${annDate} 公告`,
  tags,
});

describe('prioritizeRiskAnnouncements', () => {
  it('将命中标签的公告稳定置顶，组内保持日期倒序', () => {
    const items = [
      item('2026-10-14', ['financial']),
      item('2024-05-01', ['investigation']),
      item('2023-03-01', ['financial', 'investigation']),
      item('2021-12-09', ['investigation']),
    ];

    const result = prioritizeRiskAnnouncements(items, 'investigation');

    expect(result.matchedCount).toBe(3);
    expect(result.items.map((it) => it.ann_date)).toEqual([
      '2024-05-01',
      '2023-03-01',
      '2021-12-09',
      '2026-10-14',
    ]);
    // 原数组不被修改
    expect(items[0].ann_date).toBe('2026-10-14');
  });

  it('未指定标签时保持原顺序', () => {
    const items = [item('2026-10-14', ['financial']), item('2021-12-09', ['investigation'])];

    expect(prioritizeRiskAnnouncements(items, null)).toEqual({ items, matchedCount: 0 });
    expect(prioritizeRiskAnnouncements(items, '')).toEqual({ items, matchedCount: 0 });
  });

  it('无命中时不改变顺序', () => {
    const items = [item('2026-10-14', ['financial']), item('2021-12-09', ['investigation'])];

    const result = prioritizeRiskAnnouncements(items, 'delisting');

    expect(result.matchedCount).toBe(0);
    expect(result.items.map((it) => it.ann_date)).toEqual(['2026-10-14', '2021-12-09']);
  });
});

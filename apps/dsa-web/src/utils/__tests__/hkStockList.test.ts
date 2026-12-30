import { describe, expect, it } from 'vitest';
import type { HkStockListItem } from '../../api/hkMonitor';
import { filterHkStockItems, sortHkStockItems } from '../hkStockList';

const stock = (
  hkCode: string,
  name: string,
  values: Partial<Pick<HkStockListItem, 'latest_price' | 'pct_change' | 'kdj_score' | 'pinyin_abbr' | 'pinyin_full'>> = {},
): HkStockListItem => ({
  hk_code: hkCode,
  name,
  ...values,
});

describe('港股全量筛选', () => {
  const items = [
    stock('00700', '腾讯控股', { pinyin_abbr: 'txkg', pinyin_full: 'tengxunkonggu' }),
    stock('09988', '阿里巴巴-W', { pinyin_abbr: 'albb', pinyin_full: 'alibaba' }),
    stock('00005', '汇丰控股'),
  ];

  it('支持港股代码、HK 前缀、名称和拼音搜索', () => {
    expect(filterHkStockItems(items, '00700').map(i => i.hk_code)).toEqual(['00700']);
    expect(filterHkStockItems(items, 'HK00700').map(i => i.hk_code)).toEqual(['00700']);
    expect(filterHkStockItems(items, '腾讯').map(i => i.hk_code)).toEqual(['00700']);
    expect(filterHkStockItems(items, 'txkg').map(i => i.hk_code)).toEqual(['00700']);
    expect(filterHkStockItems(items, 'alibaba').map(i => i.hk_code)).toEqual(['09988']);
    expect(filterHkStockItems(items, ' ')).toHaveLength(3);
  });
});

describe('港股全量排序', () => {
  const items = [
    stock('00001', 'A', { kdj_score: 70, pct_change: 1.2, latest_price: 10 }),
    stock('00002', 'B', { kdj_score: null, pct_change: null, latest_price: null }),
    stock('00003', 'C', { kdj_score: 40, pct_change: -3.5, latest_price: 20 }),
    stock('00004', 'D', { kdj_score: 55, pct_change: 4.8, latest_price: 5 }),
  ];

  it('支持按涨跌幅、价格和评分排序，缺失值始终排最后', () => {
    expect(sortHkStockItems(items, 'pct_change', 'desc').map(i => i.hk_code))
      .toEqual(['00004', '00001', '00003', '00002']);
    expect(sortHkStockItems(items, 'pct_change', 'asc').map(i => i.hk_code))
      .toEqual(['00003', '00001', '00004', '00002']);
    expect(sortHkStockItems(items, 'kdj_score', 'desc').map(i => i.hk_code))
      .toEqual(['00001', '00004', '00003', '00002']);
    expect(sortHkStockItems(items, 'latest_price', 'asc').map(i => i.hk_code))
      .toEqual(['00004', '00001', '00003', '00002']);
  });

  it('order 为 null 时保持原始顺序', () => {
    expect(sortHkStockItems(items, 'kdj_score', null)).toBe(items);
  });
});

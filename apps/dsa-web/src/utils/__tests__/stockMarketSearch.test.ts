import { describe, expect, it } from 'vitest';
import { resolveStockSearchMarket } from '../stockMarketSearch';

const hkCodes = new Set(['00700', '09988', '02318']);

describe('个股全量搜索自动切换市场', () => {
  it('A 股页搜索港股 5 位代码/名称/拼音时切换到港股', () => {
    expect(resolveStockSearchMarket({
      current: 'a', query: '00700', aMatches: 2, hkMatches: 1, hkCodes,
    })).toBe('hk');
    expect(resolveStockSearchMarket({
      current: 'a', query: '腾讯', aMatches: 0, hkMatches: 1, hkCodes,
    })).toBe('hk');
    expect(resolveStockSearchMarket({
      current: 'a', query: 'txkg', aMatches: 0, hkMatches: 1, hkCodes,
    })).toBe('hk');
    expect(resolveStockSearchMarket({
      current: 'a', query: 'HK00700', aMatches: 0, hkMatches: 1, hkCodes,
    })).toBe('hk');
  });

  it('港股页搜索 A 股 6 位代码/名称/拼音时切换到 A 股', () => {
    expect(resolveStockSearchMarket({
      current: 'hk', query: '600519', aMatches: 1, hkMatches: 0, hkCodes,
    })).toBe('a');
    expect(resolveStockSearchMarket({
      current: 'hk', query: '贵州茅台', aMatches: 1, hkMatches: 0, hkCodes,
    })).toBe('a');
    expect(resolveStockSearchMarket({
      current: 'hk', query: 'GZMT', aMatches: 1, hkMatches: 0, hkCodes,
    })).toBe('a');
  });

  it('两市场同时命中同名股票时保留当前市场', () => {
    expect(resolveStockSearchMarket({
      current: 'a', query: '中国平安', aMatches: 1, hkMatches: 1, hkCodes,
    })).toBeNull();
    expect(resolveStockSearchMarket({
      current: 'hk', query: '中国平安', aMatches: 1, hkMatches: 1, hkCodes,
    })).toBeNull();
  });

  it('模糊短数字不因 6 位 A 股代码部分命中而误切到港股，A 股代码则优先 A 股', () => {
    expect(resolveStockSearchMarket({
      current: 'a', query: '0700', aMatches: 2, hkMatches: 1, hkCodes,
    })).toBeNull();
    expect(resolveStockSearchMarket({
      current: 'hk', query: '600519', aMatches: 1, hkMatches: 0, hkCodes,
    })).toBe('a');
  });

  it('数据未就绪或两边都无结果时不切换', () => {
    expect(resolveStockSearchMarket({
      current: 'a', query: '00700', aMatches: null, hkMatches: 1, hkCodes,
    })).toBeNull();
    expect(resolveStockSearchMarket({
      current: 'a', query: '不存在', aMatches: 0, hkMatches: 0, hkCodes,
    })).toBeNull();
    expect(resolveStockSearchMarket({
      current: 'a', query: '', aMatches: 1, hkMatches: 1, hkCodes,
    })).toBeNull();
  });
});

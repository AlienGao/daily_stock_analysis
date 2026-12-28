import { describe, expect, it } from 'vitest';
import { matchesPinyinKeyword, pinyinKeys } from '../pinyinSearch';

describe('pinyinSearch', () => {
  it('生成名称的拼音首字母和全拼', () => {
    expect(pinyinKeys('贵州茅台')).toEqual(['gzmt', 'guizhoumaotai']);
  });

  it('支持名称、拼音首字母和拼音全拼匹配', () => {
    expect(matchesPinyinKeyword('茅台', '贵州茅台')).toBe(true);
    expect(matchesPinyinKeyword('gzmt', '贵州茅台')).toBe(true);
    expect(matchesPinyinKeyword('maotai', '贵州茅台')).toBe(true);
    expect(matchesPinyinKeyword('txkg', '腾讯控股')).toBe(true);
    expect(matchesPinyinKeyword('xyz', '贵州茅台')).toBe(false);
  });
});

import { describe, expect, it } from 'vitest';
import { isDelistedSwMemberName } from '../swMemberDelisting';

describe('isDelistedSwMemberName', () => {
  it('识别退市标记和以退结尾的名称', () => {
    expect(isDelistedSwMemberName('退市鹏博(退市)')).toBe(true);
    expect(isDelistedSwMemberName('ST中侨(退市)')).toBe(true);
    expect(isDelistedSwMemberName('国华退')).toBe(true);
  });

  it('保留正常股票及普通 ST 股票', () => {
    expect(isDelistedSwMemberName('贵州茅台')).toBe(false);
    expect(isDelistedSwMemberName('*ST赛为')).toBe(false);
    expect(isDelistedSwMemberName(null)).toBe(false);
    expect(isDelistedSwMemberName('')).toBe(false);
  });
});

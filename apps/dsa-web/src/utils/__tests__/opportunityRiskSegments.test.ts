import { describe, expect, it } from 'vitest';
import { causalScoreDeclineDays, findScoreDeclineSegments } from '../opportunityRiskSegments';

describe('findScoreDeclineSegments', () => {
  it('连续未上升第 3 日才满足条件，连降延续时合并为一段', () => {
    expect(findScoreDeclineSegments([80, 70, 60, 50, 40, 50])).toEqual([
      { a: 3, b: 4 },
    ]);
  });

  it('恰好连续未上升 3 日时只标记第 3 日，不把整段下跌都算进来', () => {
    expect(findScoreDeclineSegments([80, 70, 60, 50])).toEqual([
      { a: 3, b: 3 },
    ]);
  });

  it('持平也计入下降日期', () => {
    expect(findScoreDeclineSegments([80, 80, 70, 60])).toEqual([
      { a: 3, b: 3 },
    ]);
  });

  it('缺失评分会打断连续下降，不会当成 0', () => {
    expect(findScoreDeclineSegments([90, 80, null, 60, 50, 40])).toEqual([]);
    expect(findScoreDeclineSegments([90, 80, 70, null, 60, 50, 40])).toEqual([]);
  });

  it('支持多段和自定义连续天数', () => {
    expect(findScoreDeclineSegments([80, 70, 60, 50, 60, 50, 40, 30, 40], 2)).toEqual([
      { a: 2, b: 3 },
      { a: 6, b: 7 },
    ]);
  });

  it('非法参数返回空', () => {
    expect(findScoreDeclineSegments([80, 70, 60, 50], 0)).toEqual([]);
    expect(findScoreDeclineSegments([80, 70, 60, 50], 2.5)).toEqual([]);
    expect(findScoreDeclineSegments([])).toEqual([]);
  });
});

describe('causalScoreDeclineDays 分档规则', () => {
  it('低于80分需连降3日，低于50分只需1日，80分及以上不触发', () => {
    expect(causalScoreDeclineDays(19.99)).toBe(1);
    expect(causalScoreDeclineDays(0)).toBe(1);
    expect(causalScoreDeclineDays(79.99)).toBe(3);
    expect(causalScoreDeclineDays(80)).toBeNull();
    expect(causalScoreDeclineDays(90)).toBeNull();
    expect(causalScoreDeclineDays(50)).toBe(3);
    expect(causalScoreDeclineDays(49.99)).toBe(1);
    expect(causalScoreDeclineDays(10)).toBe(1);
    expect(causalScoreDeclineDays(Number.NaN)).toBeNull();
  });

  it('按当日评分档位决定连降天数', () => {
    // 低于50分：下降当日即可确认
    expect(findScoreDeclineSegments([40, 39, 38], causalScoreDeclineDays)).toEqual([
      { a: 1, b: 2 },
    ]);
    // 50分仍属于3日档（严格小于50才进入1日档）
    expect(findScoreDeclineSegments([53, 52, 51, 50], causalScoreDeclineDays)).toEqual([
      { a: 3, b: 3 },
    ]);
    // 80分及以上不触发；跌破80分后才按3日档判断
    expect(findScoreDeclineSegments([95, 90, 85, 82], causalScoreDeclineDays)).toEqual([]);
    expect(findScoreDeclineSegments([95, 90, 85, 79], causalScoreDeclineDays)).toEqual([
      { a: 3, b: 3 },
    ]);
    // 低于20分不被排除，仍按低于50分的1日档处理
    expect(findScoreDeclineSegments(
      [15, 14, 13],
      causalScoreDeclineDays,
      { riskValues: [1, 2, 3] },
    )).toEqual([{ a: 1, b: 2 }]);
  });

  it('因果口径下持平也计入下降日期', () => {
    // 低于50分的1日档：当天评分持平也满足“没有上升”
    expect(findScoreDeclineSegments([49, 49], causalScoreDeclineDays)).toEqual([
      { a: 1, b: 1 },
    ]);
    // 低于80分的3日档：连续4天持平，第4天满足3次“未上升”
    expect(findScoreDeclineSegments([60, 60, 60, 60], causalScoreDeclineDays)).toEqual([
      { a: 3, b: 3 },
    ]);
    // 80分及以上即使连续未上升也不触发
    expect(findScoreDeclineSegments([85, 85, 84, 83], causalScoreDeclineDays)).toEqual([]);
  });

  it('可选风险值同步上升：每个下降日风险值都须严格高于前一日', () => {
    // 评分连续持平计入下降日；风险值同步上升时可触发
    expect(findScoreDeclineSegments(
      [60, 60, 60, 60],
      causalScoreDeclineDays,
      { riskValues: [1, 2, 3, 4] },
    )).toEqual([{ a: 3, b: 3 }]);
    // 中途风险值持平不算上升，连降被打断
    expect(findScoreDeclineSegments(
      [60, 60, 60, 60],
      causalScoreDeclineDays,
      { riskValues: [1, 2, 2, 4] },
    )).toEqual([]);
    // 低于50分的1日档：风险值必须上升
    expect(findScoreDeclineSegments(
      [49, 49],
      causalScoreDeclineDays,
      { riskValues: [1, 2] },
    )).toEqual([{ a: 1, b: 1 }]);
    expect(findScoreDeclineSegments(
      [49, 49],
      causalScoreDeclineDays,
      { riskValues: [1, 1] },
    )).toEqual([]);
    // 风险值缺失同样不满足
    expect(findScoreDeclineSegments(
      [49, 49],
      causalScoreDeclineDays,
      { riskValues: [1, null] },
    )).toEqual([]);
  });
});

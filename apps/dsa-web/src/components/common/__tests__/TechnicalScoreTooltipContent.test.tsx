import { render } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import {
  TECH_SCORE_TOOLTIP,
  TechnicalScorePartsTags,
  TechnicalScoreTooltipContent,
} from '../IndicatorSignalIcons';

describe('TechnicalScoreTooltipContent', () => {
  it('展示 v2 评分公式与机会/趋势/过热三分项', () => {
    const { container } = render(
      <TechnicalScoreTooltipContent
        score={74}
        parts={{ trend_score: 62, opportunity_score: 75, overheat_score: 12 }}
      />,
    );
    const text = container.textContent ?? '';
    expect(text).toContain('趋势确认（20%）62');
    expect(text).toContain('机会（80%）75');
    expect(text).toContain('过热扣分（10%）12');
    expect(text).toContain('技术评分 = 机会 ×80% + 趋势确认 ×20% - 过热 ×10%');
    expect(TECH_SCORE_TOOLTIP).toContain('80%');
    expect(TECH_SCORE_TOOLTIP).toContain('过热分');
  });
});

describe('TechnicalScorePartsTags', () => {
  it('只渲染非零评分标签', () => {
    const { container } = render(
      <TechnicalScorePartsTags
        parts={{ trend_score: 0, opportunity_score: 88, overheat_score: 12 }}
      />,
    );
    expect(container.textContent).toContain('机会 88');
    expect(container.textContent).toContain('过热 12');
    expect(container.textContent).not.toContain('趋势');
  });

  it('三项均为 0 时不渲染标签', () => {
    const { container } = render(
      <TechnicalScorePartsTags parts={{ trend_score: 0, opportunity_score: 0, overheat_score: 0 }} />,
    );
    expect(container.textContent).toBe('');
  });

  it('三项均缺失时显示占位符', () => {
    const { container } = render(<TechnicalScorePartsTags parts={{}} />);
    expect(container.textContent).toBe('--');
  });
});

import type React from 'react';
import { useState } from 'react';
import { Segmented } from 'antd';
import { AppPage } from '../components/common';
import { SectorPhasePanel } from '../components/charts/SectorPhasePanel';
import { LadderPanel } from '../components/charts/LadderPanel';

type ShortTermTab = 'ladder' | 'sectors';

const ShortTermPage: React.FC = () => {
  const [tab, setTab] = useState<ShortTermTab>('sectors');
  const [ladderSector, setLadderSector] = useState<string>('');

  return (
    <AppPage className="max-w-none px-3 pb-6 md:px-4">
      <div className="mb-3 flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold">短线</h1>
          <p className="mt-1 text-xs text-tertiary-text">
            申万一级成交阶段 + 申万二级涨停热度 · Tushare 本地落库，每日自动更新
          </p>
        </div>
        <Segmented<ShortTermTab>
          value={tab}
          onChange={setTab}
          options={[
            { label: '行业阶段', value: 'sectors' },
            { label: '涨停梯队', value: 'ladder' },
          ]}
        />
      </div>
      {tab === 'ladder' ? (
        <LadderPanel sectorFilter={ladderSector} />
      ) : (
        <SectorPhasePanel
          onJumpToLadder={(sector) => {
            setLadderSector(sector);
            setTab('ladder');
          }}
        />
      )}
    </AppPage>
  );
};

export default ShortTermPage;

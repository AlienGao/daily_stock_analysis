# 公募基金全量页晨间快照

“基金全量”页面的首次打开开销主要来自三件事：同步补最新净值、对全量基金计算区间涨跌幅、计算收益漂移和持仓偏移。该页面现在优先读取数据库快照，日常更新与计算放入晨间脚本，不再依赖首次页面请求。

## 每日执行

```bash
# 推荐在基金净值已发布后的上午执行（前台）
.venv/bin/python scripts/update_public_fund_snapshot.py

# 后台执行，日志追加到文件
mkdir -p logs
nohup .venv/bin/python scripts/update_public_fund_snapshot.py >> logs/public_fund_snapshot.log 2>&1 &

# 只基于已有数据库重算并写入快照，不执行上游回填步骤
.venv/bin/python scripts/update_public_fund_snapshot.py --skip-input-updates
```

脚本按顺序执行：

1. 更新 `public_fund` 基金基础信息；
2. 拉取缺失的公募基金持仓报告期（`--if-missing`）；
3. 回填最近 10 个自然日净值（`--recent-days 10`）；
4. 计算净值区间涨跌幅、近一年收益漂移次数和综合评分；
5. 计算持仓估算收益与持仓偏移散点；
6. 写入 `public_fund_snapshot`。

市场日线等其它数据仍由现有盘后数据更新链负责；本文脚本专门补齐基金数据和页面预计算。

## 页面读取方式

以下接口优先读取 `public_fund_snapshot` 中最新日期的快照：

- `GET /api/v1/public-fund/nav-overview`
- `GET /api/v1/public-fund/nav-deviation`
- `GET /api/v1/public-fund/nav-deviation-scatter`

页面仍按原参数进行排序、搜索和分页，但不再在首次打开时向上游补数或重算全量净值。快照不存在或不可读时才回退到原有同步计算，避免旧环境首次升级时页面不可用；正常运行晨间脚本后走快照路径。

快照按 `snapshot_type` + `as_of_date` 唯一，保存：
- `nav_overview`：全部基金净值、区间收益、漂移次数、综合评分；
- `nav_deviation`：持仓偏移记录、汇总指标和报告期。

每类保留最近 7 个净值日，避免快照 JSON 无限增长。

## 退出码

- `0`：输入更新和快照写入均成功；
- `2`：快照已写入，但至少一个输入更新步骤失败（详情看日志，页面仍能展示新快照）；
- `1`：快照计算或写入失败，页面继续展示上一份快照。

脚本计算完成后才替换快照；计算期间 API 继续读取上一份快照，不会让首次打开的页面等待计算。

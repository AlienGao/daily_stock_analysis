import json, urllib.request, os, sys, numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sqlalchemy import text
from src.storage import DatabaseManager

api = json.load(urllib.request.urlopen('http://127.0.0.1:8000/api/v1/market/index-risk-curve', timeout=300))
pts = {p['date']: p for p in api['points']}
cal = set(pts)
anchors = {'2025-05-09':81.7,'2025-05-19':76.4,'2026-12-16':90.58,'2026-12-18':83.9,'2026-12-21':86.65}
ref26 = json.load(open('/tmp/ref_red_img4.json'))
ref25 = json.load(open('/tmp/ref_red_2025.json'))

db = DatabaseManager()
with db.get_session() as s:
    c = s.connection()
    mdf = pd.read_sql(text("""
        SELECT code, date, close FROM stock_daily
        WHERE code NOT LIKE 'HK%' AND code NOT LIKE '%.HK' AND date >= '2023-06-01'
        ORDER BY code, date
    """), c, parse_dates=['date'])
    sdf = pd.read_sql(text("""
        SELECT code, date, close FROM stock_daily
        WHERE code NOT LIKE 'HK%' AND code NOT LIKE '%.HK' AND date >= '2023-01-01'
        ORDER BY code, date
    """), c, parse_dates=['date'])
    adj = pd.read_sql(text("SELECT code, trade_date, adj_factor FROM stock_adj_factor WHERE trade_date >= '2023-01-01'"), c, parse_dates=['trade_date'])
    s.commit()

def gold_curve(df):
    g = df.groupby('code', sort=False)
    e12 = g['close'].transform(lambda x: x.ewm(span=12, adjust=False).mean())
    e26 = g['close'].transform(lambda x: x.ewm(span=26, adjust=False).mean())
    dif = e12 - e26
    dea = dif.groupby(df['code'], sort=False).transform(lambda x: x.ewm(span=9, adjust=False).mean())
    t = df.assign(gold=(dif > dea).astype('int8'))
    return t.groupby('date')['gold'].mean() * 100

def out_curve(df, idx_r):
    t = df.dropna(subset=['adj_factor']).copy()
    t['close'] = t['close'].astype(float) * t['adj_factor'].astype(float)
    g = t.groupby('code', sort=False)
    t = t.assign(stock_r=g['close'].transform(lambda x: x.pct_change(20)*100)).dropna(subset=['stock_r'])
    ir = t['date'].map(idx_r); ok = ir.notna(); do = t['date'][ok]
    cnt = do.value_counts()
    r = (t['stock_r'] > ir)[ok].groupby(do).mean()*100
    return r[cnt >= 1000]

idx = pd.read_sql(text("SELECT trade_date, close FROM index_daily WHERE ts_code='000001.SH' AND trade_date >= '20221201' ORDER BY trade_date"), db.get_session().connection(), parse_dates=['trade_date'])
idx_s = pd.Series(idx['close'].astype(float).values, index=idx['trade_date'].dt.strftime('%Y-%m-%d').values)
idx_r = (idx_s / idx_s.shift(20) - 1) * 100

mdf['date'] = mdf['date'].dt.strftime('%Y-%m-%d'); mdf = mdf[mdf['date'].isin(cal)]
sdf['date'] = sdf['date'].dt.strftime('%Y-%m-%d'); sdf = sdf[sdf['date'].isin(cal)]
adj['date'] = adj['trade_date'].dt.strftime('%Y-%m-%d')
sdf = sdf.merge(adj[['code','date','adj_factor']], on=['code','date'], how='left')
sdf['adj_factor'] = sdf['adj_factor'].fillna(1.0)

res = {}
for name, mf, sf in [('含北交所', mdf, sdf), ('剔除北交所', mdf[~mdf['code'].str.startswith('92')], sdf[~sdf['code'].str.startswith('92')])]:
    gp = gold_curve(mf)
    op = out_curve(sf, idx_r)
    am = np.mean([abs(anchors[d] - gp.get(d, np.nan)) for d in anchors])
    ds26 = [d for d in ref26 if d in gp]; r26 = np.array([ref26[d] for d in ds26]); g26 = np.array([gp[d] for d in ds26])
    ds25 = [d for d in ref25 if d in gp]; r25 = np.array([ref25[d] for d in ds25]); g25 = np.array([gp[d] for d in ds25])
    res[name] = (gp, op)
    print(f'=== {name} ===')
    print('  样本(最新日): red=', mf[mf['date']==api['latest_date']]['code'].nunique(), 'out=', int((sf['date']==api['latest_date']).sum()))
    print(f'  5锚点MAE={am:.3f} | 2026曲线 corr={np.corrcoef(r26,g26)[0,1]:.4f} MAE={np.abs(r26-g26).mean():.3f} | 2025曲线 corr={np.corrcoef(r25,g25)[0,1]:.4f} MAE={np.abs(r25-g25).mean():.3f}')
    print('  锚点差:', {d: round(gp.get(d, float('nan')) - v, 2) for d, v in anchors.items()})
    print('  最新:', api['latest_date'], 'risk=', round(gp.get(api['latest_date'], float('nan')),2), 'out=', round(op.get(api['latest_date'], float('nan')),2))

gp0, op0 = res['含北交所']; gp1, op1 = res['剔除北交所']
gd = pd.Series(gp1).sub(pd.Series(gp0)).dropna()
od = pd.Series(op1).sub(pd.Series(op0)).dropna()
print('=== 差异（剔除-含） ===')
print(f'  红线: 天数={len(gd)} 均值={gd.mean():+.3f} MAE={gd.abs().mean():.3f} 最大={gd.max():+.3f}@{gd.idxmax()} 最小={gd.min():+.3f}@{gd.idxmin()}')
print(f'  黄线: 天数={len(od)} 均值={od.mean():+.3f} MAE={od.abs().mean():.3f} 最大={od.max():+.3f}@{od.idxmax()} 最小={od.min():+.3f}@{od.idxmin()}')
print('  红线差异最大5:', [(d, round(v,2)) for d,v in gd.reindex(gd.abs().sort_values(ascending=False).index[:5]).items()])
print('  黄线差异最大5:', [(d, round(v,2)) for d,v in od.reindex(od.abs().sort_values(ascending=False).index[:5]).items()])
json.dump({'dates': [d for d in sorted(cal) if d >= '2023-06-01'],
           'risk_all': [round(float(gp0.get(d, float('nan'))),2) if d in gp0 else None for d in sorted(cal) if d >= '2023-06-01'],
           'risk_no92': [round(float(gp1.get(d, float('nan'))),2) if d in gp1 else None for d in sorted(cal) if d >= '2023-06-01'],
           'out_all': [round(float(op0.get(d, float('nan'))),2) if d in op0 else None for d in sorted(cal) if d >= '2023-06-01'],
           'out_no92': [round(float(op1.get(d, float('nan'))),2) if d in op1 else None for d in sorted(cal) if d >= '2023-06-01']},
          open('/tmp/bse_compare.json','w'))

import json, sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import numpy as np, pandas as pd
from sqlalchemy import text
from src.storage import DatabaseManager
db = DatabaseManager()
with db.get_session() as s:
    mdf = pd.read_sql(text("SELECT code, date, close FROM stock_daily WHERE code NOT LIKE 'HK%' AND code NOT LIKE '%.HK' AND date >= '2024-06-01' ORDER BY code, date"), s.connection(), parse_dates=["date"])
    s.commit()
mdf["date"] = mdf["date"].dt.strftime("%Y-%m-%d")
ref25 = json.load(open("/tmp/ref_red_2025.json"))
cmp26 = json.load(open("/tmp/macd_compare.json"))
anchors = {"2025-05-09": 81.7, "2025-05-19": 76.4, "2026-12-16": 90.58, "2026-12-18": 83.9, "2026-12-21": 86.65}
d25 = sorted(ref25)
r25 = np.array([ref25[d] for d in d25])
d26 = cmp26["dates"]; r26 = np.array(cmp26["ref"])
for (f, s_, sg) in [(12, 26, 9), (6, 13, 5), (8, 17, 6), (10, 20, 7), (5, 10, 4)]:
    mg = mdf.groupby("code", sort=False)
    e1 = mg["close"].transform(lambda x: x.ewm(span=f, adjust=False).mean())
    e2 = mg["close"].transform(lambda x: x.ewm(span=s_, adjust=False).mean())
    dif = e1 - e2
    dea = dif.groupby(mdf["code"], sort=False).transform(lambda x: x.ewm(span=sg, adjust=False).mean())
    g = (dif > dea).groupby(mdf["date"]).mean() * 100
    g25 = np.array([g.get(d, np.nan) for d in d25]); g26 = np.array([g.get(d, np.nan) for d in d26])
    ok = ~np.isnan(g25)
    c25 = np.corrcoef(r25[ok], g25[ok])[0, 1]; m25 = np.abs(r25[ok] - g25[ok]).mean()
    ok6 = ~np.isnan(g26)
    c26 = np.corrcoef(r26[ok6], g26[ok6])[0, 1]; m26 = np.abs(r26[ok6] - g26[ok6]).mean()
    am = np.mean([abs(anchors[d] - g.get(d, np.nan)) for d in anchors])
    print(f"MACD({f},{s_},{sg}): 2025曲线 corr={c25:.3f} MAE={m25:.2f} | 2026曲线 corr={c26:.3f} MAE={m26:.2f} | 锚点MAE={am:.2f}")

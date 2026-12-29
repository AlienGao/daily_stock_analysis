# Morning Snapshot for the Public Fund Universe Page

First open of the “基金全量” (full fund universe) view used to trigger a synchronous NAV backfill, full-universe return calculation, drift/score computation, and holdings-deviation calculation. The view now reads precomputed database snapshots; a morning script updates inputs and builds the snapshots.

## Daily Run

```bash
# Run in the morning after the provider has published the latest NAV (foreground)
.venv/bin/python scripts/update_public_fund_snapshot.py

# Run in the background and append logs
mkdir -p logs
nohup .venv/bin/python scripts/update_public_fund_snapshot.py >> logs/public_fund_snapshot.log 2>&1 &

# Rebuild only from existing database data; skip upstream backfill steps
.venv/bin/python scripts/update_public_fund_snapshot.py --skip-input-updates
```

The script performs these steps in order:

1. Refresh `public_fund` fund metadata.
2. Fetch missing fund portfolio report periods (`--if-missing`).
3. Upsert the latest 10 calendar days of fund NAV (`--recent-days 10`).
4. Compute interval returns, one-year return drift counts, and composite scores.
5. Compute fund holding estimated returns and deviation points.
6. Persist the snapshots in `public_fund_snapshot`.

Market daily bars and other datasets remain in the existing postmarket update chain. This script focuses on fund inputs and page precomputation.

## API Behavior

The following endpoints read the latest stored snapshot first:

- `GET /api/v1/public-fund/nav-overview`
- `GET /api/v1/public-fund/nav-deviation`
- `GET /api/v1/public-fund/nav-deviation-scatter`

Sorting, keyword filtering, and pagination are still performed per request, but the first page load no longer calls the provider or recomputes the full-universe returns.

Snapshots are unique by `snapshot_type` + `as_of_date`:

- `nav_overview`: all funds' NAV, interval returns, drift counts, and composite scores;
- `nav_deviation`: holdings-deviation records, summary metrics, and report period.

The latest 7 NAV dates are retained for each snapshot type to bound table growth. If no readable snapshot exists, endpoints fall back to the previous synchronous path so upgraded environments remain usable.

## Exit Codes

- `0`: input updates and snapshot persistence succeeded;
- `2`: snapshots were saved, but at least one input update failed;
- `1`: snapshot computation or persistence failed; the previous snapshot remains available.

Snapshots are replaced only after computation finishes. During computation, the API continues to serve the previous snapshot.

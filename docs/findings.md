## How moving window behaves in `current` endpoint (GIOS API)

1. After running the following command:
`zcat data/landing/gios/current/fetch_date=2026-11-19/003507.ndjson.gz | head -n 1 | python3 -m json.tool`
On the following files: 
>`data/landing/gios/current/fetch_date=2026-11-19/003507.ndjson.gz`
>`data/landing/gios/current/fetch_date=2026-11-19/123503.ndjson.gz`

We found out that the 72-h window for **hourly sensors** is **fixed**.
In out case: 2026-11-19 00:35 UTC and 2026-11-19 12:35 UTC have the same the oldest record
> 2026-11-17 00:00:00

From this fact, we can infer that the oldest record is fixed (does not move with the newest record) and is changed only on the date change e.g:
for record 2026-11-19 23:00:00 (newest) → the oldest is 2026-11-17 00:00:00
for 2026-11-20 00:00:00 (newest) → 2026-11-18 00:00:00

### Important
As the GIOS API makes records in local time Europe/Warsaw, and our records in UTC this introduces some discrepancies:
1. the fetch_at = 22:35 → refers to 23:35 local time (same day)
2. the fetch_at = 23:35 → refers to 00:35 local time (next day) → so the latest records moves to the next day

_However, it is important to mention that, GIOS API sends the records with delay, so fetched_at = 22:35, in fact, refers to records for 21:00-22:00 time period of local time_

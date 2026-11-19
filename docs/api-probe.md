# GIOŚ API probe

Probed by Vitalii on 2026-11-15 from WSL2 (Kraków, CET = UTC+01:00). Raw evidence lives in `data/` (not in git):

| Run | Folder | What it holds |
| --- | --- | --- |
| part1 | `data/probe/2026-11-15T134451Z/` | stations, sensors, current window for all 56 sensors |
| part2 | `data/probe/2026-11-15T161915Z/` | archival, DST night, one-year page count, metadata, rate limit |
| lag ×3 | `data/probe/2026-11-15T161230Z/`, `…162534Z/`, `…164210Z/` | current endpoint at 17:12, 17:25, 17:42 local |
| collector | `data/landing/gios/current/fetch_date=2026-11-15/` | 3 hourly runs (16:15, 16:35, 17:35 local) + `_runs.ndjson` |

Fixtures: `tests/fixtures/`. Scripts: `scripts/probe.py` (collect), `scripts/probe_summary.py` (summarise).

| # | Question | Answer | Evidence | Feeds |
| --- | --- | --- | --- | --- |
| 1 | Stations, sensors, pollutants in Kraków | 288 stations nationwide, 9 in Kraków. `/station/sensors` lists 56 sensors: **29 automatic hourly** (CO, NO, NO2, NOx, O3, PM10, PM2.5, SO2, C6H6) return data; 27 manual (BaP, As, Cd, Ni, Pb, PAHs, 24-h PM10/PM2.5) return HTTP 400 `API-ERR-100003`. Six stations run an hourly `PM10-1g` **and** a manual `PM10-24g` sensor. Within the hourly scope each station has one sensor per pollutant. | part1 `sensors_*.json`, `current_*.json`; fixtures `station_sensors.json`, `error_manual_sensor.json` | Grain = sensor × hour, never station × pollutant (D6); scope = `-1g` only (D9); S = 29; collector `SENSOR_IDS` |
| 2 | Keys, types, missing values | List key `Lista danych pomiarowych`. Row: `Kod stanowiska` (string, e.g. `MpKrakAlKras-PM10-1g` = station–pollutant–averaging), `Data` (string `YYYY-MM-DD HH:MM:SS`, no offset), `Wartość` (float or `null`). A missing reading is a **row with `Wartość: null`**, never a missing row or a sentinel: 41 nulls in 1,827 rows (4 on the newest hour, the rest outages, e.g. 15 h of NO at Kamieńskiego). No numeric sensor ID in rows. The raw body repeats `@context` at top level; a normal JSON parser silently keeps only the last one. | part1 `current_2750.json`, `current_27842.json`; fixture `current_pm10.json` | `contracts/gios_current_v1.yaml` fields + null rule; D3 (store raw text); D6 (key on `Kod stanowiska`) |
| 3 | Page size, pages per sensor | Default `size` 20 → 4 pages. `size=500` → 1 page. The window starts at **local midnight two days back** and ends at the latest hour, so it holds 48–72 rows (63 at 14:49, 65 at 16:15, 66 at 17:35 local), not a rolling 72 h. Sorted newest first. | part1 `current_default_size.json` vs `current_2750.json`; collector runs | `PAGE_SIZE=500`; 29 requests per run; landed rows ≈ S × 24 × 60 |
| 4 | Timestamp format, current vs archival | Same string format in both. Archival rows add `Nazwa stacji` (4 keys), list key `Lista archiwalnych wyników pomiarów`, sorted **oldest first**. In November local time = UTC+01:00, so both endpoints label the same hour the same way: 63 / 63 overlapping hours of sensor 2750 have identical values. The DST night proves the archival clock: 2026-10-24 20:00 → 2026-10-25 06:00 returns **11 consecutive labels, no repeated hour**. In local time that span is 12 real hours with 02:00 twice; at a fixed UTC+01:00 it is 11. So archival = fixed UTC+01:00, current = Europe/Warsaw. | part2 `archival_day3.json`, `archival_dst_2026_10_25.json`; fixture `archival_dst.json` | D2, D6: silver converts to UTC by a rule per `source_endpoint` |
| 5 | Hour label: start or end | **End of the hour.** At 17:12 local the row labelled `17:00` already had a value (PM10 21.3, NO2 73.7, PM2.5 9.6), unchanged at 17:25 and 17:42. An average for 17:00–18:00 cannot exist at 17:12, so `17:00` = the hour 16:00–17:00. Portal check (optional): same value under 17:00 on powietrze.gios.gov.pl. | lag `lag_2747/2750/2752.json` ×3; portal screenshot `docs/img/q5.png` (optional) | D6: `measured_at_utc` = end of the averaging hour; daily mart = labels 01:00 … 24:00 |
| 6 | Publication lag | **Row and value for 25 / 29 sensors: ≤ 12 min after the hour** (17:00 row present at 17:12 local, value unchanged at :25, :42). **4 PM10 sensors (Złoty Róg, Os. Piastów, Wadów, Swoszowice): value arrives 35–95 min after the hour.** Their newest hour is `null` in every run and filled one run later (4 late fills between 16:35 and 17:35 local). | lag ×3; collector runs `153504` vs `163503` | Freshness SLO ≤ 2 h holds; schedule at :35; D4 late fills are routine, not rare |
| 7 | Archival recency | **Archival is live to the latest hour**: at 17:19 local `dayNumber=3` returned 72 rows, `2026-11-12 18:00` → `2026-11-15 17:00`. `dayNumber=N` = rolling N × 24 h ending at the latest hour (`dayNumber=1` → 24 rows). One page of 72 rows took 2.0 s. | part2 `archival_day3.json`, `ratelimit_1.json` | D2: daily archival re-check is possible; it does not wait weeks |
| 8 | All-stations archival, one day | HTTP 200 after **126.6 s**, `totalPages` = **51** (≈ 25,500 rows nationwide for 2026-11-10). A year would be 51 × 365 = 18,615 calls ≈ 155 h at 2 / min. Per sensor, one year = **18 pages** (3.0 s each), so Kraków (29 sensors) = 522 calls ≈ 4.4 h. | part2 `archival_allstations_1day.json`, `archival_sensor_1year.json` | Backfill per sensor, never the bulk endpoint; client timeout 180 s for archival |
| 9 | Third request inside a minute | 3 archival calls in 2 s (17:23:25–26 local): **all HTTP 200, no `Retry-After`, no rate-limit headers**. The documented 2 / min is not enforced at 3 calls. | part2 `ratelimit_1..3.json` | Retry policy: we enforce 2 / min in our own code (the server will not stop us); back off on 429 / 5xx if they ever appear |
| 10 | Opening and closing dates | `/metadata/sensors`: 73 sensors for 8 stations, 60 open, 13 closed (e.g. `MpKrakBujaka-PM2.5-1g` closed `12/31/2019`). Dates are **`MM/DD/YYYY`** (`12/31/2003`, `03/22/2024` prove month first). `/metadata/stations` uses **ISO `YYYY-MM-DD`**: two formats in two endpoints. Stations carry `Stary Kod stacji` (old code, e.g. `MpKrakKamien` ← `MpKrakDietla`). **`MpKrakPollan` is missing from both metadata endpoints** though it serves live data. `MpKrakBulwar-CO-1g` is open in metadata but not listed live. | part2 `meta_sensors.json`, `meta_stations.json` | `dim_sensor` / `dim_station` SCD2; two date parsers in the contract; unknown-member row for stations without metadata |
| 11 | Terms, key, attribution | No API key, no sign-up. The source (GIOŚ, Państwowy Monitoring Środowiska) must be named. Real-time data are unverified and can change. Units µg/m³ for every pollutant, CO included. | API page, read 2026-11-14 | README, app footer, design.md §10 |

## Edge cases

Run on 2026-11-15 with curl; same behaviour expected from httpx.

- **Unknown sensor** (`/data/getData/999999`): **HTTP 200**, `Lista danych pomiarowych: null` (not `[]`), `totalPages: 0`, `links.last` points to `page=-1`. A 200 does not mean "data": the parser must treat `null` as an empty list and the run log must count it.
- **`size=0`**: silently falls back to 20 rows, `totalPages: 4`. No error.
- **`links.next` vs `totalPages`**: on the last page (`page=3` of 4) `links.next` still points to `page=4`; a page past the end (`page=9`) returns HTTP 200 with an empty list. `links` also duplicate `size` in the URL. Following `links.next` never stops by itself → stop when `page + 1 >= totalPages`.
- **Slow responses**: the bulk archival call took 126.6 s; the client's default 60 s timeout killed the first part2 run. Archival calls need a longer read timeout, and a failed call is recorded as an envelope, not thrown.

## Evidence of corrections (first look)

Same 29 sensors, part1 (14:44 local) vs collector (17:35 local): 1,827 overlapping readings → **1,786 identical, 4 late fills (`null` → value), 0 corrections (value → other value), 37 still `null`**. Three hours is too short to measure corrections; the collector keeps running for Phase 2.
Collector `scripts/collector_raw.py` ran 2026-11-15 → 22 during working hours + night hours for particular days (≈ 15 runs/day * 7 → 105 runs, longest allowed gap between runs to preserve data continuity → 48 h). Corrections are counted between consecutive snapshots; late fills only for readings first seen <= 60 min after their hour.

| What we measure                   | Laptop on 24/7           | Laptop on only by day |
|-----------------------------------|--------------------------|-----------------------|
| Values (completeness)	            | complete                 | complete              |
| Corrections (value → other value)	 | caught, timing within 1 h | **still caught**: the morning run sees the value differs from last night’s snapshot. You only know it happened “overnight”          |
| Late fills (`null` → value)	      | caught for every hour    | caught only for hours you saw while they were still null. Night hours already look filled when you first see them in the morning              |

Count only the readings we first saw within 60 minutes of their hour:
> late-fill rate = late fills ÷ readings first seen ≤ 60 min after their hours

## Sizing inputs (for design.md section 5)

S = 29 · pages per sensor per run = 1 · rows per window = 48–72 (mean ≈ 60) · archival pages per sensor-year = 18 (measured) · hourly collector run = 1.5–1.9 s, 13.1–13.2 KB gzipped · metadata run ≈ 5 min (11 paced calls), 22 KB gzipped.

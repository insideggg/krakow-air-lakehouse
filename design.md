# Air Ledger · design

Status: Phase 0 draft · Owner: Vitalii · Last updated: 2026-11-15

<!--
HOW TO FILL THIS FILE
- Target: two pages a reviewer reads in five minutes and you defend for twenty-five.
- Every number cites docs/api-probe.md. Replace each "(ref …)" value with YOUR probe number.
- Exit rule for Phase 0: no "TODO" left in this file. Delete these HTML comments when done.
-->

## 1. Problem and users

<!-- Three lines. Copy the first two sentences of README.md, then add the one question the product answers. -->

Kraków residents who run, cycle or have small children decide every day in the heating season when to go outside or air the flat. A single reading does not tell them whether the air is unusually bad, and GIOŚ's public API keeps only about three days of readings whose values can still change after publication.

**The question Air Ledger answers:** "Is the air at my nearest station worse than usual for this hour, right now?"
Secondary users: local journalists and activists comparing stations across a winter (exceedance days against the EU limit).

## 2. Success measures and SLOs

<!-- Each target needs a "measured as". If you cannot say how it is measured, it is a wish, not an SLO. -->

| Target | Measured as | Threshold |
| --- | --- | --- |
| Freshness | Newest non-null hour in gold vs newest non-null hour the API offered at the last run | ≤ 2 h |
| Source age | Now minus newest hour in gold. Displayed, not a target | Shown on screen |
| Completeness | (Hours present with a value + hours flagged null by GIOŚ) ÷ hours expected, per sensor per day | 100 % |
| Pipeline run | Wall time from ingest start to gold built | < 5 min |
| Dashboard | Warm p95 response time | < 1.5 s |
| Archival calls | Requests per minute counted by the limiter in code | ≤ 2 |
| Cost | Monthly GCP bill, budget alert at 50 / 90 / 100 % | ≤ €5 |
| Product | A non-engineer answers the section-1 question | < 60 s |

Freshness is measured against what the API offered, because GIOŚ going quiet is not a pipeline failure. Source age shows that case to the user instead.

## 3. Out of scope

- Spark, streaming, Kubernetes: the data is ~0.25 M readings a year (section 5). DE-2 covers these.
- Forecasting: DE-3.
- Manual (24-hour, lab-analysed) sensors such as BaP and metals: published 4–8 weeks late, not hourly.
- User accounts, alerts or notifications to users.
- Stations outside Kraków until Kraków is green (revisit in Phase 2: Małopolska).

## 4. Source facts

<!-- One row per fact, each with the probe question that proves it. Copy from docs/api-probe.md. -->

| Fact | Value | Probe |
| --- | --- | --- |
| Kraków stations / listed sensors / hourly sensors | 9 / 56 / 29 (the other 27 are manual and return HTTP 400 `API-ERR-100003`) | Q1 |
| Current endpoint window | From local midnight two days back to the latest hour: 48–72 rows per sensor (63 at 14:49 local), newest first | Q3 |
| Page size | Default 20, max 500 → 1 page per sensor; `size=0` falls back to 20; stop on `totalPages`, `links.next` overruns | Q3 |
| Missing value | Row present with `Wartość: null`; 41 of 1,827 rows, 4 of them on the newest hour | Q2 |
| Timestamp | `YYYY-MM-DD HH:MM:SS`, no offset. Current = Europe/Warsaw local; archival = fixed UTC+01:00 (DST night: 11 labels, no repeat) | Q4 |
| Hour label | End of the hour: `17:00` = 16:00–17:00 (value present at 17:12) | Q5 |
| Publication lag | Row and value ≤ 12 min after the hour for 25 / 29 sensors; 35–95 min for 4 PM10 sensors | Q6 |
| Archival recency | Live to the latest hour; `dayNumber=N` = rolling N × 24 h, oldest first | Q7 |
| Archival cost | Bulk all-stations day: 51 pages, 127 s for one page. Per sensor-year: 18 pages, 3 s each | Q8 |
| Rate limits | Current 1,500/min; metadata and archival 2/min (doc). Three archival calls in 2 s: all HTTP 200, no `Retry-After`. The limit is ours to keep | Q9 |
| Station/sensor history | `/metadata/sensors` dates `MM/DD/YYYY`, `/metadata/stations` dates `YYYY-MM-DD`; old station codes kept; `MpKrakPollan` has no metadata | Q10 |
| Unknown sensor | HTTP 200 with `Lista danych pomiarowych: null`, `totalPages: 0` | edge cases |
| Terms | No key. Source must be named. Data unverified. Units µg/m³ incl. CO | Q11 |

## 5. Sizing

<!-- Show the arithmetic. Replace S and every "ref" number with yours. -->

- Hourly sensors **S = 29**.
- Distinct readings: S × 24 = **696 a day**, × 365 ≈ **254 k a year**.
- Landed rows (append-only): each hour stays visible 48–72 h (mean ≈ 60 snapshots) → S × 24 × 60 ≈ **42 k a day**, ≈ **15.2 M a year**. Measured: one run lands 1,885–1,914 rows (29 × 65–66 at 16–17 h local), on the line.
- Requests per hourly run: S × 1 page = **29**, well under 1,500/min. Measured run time 1.5–1.9 s.
- One-year backfill: S × 18 pages (measured, 8,760 h ÷ 500) ÷ 2 per minute = **29 × 18 ÷ 2 = 261 min ≈ 4.4 h**, resumable. The bulk all-stations endpoint would need 51 pages a day (≈ 155 h a year), so it is not used.
- Raw storage (measured): one gzipped hourly run ≈ 13.1 KB × 24 × 365 ≈ **112 MB a year**, plus metadata 22 KB a day ≈ 8 MB a year → **≈ 120 MB a year**.

## 6. Architecture

```mermaid
flowchart LR
  A[GIOŚ current<br/>hourly, local time] --> I[Ingest CLI<br/>--start --end]
  B[GIOŚ archival<br/>daily, UTC+01:00, 2/min] --> I
  M[GIOŚ metadata<br/>daily] --> I
  I --> BR[(Bronze · GCS<br/>raw body + envelope<br/>by fetch date)]
  BR --> L[(Landing · BigQuery raw<br/>one row per fetch)]
  L --> S[(Silver<br/>newest value per sensor × UTC hour<br/>+ quarantine)]
  S --> G[(Gold · dbt marts)]
  G --> APP[Streamlit on Cloud Run]
  L -. corrections = LAG over fetches .-> G
```

- **Ingest.** One Python CLI with an explicit time window; no job reads the clock. Hourly: current endpoint for all hourly sensors. Daily: archival re-check of the last 7 days (one page per sensor, 29 calls ≈ 15 min at 2/min; length provisional until Phase 2 measures correction ages) and metadata.
- **Bronze.** GCS, one gzipped NDJSON file per run, partitioned by fetch date, never modified. It is the replay source for everything downstream.
- **Landing.** BigQuery `raw`, parsed but not deduplicated: sensor code, measured time as received, value, fetch time, `source_endpoint`. Partitioned by fetch date with expiry.
- **Silver.** Typed, converted to UTC by a rule chosen per `source_endpoint`, newest fetch wins. Out-of-range rows go to quarantine.
- **Gold.** dbt marts: hourly fact, sensor and station SCD2 dimensions, exceedance days, typical bands.
- **Serve.** Streamlit on Cloud Run reading gold only, with a data-health tab.

## 7. Decisions

<!-- Keep the table short; long reasoning goes to an ADR. Revisit column = the number or event that reopens it. -->

| # | Decision | Pick | Cost | Mitigation | Revisit when |
| --- | --- | --- | --- | --- | --- |
| D1 | Warehouse | BigQuery hosted, DuckDB local and CI ([ADR-001](docs/adr/001-warehouse-bigquery-duckdb.md)) | Two SQL dialects | One time-zone dispatch macro; BigQuery build before merge | Dual targets cost > ½ day in Phase 3 |
| D2 | Ingest paths | Hourly current; daily archival re-check of recent days + backfill | Two parsers, two clocks | Shared landing schema, `source_endpoint`, reconciliation check | Archival stops being live to the latest hour (Q7 today: live) |
| D3 | Bronze layout | Raw body + envelope, NDJSON.gz per run, by fetch date | Not queryable by measured hour | Silver re-keys by hour | > ~100 files a day: compact daily |
| D4 | Corrections | Append-only landing; silver = newest fetch; corrections and late fills derived by `LAG` | ~60× rows in landing | Partition by fetch date, expiry | Correction ages measured in Phase 2 |
| D5 | Orchestration | Airflow 3 locally; Cloud Scheduler + Cloud Run Jobs hosted; same CLI | Two schedulers | One entrypoint taking `--start --end` | Phase 4 ADR |
| D6 | Identity of a reading | `(sensor_code, measured_at_utc)`; `sensor_code` = `Kod stanowiska` | Correct only if UTC conversion is | Clock-change fixtures, uniqueness test; label = end of hour (Q5) | GIOŚ changes the hour-label convention |
| D7 | Freshness | Against what the API offered, on non-null values | Hides upstream outages | Source age on screen | — |
| D8 | Credentials | No key files: WIF in CI, attached SA on Cloud Run, user login locally | ~1 h Terraform | — | Setup > 2 h: one key, rotation date |
| D9 | Sensor scope | Automatic hourly (`-1g`) sensors only | No BaP/metals | Listed as out of scope | Users ask for manual pollutants |
| D10 | Region | `europe-central2` (Warsaw) for GCS, BigQuery, Cloud Run | Storage free tier is US-only (cents) | Budget alert | Cost > €5 |

**Deferred, with triggers:** partition and cluster keys of the fact (Phase 3, bytes scanned) · re-pull window length (Phase 2, correction ages) · Małopolska (Phase 2, when Kraków is green) · dbt tests vs Great Expectations split (Phase 4).

## 8. Data model

| Table | Grain (one row per …) | Key |
| --- | --- | --- |
| `raw.gios_measurement_fetch` | sensor, measured hour as received, fetch | `(sensor_code, measured_at_raw, source_endpoint, fetched_at)` |
| `silver.measurement_hourly` | sensor per UTC hour, newest published value (null allowed, flagged) | `(sensor_code, measured_at_utc)` |
| `silver.measurement_quarantine` | rejected row per fetch, with reason | `(sensor_code, measured_at_raw, fetched_at)` |
| `gold.dim_sensor` | sensor per validity period | `(sensor_code, valid_from)` |
| `gold.dim_station` | station per validity period | `(station_code, valid_from)` |
| `gold.fct_measurement_hourly` | sensor per UTC hour | `(sensor_code, measured_at_utc)` |
| `gold.mart_station_exceedance_days` | station, pollutant, **local** calendar day | `(station_code, pollutant, local_date)` |
| `seed.air_quality_limits` | pollutant, averaging period, validity period | `(pollutant, averaging, valid_from)` |

- **Key on `sensor_code`, never station + pollutant.** Within the hourly scope station × pollutant is unique today, but six stations also run a manual `PM10-24g` sensor, and sensors open and close over time (Q10).
- **`measured_at_utc` is the end of the averaging hour** (Q5). A local calendar day D therefore holds labels 01:00 … 24:00 (= 00:00 of D + 1); the 00:00 label belongs to the day before.
- **Stations without metadata** (`MpKrakPollan`, Q10) get an unknown-member row in `dim_station`, so facts never drop on the join.

## 9. Failure modes

<!-- First three rows are the pattern. Write the next four yourself: what breaks → what the system does → how you notice. -->

| What breaks | What the system does |
| --- | --- |
| API down for three hours | Runs fail and retry; the next good run returns the whole window, so no hour is lost. Source age rises on screen |
| The same run executes twice | Bronze gains a second file; silver unchanged (one row per sensor × hour) |
| GIOŚ corrects yesterday's value | New fetch lands beside the old one; silver shows the newest; the correction appears in the derived log |
| A field appears or disappears | Bronze still stores the raw body. The silver contract check fails on a missing required field (`Kod stanowiska`, `Data`, `Wartość`): rows go to quarantine and the run is marked failed; a new field is ignored and logged as drift. After the fix, silver is replayed from bronze. Noticed via the contract-violation count on the data-health tab |
| Clocks change on 28 March 2027 | Current labels skip local 02:00. Silver converts current rows with the Europe/Warsaw rule and archival rows with fixed +01:00, so UTC hours stay continuous (24 per UTC day). Caught before it happens by DST fixtures (the 2026-10-25 archival night) and the `(sensor_code, measured_at_utc)` uniqueness test; on the day, by the completeness check |
| A bug or visitor triggers a 500 GB query | `maximum_bytes_billed` makes BigQuery reject it before it runs (no bytes, no cost); the custom daily query quota caps the project; the app only reads small cached gold marts. Noticed via the query error in logs and the budget alert at 50 / 90 / 100 % of €5 |
| An unknown or retired sensor returns HTTP 200 with an empty list | The parser treats `null` as an empty list, the envelope is still stored, silver lands zero rows. Completeness for that sensor drops to 0 % and the data-health tab flags it; the daily metadata run shows the closing date, `dim_sensor` closes the validity period and the sensor leaves the expected-hours count |

## 10. Security, privacy, retention

| Layer | Where | Holds | Kept for |
| --- | --- | --- | --- |
| Bronze | GCS | Raw responses + envelope | Indefinitely (small, replay source) |
| Landing | BigQuery `raw` | Parsed rows, one per fetch | 90 days (provisional until Phase 2) |
| Silver | BigQuery `silver` | Typed, UTC, quarantine | Indefinitely |
| Gold | BigQuery `gold` | Marts for the app | Indefinitely |
| Logs | Cloud Logging | Run logs | Platform default |

- **Personal data:** none. Stations are public infrastructure; the app collects nothing from visitors.
- **Secrets:** the API needs no key. GCP identities only, no key files (D8). `.env` holds non-secret settings, `.env.example` is committed, gitleaks runs in pre-commit.
- **Public cost guard:** `maximum_bytes_billed` in the dbt profile, project query quota, budget alert at €5, cached marts in the app.
- **Attribution:** "Source: Główny Inspektorat Ochrony Środowiska (GIOŚ), Państwowy Monitoring Środowiska. Real-time data are unverified and may change." Shown in the app footer and README.
- **Being a good API citizen:** the server does not enforce its 2 / min archival limit (Q9), so our limiter is the only guard; a unit test proves it never sends a third call inside a minute.

## 11. Open questions

- How often and how late does GIOŚ correct a published value? First look: 0 corrections and 4 late fills in 1,827 readings over 3 h (api-probe.md). The collector keeps running; Phase 2 measures correction ages and sets the re-check window.
- Why do four PM10 sensors (Złoty Róg, Os. Piastów, Wadów, Swoszowice) publish about an hour later than the rest? Freshness is measured per sensor so they do not mask the others.
- Exceedance days: GIOŚ's official count uses the reference method (manual `-24g` PM10 at several stations). Our count from hourly sensors may differ; how do we show that?
- "Day" means local calendar day in the exceedance mart, while the fact is keyed in UTC.
- Limits are data: PM10 daily 50 µg/m³ on ≤ 35 days now, 45 µg/m³ on ≤ 18 days from 2030 (seed with validity dates).
- What does the current endpoint return for the repeated hour on the last Sunday of October? Not observable before October 2027.

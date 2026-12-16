# ADR-007: The re-pull window (fill in after the first full week of data)

Status: proposed. Decide on Fri 27 Nov with numbers from `air_gold.mart_correction_summary`.

## Context
GIOS revises published values. A value can only be corrected in our tables while some fetch
still covers its hour. Two fetches cover old hours today:
- the hourly current fetch: local midnight two days back to now (48–72 hours, probe Q3);
- the daily archival re-check: `dayNumber=3`, the last 72 hours (probe Q7).

## Measured (fill in)
| Number | Value | Source |
|---|---|---|
| Sensor-hours seen at least twice with a value | | `seen_twice_with_value` |
| Corrections (value -> other value) | | `corrected` |
| Correction rate | | `correction_rate` |
| Late-fill rate (first seen <= 60 min) | | `late_fill_rate` |
| Oldest correction, hours after the hour | | `oldest_correction_h` |
| Collector days covered | | legacy import + hosted job |

## Decision rule
- `oldest_correction_h` <= 48: keep both windows as they are.
- 48 < `oldest_correction_h` <= 72: the archival re-check is what catches them; keep `dayNumber=3`.
- above 72: raise `AIRLEDGER_RECHECK_DAY_NUMBER` to cover it plus a day, and record the cost
  (29 calls a day either way: one page holds up to 500 rows, so 20 days still fit).
- No corrections at all in the window: say so. "We measured zero in N sensor-hours" is a result.

## Consequences
Write them once the numbers are in.

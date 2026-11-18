# ADR-001: BigQuery for production, DuckDB for local runs and CI

Status: proposed · Date: TODO · Author: Vitalii

<!--
HOW TO FILL
- Context and Options: facts, already drafted. Replace "ref" numbers with your probe numbers.
- Decision and Consequences: YOUR words. An interviewer will ask you to defend the sentence after "because".
  Write it, close the file, say it out loud. If you can't, rewrite it shorter.
- When merged: change Status to "accepted" with the date.
-->

## Context

- Data: 29 hourly sensors in Kraków → 696 readings a day, ≈ 254 k a year; the append-only landing table ≈ 15.2 M rows a year; raw storage ≈ 120 MB a year (docs/api-probe.md, design.md §5).
- At this size **a single DuckDB file would hold all of it**.
- The product is a public Streamlit app with several readers at once, hosted on Cloud Run.
- Cost cap: €5 a month. A public app on pay-per-query pricing is a cost risk.
- Target offers in Kraków ask for a cloud warehouse (GCP/Azure), SQL, dbt, partitioning.
- The hardest SQL in this project is time zones; BigQuery and DuckDB spell it differently.

## Options

| Criterion | 1. BigQuery only | 2. DuckDB only | 3. BigQuery + DuckDB |
| --- | --- | --- | --- |
| Fit to data size | Far oversized | Fits | Fits |
| Public app, many readers | Built in | Ship the file to the app; single writer handled by hand | Built in |
| Evidence for target offers | Cloud warehouse, partitioning, IAM | Weak | Both |
| Runs locally without a cloud account | No | Yes | Yes |
| CI | Slow, needs credentials | Fast, free | Fast, plus one BigQuery check before merge |
| Main risk | Query cost from a public app | Rebuilding serving by hand | Dialect drift between engines |

## Decision

<!--
Your words, 2–4 sentences. Hints for the "because":
- which two rows of the table actually decide it (hint: serving many readers, and job evidence),
- that you are choosing BigQuery knowing DuckDB is enough for the data size,
- why DuckDB stays (local runs and fast CI without cloud credentials).
-->

We choose option 3, because TODO.

## Consequences

Good:
- TODO (your words: what becomes easy)

Bad:
- Two SQL dialects; a green DuckDB CI run does not prove the BigQuery SQL.
- TODO (one more, your words)

Mitigation:
- Engine-specific SQL lives in one dbt macro dispatched by adapter (time-zone conversion); none anywhere else.
- A BigQuery `dbt build` against a `ci` dataset runs before merge to `main`.
- Cost guards: `maximum_bytes_billed` in the dbt profile, a custom daily query quota, a budget alert at €5.
- BigQuery sandbox is not usable (no DML, so `MERGE` fails; tables expire after 60 days): billing is enabled on the project, free tier covers 10 GiB storage and 1 TiB queries a month.

## Revisit

Drop the DuckDB target if keeping both green costs more than half a day in Phase 3: run CI against a BigQuery `ci` dataset instead and append a paragraph here.

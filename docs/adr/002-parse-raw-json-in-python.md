# ADR-002: Parse Raw JSON in Python Before Loading to the Warehouse

* **Status:** Accepted
* **Date:** 2026-11-19
* **Deciders:** Vitalii

## Context

The pipeline ingests raw JSON responses from the GIOŚ API into immutable Bronze storage (`.ndjson.gz`) and needs to unpack them into typed rows for analytical modeling in dbt. Because the project runs locally and in CI on **DuckDB**, and in production on **BigQuery**, our SQL models must remain portable across both engines. 

Additionally, the raw GIOŚ JSON payload contains field names with spaces and Polish diacritics (e.g., `"Lista danych pomiarowych"`, `"Wartość"`).

## Decision

We will parse and validate the raw JSON payloads in **Python** (using Pydantic models in `contracts.py`) during the `airledger load` step, loading flat, typed rows into the warehouse landing table (`gios_measurements_landed`) rather than loading raw JSON strings and parsing them in SQL via dbt.

## Alternatives Considered

* **Load raw JSON into the warehouse and parse in dbt:**
  * *Rejected because:* JSON extraction syntax differs significantly between DuckDB and BigQuery—especially when handling keys with spaces and Polish characters. Supporting this in SQL would require multiple custom dialect macros, violating **ADR-001** (which limits dialect workarounds to a single custom macro for time zones). Furthermore, contract validation would happen via post-load SQL tests rather than failing fast before data enters the warehouse.

## Consequences

### Positive
* **SQL Portability:** dbt models stay clean and engine-agnostic, preserving ADR-001's single-macro boundary.
* **Fail-Fast Validation:** Schema changes, missing required keys, or unexpected data types raise a `ContractViolation` in Python and halt the load before corrupting warehouse tables.
* **Fast Unit Testing:** Parsing and contract edge cases can be verified in milliseconds using `pytest` and saved JSON fixtures, without spinning up a database.

### Negative & Mitigations
* **Blind Spot in dbt Lineage:** Because unpacking happens in Python before dbt runs, dbt's lineage graph starts at the landing table rather than the raw Bronze files.
  * *Mitigation:* Every row inserted into the landing table is stamped with a `bronze_uri` column pointing to its exact source object in Bronze storage. Any row can be traced back to its raw API response, and downstream tables can be rebuilt by replaying `airledger load` over Bronze.

# Table Browser

## Purpose

This project stores Silver and Gold as Iceberg tables in MinIO. You have three
local ways to explore them:

- **JupyterLab + Spark** for notebook-style inspection using the same Spark runtime
  as the DAG transforms
- **Trino** for SQL-first querying, dbt development, and BI-friendly access
- **Superset** for reusable, user-facing Gold dashboards and filtered exploration

Both use the same JDBC-backed Iceberg catalog metadata in Postgres and the same
object storage in MinIO.

## What is available

- `jupyter-lab` service in `docker-compose.yml`
- `trino` service in `docker-compose.yml`
- `spark/lakehouse_browser.py` helper module
- `notebooks/lakehouse_browser.ipynb` starter notebook
- `dbt/` project initialized for Trino
- optional `serving` Compose profile with a reproducible Superset dashboard

The runtime exposes:

- `silver` catalog at `s3a://silver/iceberg`
- `gold` catalog at `s3a://gold/iceberg`

## JupyterLab workflow

1. Rebuild the Airflow image if dependencies changed:

   ```bash
   make build
   ```

2. Start JupyterLab with `.\scripts\stack.ps1 lab`. The launcher generates a random
   `JUPYTER_TOKEN` in `.env` if it is missing or blank. An explicit shell value takes
   precedence. See [token rotation](runbook.md#keep-the-stack-on-this-computer) if
   you used the previous default.

3. Open `http://localhost:8888` and use the token from the source the launcher names.

   **Using Make instead?** `make lab` starts Compose directly and leaves `.env` unchanged.
   If no token was supplied, Jupyter generates one for the running server. Run
   `docker compose --profile tools exec jupyter-lab jupyter server list` in a private
   terminal to find it. Keep the output out of screenshots and issue reports.

4. Open `notebooks/lakehouse_browser.ipynb`

## Trino workflow

1. Start Trino:

   ```bash
   make trino
   ```

2. Connect with a SQL client to:

   - Host: `localhost`
   - Port: `8081`
   - Catalog: `silver` or `gold`
   - Schema: `crypto` for Spark Gold tables, `crypto_dbt` for dbt Gold tables

3. Example queries:

   ```sql
   SHOW TABLES FROM silver.crypto;
   SELECT * FROM silver.crypto.coins LIMIT 20;
   SELECT * FROM gold.crypto.daily_snapshot LIMIT 20;
   SELECT * FROM gold.crypto_dbt.daily_snapshot LIMIT 20;
   SELECT * FROM gold.crypto_dbt.data_availability_daily ORDER BY snapshot_date DESC;
   ```

## dbt workflow

1. Validate the connection:

   ```bash
   dbt debug --project-dir dbt --profiles-dir dbt
   ```

2. Inspect declared resources:

   ```bash
   dbt ls --project-dir dbt --profiles-dir dbt
   ```

3. Build Gold models for a single logical date:

   ```bash
   dbt run --project-dir dbt --profiles-dir dbt --select daily_snapshot mc_rank_change wkly_roll_avg latest_market_snapshot data_availability_daily --vars '{"snapshot_date": "2026-04-01"}'
   ```

4. Generate and serve docs:

   ```bash
   dbt docs generate --project-dir dbt --profiles-dir dbt
   dbt docs serve --project-dir dbt --profiles-dir dbt --port 8082
   ```

## Superset workflow

After adding the Superset values from `.env.example` to `.env`:

```powershell
.\scripts\stack.ps1 superset
```

Open `http://localhost:8088` and choose **Crypto Lakehouse — Gold Analytics**.
The dashboard is bootstrapped from repository code and queries only
`gold.crypto_dbt`. Full setup and availability semantics are in
[`superset.md`](superset.md).

## Airflow integration

The regular daily entrypoint is now:

- `coincap_regular_orchestrator`

That DAG runs Bronze -> Silver -> Spark Gold and dbt Gold in parallel, then runs
`gold_dbt_coincap_tests` after the dbt build succeeds.

The leaf DAGs remain available for manual reruns and debugging.

## Important migration note

This repo previously used the Iceberg Hadoop catalog. Trino cannot query that
catalog directly, so the runtime now uses Iceberg JDBC catalogs backed by Postgres.

Implication:

- Existing Silver and Gold table data in MinIO is still there
- Existing Hadoop-catalog metadata is not reused automatically
- Rerun the Spark transforms to recreate catalog entries in JDBC, or register the
  existing table locations in Trino before using dbt against old local data

## References

- [Trino Iceberg connector](https://trino.io/docs/current/connector/iceberg)
- [Trino metastore/catalog options](https://trino.io/docs/current/object-storage/metastores.html)
- [Iceberg Spark configuration](https://iceberg.apache.org/docs/latest/spark-configuration/)
- [Iceberg JDBC catalog](https://iceberg.apache.org/docs/latest/jdbc/)

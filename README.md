# Airflow Cryptocurrency ETL Pipeline

## Summary
Developed an Apache Airflow workflow that ingests Bitcoin and Ethereum price data in parallel, standardizes and merges records, loads them into PostgreSQL, and calculates financial return statistics.

## Architecture
Input CSVs → parallel ingestion → transformation and date join → PostgreSQL → return analysis → cleanup.

## Implementation
The TaskFlow DAG in `dags/analysis.py` verifies input files, copies each dataset, normalizes column names, parses timestamps, removes duplicate dates, and performs an inner join on date. The merged data is loaded into `week8_demo.crypto_prices_merged` using the Airflow Postgres connection named `Postgres`.

The DAG uses a one-time schedule (`@once`) and passes file paths and small metadata between tasks. Cleanup retains the original CSVs and analysis outputs.

## Recorded results
The committed `data/analysis_summary.json` reports:

| Metric | Value |
|---|---:|
| Rows read | 6,480 |
| Rows used for returns | 6,479 |
| BTC–ETH return correlation | 0.518 |
| ETH return beta relative to BTC | 0.821 |
| Regression intercept | 0.001052 |

These are recorded pipeline outputs, not independently reproduced results.

## Repository structure
- `dags/analysis.py`: ETL and analysis DAG
- `data/`: inputs and analysis output
- `.devcontainer/`: Docker-based development setup
- `config/`: Airflow configuration

## Reproduction and limitations
Use the included Docker Compose configuration, configure the Airflow PostgreSQL connection, and trigger the pipeline DAG. Review local environment files and logs for sensitive information before sharing. Verify repeat-run behavior and duplicate prevention before adapting this demonstration to production.

## Technologies
Apache Airflow, PostgreSQL, Python, pandas, NumPy, Docker.

# E-Commerce Data Pipeline & Analytics Warehouse

An end-to-end **local batch data-engineering portfolio project** that generates synthetic e-commerce transactions, loads them into PostgreSQL, validates and transforms them into a dimensional warehouse, orchestrates the workflow with Apache Airflow, and exposes reporting data to Power BI.

This repository is intended for learning and portfolio demonstration. It is not a production deployment and does not use live customer data.

## Table of contents

- [Business problem](#business-problem)
- [Architecture](#architecture)
- [Technology stack](#technology-stack)
- [What the pipeline does](#what-the-pipeline-does)
- [Repository layout](#repository-layout)
- [Run locally on Windows](#run-locally-on-windows)
- [Connect Power BI](#connect-power-bi)
- [Verify the results](#verify-the-results)
- [Troubleshooting](#troubleshooting)
- [Stop the services](#stop-the-services)
- [Testing and verification boundaries](#testing-and-verification-boundaries)
- [Engineering decisions](#engineering-decisions)

## Business problem

Analytics teams need reliable sales, customer, product, and order metrics. Raw transactional data can contain duplicate customers, missing values, invalid quantities, and broken customer or product references.

This project creates a reproducible synthetic dataset containing those quality issues, identifies them in staging, applies transformation rules, and produces an analytics-ready warehouse for reporting.

## Architecture

```text
Python synthetic data generator
  ├── customers.csv
  ├── products.csv
  ├── orders.csv
  └── order_items.csv
          |
          v
Apache Airflow DAG: ecommerce_etl
  1. validate_source
  2. load_staging
  3. validate_staging
  4. transform_dimensions
  5. load_fact_sales
  6. validate_warehouse
          |
          v
PostgreSQL database: ecommerce_dw
  ├── staging schema
  │     ├── stg_customers
  │     ├── stg_products
  │     ├── stg_orders
  │     └── stg_order_items
  │
  └── analytics schema
        ├── dim_customer
        ├── dim_product
        ├── dim_date
        ├── fact_sales
        └── reporting views
          |
          v
Power BI report
  ├── Executive Sales Dashboard
  ├── Customer & Product Analysis
  └── Data Quality & Pipeline Monitoring
```

**Responsibilities of the main tools**

| Tool | Responsibility |
|---|---|
| Python, Pandas, NumPy | Generate deterministic synthetic source data |
| Apache Airflow | Schedule/trigger tasks, manage dependencies, retries, and task logs |
| PostgreSQL 16 | Store staging data, dimensional tables, fact records, and reporting views |
| SQL | Validate, transform, and reconcile data |
| Docker Compose | Run PostgreSQL and Airflow locally |
| Power BI Desktop | Connect to PostgreSQL and visualize warehouse data |

Airflow orchestrates the pipeline; it is not the business-data warehouse. Power BI connects to PostgreSQL, not to Airflow.

## Technology stack

| Area | Tools |
|---|---|
| Data generation | Python, Pandas, NumPy |
| Database | PostgreSQL 16 |
| Orchestration | Apache Airflow 2.9.2 |
| Database adapter | Psycopg2 |
| Infrastructure | Docker Desktop, Docker Compose |
| Reporting | Microsoft Power BI Desktop |
| Tests / CI | Pytest, GitHub Actions |

## What the pipeline does

### 1. Generate synthetic data

Run `src/generate_data.py` to create four CSV files under `data/raw/`:

| File | Contents |
|---|---|
| `customers.csv` | Customer details and locations |
| `products.csv` | Product names, categories, and prices |
| `orders.csv` | Orders, customers, dates, payment methods, and statuses |
| `order_items.csv` | Products in each order, quantities, and unit prices |

The generator uses a fixed random seed so that the test data is reproducible. The current pipeline expects these generated row counts:

| Source table | Expected rows |
|---|---:|
| Customers after anomaly injection | 2,015 |
| Products | 100 |
| Orders | 10,000 |
| Order items | 21,968 |

The generator deliberately introduces data-quality scenarios:

- 15 duplicate customer rows
- 15 missing customer cities
- 2 missing product prices
- 60 missing payment methods
- 50 orders with orphan customer IDs
- 120 order items with orphan product IDs
- 150 order items with zero or negative quantities

These records are synthetic and do not contain real customer personal data.

### 2. Initialize PostgreSQL

The SQL file `sql/00_create_warehouse.sql` creates the `staging` and `analytics` schemas and the eight tables required by the DAG. **Run this initialization script before triggering the Airflow DAG on a new database.** Docker starts PostgreSQL, but it does not automatically create these project tables.

### 3. Orchestrate the ETL with Airflow

The DAG is defined in `airflow/dags/ecommerce_etl.py`. It executes six tasks in this order:

| Task | Purpose |
|---|---|
| `validate_source` | Check that all four CSV files exist, are readable, non-empty, and have the expected columns |
| `load_staging` | Load CSV rows into PostgreSQL staging tables and verify row counts |
| `validate_staging` | Check expected injected anomalies and strict data-integrity conditions |
| `transform_dimensions` | Deduplicate customers, replace missing cities with `Unknown`, and build customer, product, and date dimensions |
| `load_fact_sales` | Join valid source records to dimensions, exclude invalid/unmatched records, and calculate sales amounts |
| `validate_warehouse` | Check warehouse row counts, data quality, referential integrity, and source-to-fact reconciliation |

The DAG currently has `schedule_interval=None`, so it is **manually triggered** from the Airflow UI. It is not configured to run automatically every day. Tasks are connected by dependencies, and the DAG configures one retry with a one-minute delay.

### 4. Build the analytics model

The `analytics` schema contains a star-schema model:

- `dim_customer`: descriptive customer attributes
- `dim_product`: descriptive product attributes
- `dim_date`: calendar attributes for order dates
- `fact_sales`: order-item measures and foreign keys to the dimensions

The fact table calculates `sales_amount = quantity * unit_price`. The current pipeline expects 21,603 valid fact rows after filtering invalid quantities and records that cannot be joined to the required dimensions.

### 5. Create reporting views

The SQL view scripts provide reporting datasets for the Power BI data-quality page:

- `vw_data_quality_issues.sql`: counts the known data-quality issues in staging
- `vw_warehouse_reconciliation.sql`: compares valid source rows, quantity, and sales against the fact table
- `vw_warehouse_reconciliation_display.sql`: formats reconciliation metrics for display

These view scripts are **not executed by the Airflow DAG**. Run them separately after a successful ETL run. They use `CREATE OR REPLACE VIEW`, so they can be safely re-applied.

## Repository layout

```text
.
├── .github/workflows/
│   └── tests.yml
├── airflow/
│   └── dags/
│       ├── ecommerce_etl.py
│       └── test_dag.py
├── dashboard/
│   ├── Ecommerce_Sales_Analytics.pbix
│   └── screenshots/
├── data/
│   └── raw/                          # generated CSV files
├── sql/
│   ├── 00_create_warehouse.sql       # creates schemas and warehouse tables
│   ├── vw_data_quality_issues.sql
│   ├── vw_warehouse_reconciliation.sql
│   └── vw_warehouse_reconciliation_display.sql
├── src/
│   └── generate_data.py
├── tests/
│   └── test_data_generation.py
├── .env.example
├── .gitignore
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Run locally on Windows

The commands below use **Windows PowerShell** from the repository root. Docker Desktop must be running.

### Prerequisites

- Git
- Python 3.11 or newer (Python 3.11 is used by the GitHub Actions test workflow)
- Docker Desktop with Docker Compose
- Power BI Desktop (optional, for the reporting step)

### 1. Clone the repository

```powershell
git clone https://github.com/san613deep/E-Commerce-Data-Pipeline-Analytics-Warehouse.git
cd E-Commerce-Data-Pipeline-Analytics-Warehouse
```

If you have already cloned the project, open PowerShell in that existing project folder instead.

### 2. Create a Python virtual environment

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install pandas numpy pytest
```

If PowerShell blocks virtual-environment activation, run this once in the current PowerShell window and activate again:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
```

Airflow and PostgreSQL run in Docker in this setup. You do not need to install or start a separate local Airflow server.

### 3. Configure the local environment

Create your local `.env` file from the example:

```powershell
Copy-Item .env.example .env
notepad .env
```

For this repository's current DAG defaults, use the following local development values:

```dotenv
POSTGRES_DB=ecommerce_dw
POSTGRES_USER=ecommerce_user
POSTGRES_PASSWORD=ecommerce_password
POSTGRES_HOST=postgres
POSTGRES_PORT=5432

AIRFLOW_ADMIN_USERNAME=admin
AIRFLOW_ADMIN_PASSWORD=admin
AIRFLOW_ADMIN_EMAIL=admin@example.com
AIRFLOW_FERNET_KEY=PASTE_A_GENERATED_FERNET_KEY_HERE
```

Generate a valid Fernet key with Python:

```powershell
python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

Copy the generated output into `AIRFLOW_FERNET_KEY` in `.env`, save the file, and keep `.env` private. It is ignored by Git.

**Important credential note:** The current DAG uses `ecommerce_user`, `ecommerce_dw`, and `ecommerce_password` as its fallback PostgreSQL connection settings. The Compose file uses the values in `.env` for the PostgreSQL service and Airflow metadata connection. Keep the PostgreSQL values above aligned with the DAG defaults for this setup. If you change the database username or password, also pass the matching `POSTGRES_*` variables into the Airflow containers and ensure the DAG uses those values.

The Compose file currently creates the Airflow login with username `admin` and the value of `AIRFLOW_ADMIN_PASSWORD`. The example value `admin` is for local development only. Do not expose these default credentials to a network or public server.

### 4. Generate the CSV source data

```powershell
python src/generate_data.py
```

Confirm that the four files exist:

```powershell
Get-ChildItem .\data\raw
```

You should see `customers.csv`, `products.csv`, `orders.csv`, and `order_items.csv`.

### 5. Run the generator unit tests (recommended)

```powershell
python -m pytest tests/ -q
```

These tests verify the deterministic source generator and the documented injected anomalies. They do not start Docker, Airflow, or PostgreSQL and do not test the full ETL workflow.

### 6. Start PostgreSQL and Airflow

From the repository root:

```powershell
docker compose up -d
```

Check the services:

```powershell
docker compose ps
```

Wait until PostgreSQL and the Airflow webserver/scheduler are running and healthy. The Compose file maps:

| Service | Host address |
|---|---|
| PostgreSQL | `localhost:5432` |
| Airflow web UI | `http://localhost:8081` |

Check PostgreSQL readiness:

```powershell
docker compose exec postgres pg_isready -U ecommerce_user -d ecommerce_dw
```

Expected output includes `accepting connections`.

### 7. Create the staging and analytics tables

**Do this before the first Airflow DAG run.** Execute the warehouse initialization script:

```powershell
Get-Content .\sql\00_create_warehouse.sql -Raw |
  docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U ecommerce_user -d ecommerce_dw
```

Verify the schemas:

```powershell
docker compose exec postgres psql -U ecommerce_user -d ecommerce_dw -c "\\dn"
```

You should see `staging` and `analytics` (as well as `public`, which Airflow uses for its metadata tables).

Verify the staging tables:

```powershell
docker compose exec postgres psql -U ecommerce_user -d ecommerce_dw -c "\\dt staging.*"
```

Verify the analytics tables:

```powershell
docker compose exec postgres psql -U ecommerce_user -d ecommerce_dw -c "\\dt analytics.*"
```

The staging schema should contain four tables; the analytics schema should contain three dimensions and one fact table.

### 8. Trigger the Airflow DAG

1. Open [http://localhost:8081](http://localhost:8081).
2. Sign in with username `admin` and the `AIRFLOW_ADMIN_PASSWORD` value from your `.env` file (the example is `admin`).
3. Find the DAG named `ecommerce_etl`.
4. Open it and select **Trigger DAG**.
5. Open **Grid** or **Graph** view and monitor the six tasks.

A successful run should show all six tasks as green:

```text
validate_source
    -> load_staging
    -> validate_staging
    -> transform_dimensions
    -> load_fact_sales
    -> validate_warehouse
```

Click a task and open its **Logs** tab if it fails. Fix the underlying error and trigger a new DAG run; do not manually mark a failed task as successful.

### 9. Create the Power BI reporting views

After the ETL run succeeds, apply each SQL view script. Run these commands from the repository root:

```powershell
Get-Content .\sql\vw_data_quality_issues.sql -Raw |
  docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U ecommerce_user -d ecommerce_dw
```

```powershell
Get-Content .\sql\vw_warehouse_reconciliation.sql -Raw |
  docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U ecommerce_user -d ecommerce_dw
```

```powershell
Get-Content .\sql\vw_warehouse_reconciliation_display.sql -Raw |
  docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U ecommerce_user -d ecommerce_dw
```

### 10. Verify the warehouse before opening Power BI

Run the row-count query:

```powershell
docker compose exec postgres psql -U ecommerce_user -d ecommerce_dw -c "SELECT 'dim_customer' AS table_name, COUNT(*) FROM analytics.dim_customer UNION ALL SELECT 'dim_product', COUNT(*) FROM analytics.dim_product UNION ALL SELECT 'dim_date', COUNT(*) FROM analytics.dim_date UNION ALL SELECT 'fact_sales', COUNT(*) FROM analytics.fact_sales;"
```

Expected results after a successful run:

| Analytics table | Expected rows |
|---|---:|
| `dim_customer` | 2,000 |
| `dim_product` | 100 |
| `dim_date` | 1,465 |
| `fact_sales` | 21,603 |

## Connect Power BI

The Power BI Desktop file is `dashboard/Ecommerce_Sales_Analytics.pbix`.

### Option A: Open and refresh the supplied report

1. Open `dashboard/Ecommerce_Sales_Analytics.pbix` in Power BI Desktop.
2. If Power BI asks for credentials, choose **Database** authentication and enter the local PostgreSQL credentials below.
3. If the report points to a different server/database, open **File → Options and settings → Data source settings** and update the PostgreSQL source.
4. Select **Home → Refresh** after PostgreSQL is running and the ETL and reporting views have completed.

Avoid using **Get Data** repeatedly on an existing report if the same tables are already loaded; this can add duplicate queries/tables to the model.

### Option B: Create a new PostgreSQL connection

1. In Power BI Desktop, choose **Home → Get data → PostgreSQL database**.
2. Enter these connection settings:

| Setting | Value |
|---|---|
| Server | `localhost:5432` |
| Database | `ecommerce_dw` |
| Connectivity mode | Import (recommended for this local portfolio report) |
| Authentication | Basic / Database |
| Username | `ecommerce_user` |
| Password | `ecommerce_password` |
| Encrypted connection | Unchecked for this local development setup |

3. In Navigator, select the objects in the `analytics` schema:
   - `dim_customer`
   - `dim_date`
   - `dim_product`
   - `fact_sales`
   - `vw_data_quality_issues`
   - `vw_warehouse_reconciliation`
   - `vw_warehouse_reconciliation_display`
4. Do not select the `public` Airflow metadata tables. The staging tables are not needed for the main sales report, although they can be loaded separately for exploration.
5. Select **Load**.

Use `localhost:5432` from Power BI on Windows. Inside the Airflow containers, the PostgreSQL service hostname is `postgres`; these addresses are not interchangeable.

The unencrypted option is only for local development. Use properly configured TLS and secure credentials for any remote or production database.

### Suggested report pages

The supplied report is organized into three pages:

1. **Executive Sales Dashboard** — sales by product category, top products, sales over time, and summary metrics.
2. **Customer & Product Analysis** — customer/city performance, product performance, category distribution, and annual sales.
3. **Data Quality & Pipeline Monitoring** — injected data-quality issues and source-to-warehouse reconciliation.

## Verify the results

The current implementation's final warehouse checks expect:

| Measure | Expected result |
|---|---:|
| Customer dimension rows | 2,000 |
| Product dimension rows | 100 |
| Date dimension rows | 1,465 |
| Fact sales rows | 21,603 |
| Distinct orders in fact table | 9,897 |
| Total quantity | 38,017 |
| Total sales amount | 106,439,645.25 |
| Source/fact row difference | 0 |
| Source/fact quantity difference | 0 |
| Source/fact sales difference | 0.00 |

The generated sales amount is a synthetic dataset metric; it should not be interpreted as real business revenue.

## Troubleshooting

### Power BI says the connection was refused

This usually means PostgreSQL is stopped or Windows cannot reach its published port.

```powershell
docker compose ps
docker compose up -d postgres
Test-NetConnection localhost -Port 5432
docker compose exec postgres pg_isready -U ecommerce_user -d ecommerce_dw
```

Confirm that `docker compose ps` shows PostgreSQL as running/healthy and the port mapping includes `0.0.0.0:5432->5432/tcp`. In Power BI, use `localhost:5432`, not `postgres:5432`.

### Power BI Navigator shows Airflow tables under public

That is expected: Airflow stores its own metadata in the `public` schema of the configured database. Expand the `analytics` schema and select the business tables/views there. Do not load the Airflow metadata tables for the report.

### The staging or analytics schema does not exist

Run `sql/00_create_warehouse.sql` using the command in Step 7. Starting Docker alone creates the database, but it does not create these project schemas/tables.

### Airflow says a CSV file is missing

Run `python src/generate_data.py` from the repository root and confirm the four CSV files exist in `data/raw/`. The Compose file mounts this folder read-only into the Airflow containers.

### Airflow reports PostgreSQL authentication failed

Check that the PostgreSQL username/password in `.env` match the DAG's configured PostgreSQL connection settings. With the current DAG defaults, use `ecommerce_user`, `ecommerce_dw`, and `ecommerce_password`. If you customize them, pass the same `POSTGRES_*` variables into the Airflow containers and ensure the DAG reads them.

### The first run fails in transform_dimensions because fact_sales is empty

The dimension task must verify that it leaves the fact table unchanged; it should compare the row count before and after dimension transformation (`post_fact == pre_fact`). The fact table is populated by the next task, `load_fact_sales`. Make sure your checked-out `airflow/dags/ecommerce_etl.py` contains that first-run-safe comparison.

### Airflow web page does not open

The current Compose port mapping is `8081:8080`. Open [http://localhost:8081](http://localhost:8081), and check `docker compose ps` to confirm the webserver is running.

## Stop the services

Stop containers while preserving the PostgreSQL data volume:

```powershell
docker compose down
```

Start them again later with:

```powershell
docker compose up -d
```

To delete the PostgreSQL volume and permanently remove the local database contents, use `docker compose down -v`. **This is destructive** and is not needed for normal shutdown.

## Testing and verification boundaries

- `tests/test_data_generation.py` tests the deterministic synthetic data generator and injected anomaly counts.
- The GitHub Actions workflow runs the data-generator unit tests.
- Those tests do not start PostgreSQL or Airflow and do not verify the complete ETL workflow.
- The full pipeline requires Docker Compose, PostgreSQL, the warehouse initialization script, and a manually triggered Airflow DAG.
- Power BI refresh requires the local PostgreSQL service and the reporting views to be available.
- Describe the project as locally executed and verified only to the extent you have personally run it. It is not a production deployment.

## Engineering decisions

- **Synthetic data:** keeps the project reproducible without publishing real customer data.
- **Staging before transformation:** preserves source records, including injected quality issues, for validation.
- **Dimensional model:** separates descriptive dimensions from measurable sales facts.
- **Quality checks:** make duplicate, missing, invalid, and orphan records visible.
- **Reconciliation:** compares valid source records with the final fact table so row, quantity, and sales differences can be detected.
- **Airflow orchestration:** makes task dependencies, retries, logs, and run history visible.

## Future improvements

- Add database-backed integration tests for staging loads and warehouse transformations.
- Add a disposable PostgreSQL service to CI and verify idempotent reruns.
- Move the DAG's PostgreSQL connection settings fully to environment-based configuration.
- Parameterize local credentials and use secure secrets outside local development.
- Add data contracts and explicit schema-version handling.

## License

See the repository license file, if present, for reuse terms.

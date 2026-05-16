# Construction Safety Monitoring — ETL + Airflow Pipeline

## Project Structure
```
construction_safety_pipeline/
├── dags/
│   └── worker_safety_weekly_dag.py    ← Airflow DAG (8 tasks)
├── plugins/
│   ├── worker_data_collector.py       ← Raw data ingestion / simulation
│   ├── etl_pipeline.py                ← Extract → NA check → Transform → Load
│   ├── safety_regression.py           ← LinearRegression train + predict
│   └── report_generator.py            ← HTML weekly safety report builder
├── data/                              ← Auto-created at runtime
├── reports/                           ← Weekly HTML reports output here
├── local_test_runner.py               ← Run full pipeline WITHOUT Airflow
└── requirements.txt
```

## ETL + Pipeline Flow

```
collect_worker_data
       │
  check_na_values  ──(NA% > 20%)──► data_quality_failed ✗
       │
  run_etl_pipeline          ← clean NAs, type-cast, engineer features
       │
  train_regression_model    ← sklearn LinearRegression pipeline
       │
  generate_predictions      ← risk_score per record, flag high-risk workers
       │
  aggregate_weekly_metrics  ← KPIs, zones, daily trend, top-5 at-risk
       │
  generate_html_report      ← full HTML safety report
       │
  notify_safety_officer     ← log summary (swap for Email/Slack operator)
```

## NA Handling Strategy

| Column         | Strategy                         |
|----------------|----------------------------------|
| worker_id      | Drop row (can't track without ID)|
| timestamp      | Drop row (can't place in week)   |
| numerics       | Impute with column **median**    |
| categoricals   | Impute with column **mode**      |
| incident_flag  | Re-derived from helmet/vest/risk |

If the raw NA rate exceeds 20%, the pipeline branches to `data_quality_failed`
and halts gracefully instead of producing a corrupted report.

## Quick Start (local, no Airflow)
```bash
pip install -r requirements.txt
python local_test_runner.py
# Report appears in: reports/safety_report_YYYY-MM-DD.html
```

## Deploying to Airflow
```bash
# Copy dags/ and plugins/ into your Airflow home
cp -r dags/* $AIRFLOW_HOME/dags/
cp -r plugins/* $AIRFLOW_HOME/plugins/
# DAG: worker_safety_weekly_report  (runs every Monday at 06:00)
```

## Airflow Schedule
`0 6 * * 1` — Every Monday at 06:00 (reports on the previous 7 days)

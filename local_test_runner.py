"""
local_test_runner.py
--------------------
Run the full ETL + Regression pipeline locally (no Airflow required).
Use this to verify everything works before deploying to Airflow.

Usage:
    python local_test_runner.py
"""

import json
import sys
import logging
from pathlib import Path

logging.basicConfig(level=logging.INFO, format="%(levelname)s | %(message)s")
logger = logging.getLogger(__name__)

# ── Add plugins to path ───────────────────────────────────────────────────────
sys.path.insert(0, str(Path(__file__).parent / "plugins"))

from worker_data_collector import generate_weekly_data
from etl_pipeline           import run_etl, extract
from safety_regression      import train, predict, aggregate_weekly
from report_generator       import generate_html_report

BASE    = Path(__file__).parent
DATA    = BASE / "data"
REPORTS = BASE / "reports"

def main():
    print("\n" + "="*65)
    print("  Construction Safety Monitoring — Full Pipeline Test Run")
    print("="*65 + "\n")

    # ── Step 1: Generate synthetic raw data ──────────────────────────────
    print("▶ STEP 1: Collecting worker detection data …")
    raw_csv = generate_weekly_data(DATA / "workers_raw.csv", n_workers=30, days=7)

    # ── Step 2: NA check ──────────────────────────────────────────────────
    print("\n▶ STEP 2: Checking NA values …")
    _, na_report = extract(raw_csv)
    print(f"   Total records : {na_report['total_records']}")
    print(f"   NA count      : {na_report['total_na']} ({na_report['na_pct']}%)")
    print(f"   Cols with NA  : {na_report['columns_with_na']}")
    (DATA / "na_report.json").write_text(json.dumps(na_report, indent=2))

    if na_report["na_pct"] > 20:
        print(f"\n❌  NA rate {na_report['na_pct']}% exceeds 20% threshold — pipeline would halt.")
        return

    print("   ✅ NA rate within acceptable threshold.")

    # ── Step 3: ETL ───────────────────────────────────────────────────────
    print("\n▶ STEP 3: Running ETL pipeline …")
    df_clean, _ = run_etl(raw_csv, DATA / "workers_clean.csv", DATA / "na_report.json")
    print(f"   Clean records : {len(df_clean)}")
    print(f"   Remaining NAs : {df_clean.isna().sum().sum()}")
    print(f"   Columns       : {list(df_clean.columns)}")

    # ── Step 4: Train model ───────────────────────────────────────────────
    print("\n▶ STEP 4: Training Linear Regression model …")
    metrics = train(DATA / "workers_clean.csv", DATA / "safety_model.pkl")
    (DATA / "model_metrics.json").write_text(json.dumps(metrics, indent=2))
    print(f"   MAE  : {metrics['mae']}")
    print(f"   RMSE : {metrics['rmse']}")
    print(f"   R²   : {metrics['r2']}")

    # ── Step 5: Predict ───────────────────────────────────────────────────
    print("\n▶ STEP 5: Generating predictions …")
    df_pred = predict(
        DATA / "workers_clean.csv",
        DATA / "safety_model.pkl",
        DATA / "predictions.csv",
    )
    high_risk_count = int(df_pred["predicted_high_risk"].sum())
    print(f"   Total predictions     : {len(df_pred)}")
    print(f"   Predicted high-risk   : {high_risk_count}")

    # ── Step 6: Aggregate ─────────────────────────────────────────────────
    print("\n▶ STEP 6: Aggregating weekly metrics …")
    agg = aggregate_weekly(DATA / "predictions.csv", DATA / "weekly_metrics.json")
    s   = agg["site_summary"]
    print(f"   Period            : {s['week_start']} → {s['week_end']}")
    print(f"   Unique workers    : {s['unique_workers']}")
    print(f"   Incidents         : {s['total_incidents']} ({s['incident_rate_pct']}%)")
    print(f"   Avg risk score    : {s['avg_risk_score']}")
    print(f"   PPE compliance    : {s['overall_compliance_pct']}%")
    print(f"   Top-5 at-risk: {[w['worker_id'] for w in agg['top5_at_risk']]}")

    # ── Step 7: Generate HTML report ──────────────────────────────────────
    print("\n▶ STEP 7: Generating HTML safety report …")
    from datetime import datetime
    ds = datetime.now().strftime("%Y-%m-%d")
    report_path = generate_html_report(
        DATA / "weekly_metrics.json",
        metrics,
        REPORTS / f"safety_report_{ds}.html",
    )
    print(f"   Report saved → {report_path}")

    print("\n" + "="*65)
    print("  ✅ Pipeline completed successfully!")
    print(f"  📄 Open the report: {report_path}")
    print("="*65 + "\n")


if __name__ == "__main__":
    main()

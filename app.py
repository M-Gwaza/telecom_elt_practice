# app.py

import streamlit as st
import pandas as pd

st.set_page_config(
    page_title="Telecom Revenue Assurance Platform",
    layout="wide"
)

# =========================
# SIDEBAR
# =========================
st.sidebar.title("Leakage Detection")

page = st.sidebar.radio(
    "Navigation",
    [
        "Overview",
        "ELT Architecture",
        "Data Ingestion",
        "Data Warehousing",
        "Data Transformation",
        "Pipeline Demo",
        "Power BI Visuals",
        "Model Development"
    ]
)

# =========================
# CUSTOM CSS
# =========================
st.markdown("""
<style>
.block-container {
    padding-top: 2rem;
}

.card {
    background-color: #ffffff;
    padding: 20px;
    border-radius: 12px;
    margin-bottom: 20px;
    box-shadow: 0 2px 6px rgba(0,0,0,0.08);
}

.kpi {
    padding: 20px;
    border-radius: 10px;
    background: #f4f6f9;
    text-align: center;
    font-size: 20px;
    font-weight: bold;
}
</style>
""", unsafe_allow_html=True)

# =========================
# OVERVIEW
# =========================
if page == "Overview":

    st.title("Telecom Revenue Assurance Platform")

    st.image("media/Airflow_data_pipeline.png", use_container_width=True)

    st.markdown("## Business Problem")

    st.markdown("""
1. Customers generate telecom usage such as calls, SMS, and data sessions.
2. Operational systems estimate the expected revenue from this usage.
3. The billing platform records the actual billed revenue.
4. Differences between expected and actual revenue make it difficult to detect revenue leakage.
""")

    st.markdown("## Proposed Solution")

    st.markdown("""
1. Develop an end-to-end ELT pipeline.
2. Implement data quality controls.
3. Build analytics and ML models.
4. Create centralized KPI dashboards.
""")

    st.markdown("## Expected Outcomes")

    st.markdown("""
- Revenue leakage detection
- Improved data quality
- High-risk customer identification
- Real-time KPI monitoring
- Interactive dashboards
""")

    st.markdown("## Key Activities")

    col1, col2, col3 = st.columns(3)

    with col1:
        st.info("Data Warehousing")
        st.info("Data Orchestration")

    with col2:
        st.info("Data Quality Assessment")
        st.info("Data Transformation")

    with col3:
        st.info("Big Data Processing")
        st.info("Power BI Dashboard Development")

# =========================
# ELT ARCHITECTURE
# =========================
elif page == "ELT Architecture":

    st.title("ELT Architecture")

    st.subheader("Workflow")

    workflow = """
     
                                   Airflow DAG Orchestration        
                    ──────────────────────────────────────────────────────

                              ┌──────────────────────────────┐
                              │     🟦 1. INITIALIZATION     │
                              │          LAYER               │
                              └──────────────────────────────┘

                              ┌──────────────────────────────┐
                              │ create_mysql_tables_if_not   │
                              │        _exists               │
                              └──────────────────────────────┘
                                            │
                                            ▼
                              ┌──────────────────────────────┐
                              │     🟩 2. INGESTION LAYER    │
                              │          (PYSPARK)           │
                              └──────────────────────────────┘

                              ┌──────────────────────────────┐
                              │ csv_to_mysql_cdr_usage       │
                              │ csv_to_mysql_billing_records │
                              │ csv_to_mysql_tariff_rates    │
                              │ api_to_mysql_finance         │
                              └──────────────────────────────┘
                                            │
                                            ▼
                              ┌──────────────────────────────┐
                              │   🟨 3. DQA PREPARATION      │
                              │           LAYER              │
                              └──────────────────────────────┘

                              ┌──────────────────────────────┐
                              │ truncate_dqa_table_before    │
                              │      data_loading            │
                              └──────────────────────────────┘
                                            │
                                            ▼
                              ┌──────────────────────────────┐
                              │   🟥 4. DATA QUALITY LAYER   │
                              │          (PYSPARK)           │
                              └──────────────────────────────┘

                              ┌──────────────────────────────┐
                              │ dqa_billing_unidentified     │
                              │      _customers              │
                              │ dqa_billing_without_usage    │
                              │ dqa_duplicate_call_id        │
                              │ dqa_invalid_call_type        │
                              │ dqa_invalid_network_node     │
                              │ dqa_late_usage_records       │
                              │ dqa_missing_billing_record   │
                              │ dqa_missing_msisdn           │
                              │ dqa_msisdn_mismatch          │
                              │ dqa_negative_data_usage      │
                              │ dqa_negative_duration        │
                              │ dqa_usage_unidentified       │
                              │      _customers              │
                              └──────────────────────────────┘
                                            │
                                            ▼
                              ┌──────────────────────────────┐
                              │ 🟪 5. DATA TRANSFER LAYER    │
                              │      MYSQL → POSTGRES        │
                              │         (PYSPARK)            │
                              └──────────────────────────────┘

                              ┌──────────────────────────────┐
                              │ mysql_to_postgres_customers  │
                              │ mysql_to_postgres_cdr_usage  │
                              │ mysql_to_postgres_tariff     │
                              │      _rates                  │
                              │ mysql_to_postgres_billing    │
                              │      _records                │
                              └──────────────────────────────┘
                                            │
                                            ▼
                              ┌──────────────────────────────┐
                              │ 🟤 6. MEDALLION TRANSFORM    │
                              │            (DBT)             │
                              └──────────────────────────────┘
                                            │
                                            ▼
                              ┌──────────────────────────────┐
                              │        🥉 BRONZE             │
                              │         STAGING              │
                              └──────────────────────────────┘

                              ┌──────────────────────────────┐
                              │ stg_customers                │
                              │ stg_cdr_usage                │
                              │ stg_billing_records          │
                              │ stg_tariff_rates             │
                              └──────────────────────────────┘
                                            │
                                            ▼
                              ┌──────────────────────────────┐
                              │        🥈 SILVER             │
                              │     BUSINESS LOGIC           │
                              └──────────────────────────────┘

                              ┌──────────────────────────────┐
                              │ int_expected_revenue         │
                              │ int_revenue_reconciliation   │
                              │ feat_customer_behavior       │
                              │ feat_customer_risk           │
                              └──────────────────────────────┘
                                            │
                                            ▼
                              ┌──────────────────────────────┐
                              │         🥇 GOLD              │
                              │     BUSINESS OUTPUT          │
                              └──────────────────────────────┘

                              ┌──────────────────────────────┐
                              │ mart_leakage_kpis            │
                              │ mart_high_risk_accounts      │
                              │ mart_segment_analysis        │
                              │ overbilling_alerts           │
                              │ revenue_leakage_alerts       │
                              │ final_monitoring_model       │
                              └──────────────────────────────┘
                                            │
                                            ▼
                                        🏁 END
"""




    st.code(workflow)

    st.subheader("Key Features")

    features = [
        "Structured ingestion of telecom data",
        "Database-first ingestion layer",
        "Data Quality Assurance checks",
        "dbt layered transformation pipeline",
        "Feature engineering using dbt",
        "PostgreSQL serving layer",
        "Airflow orchestration",
        "Supervised ML models",
        "Unsupervised ML models",
        "Power BI dashboards"
    ]

    for f in features:
        st.markdown(f"- {f}")

    st.subheader("Folder Structure")

    st.code("""
telecom_revenue_assurance/
│
├── dbt/
│   ├── analyses
│   ├── dbt_packages
│   ├── dbt_project.yml
│   ├── logs
│   │   └── dbt.log
│   ├── macros
│   ├── models
│   │   ├── features
│   │   │   ├── feat_customer_behavior.sql
│   │   │   └── feat_customer_risk.sql
│   │   ├── intermediate
│   │   │   ├── int_expected_revenue.sql
│   │   │   └── int_revenue_reconciliation.sql
│   │   ├── marts
│   │   │   ├── mart_high_risk_accounts.sql
│   │   │   ├── mart_leakage_kpis.sql
│   │   │   └── mart_segment_analysis.sql
│   │   ├── monitoring
│   │   │   ├── final_monitoring_model.sql
│   │   │   ├── overbilling_alerts.sql
│   │   │   └── revenue_leakage_alerts.sql
│   │   └── staging
│   │       ├── sources.yaml
│   │       ├── stg_billing_records.sql
│   │       ├── stg_cdr_usage.sql
│   │       ├── stg_customers.sql
│   │       └── stg_tariff_rates.sql
│   ├── README.md
│   ├── seeds
│   │   └── alert_thresholds.csv
│   ├── snapshots
│   ├── target
│   └── tests
│
│
├── datasets/
│   ├── CSV/
│   │   ├── billing_records.csv
│   │   ├── cdr_usage.csv
│   │   ├── customers.csv
│   │   └── tariff_rates.csv
│   │
│   └── JSON/
│       ├── customers.csv
│       └── customers.json
│
│
├── airflow/
│   ├── dags/
│   │
│   ├── database_preparation/
│   │   ├── create_table_if_not_exists.sql
│   │   └── truncate_dqa_tables_before_load.sql
│   │
│   ├── functions/
│   │   ├── send_email_on_success_or_fail.py
│   │   ├── read_csv_to_mysql.py
│   │   ├── read_json_to_mysql.py
│   │   ├── mysql_to_postgres.py
│   │   └── run_dqa.py
│   │
│   └── README.md
│
│
└── README.md
""")

# =========================
# DATA INGESTION
# =========================
elif page == "Data Ingestion":

    st.title("Data Ingestion")

    st.subheader("Data Sources")

    data = {
        "Data Source": ["CSV", "CSV", "CSV", "JSON API"],
        "Name": [
            "cdr_usage",
            "billing_records",
            "tariff_rates",
            "customers"
        ],
        "Columns / Elements": [
            "call_id, msisdn, call_type",
            "bill_id, billed_amount",
            "tariff_plan, rate_per_unit",
            "msisdn, customer_type"
        ]
    }

    df = pd.DataFrame(data)

    st.dataframe(df, use_container_width=True)

    st.code("json-server --watch customers.json --port 3001")

    st.subheader("DQA Results Example")

    dqa = pd.DataFrame({
        "check_category": ["Completeness", "Uniqueness", "Validity"],
        "check_name": [
            "Missing MSISDN",
            "Duplicate Call ID",
            "Invalid Call Type"
        ],
        "status": ["PASS", "FAIL", "FAIL"],
        "issue_count": [0, 100, 85]
    })

    st.dataframe(dqa, use_container_width=True)

    st.subheader("SQL Example")

    st.code("""
SELECT
    'Completeness',
    'Missing MSISDN',
    COUNT(*)
FROM cdr_usage
WHERE msisdn IS NULL;
""", language="sql")

# =========================
# DATA WAREHOUSING
# =========================
elif page == "Data Warehousing":

    st.title("Data Warehousing")

    st.markdown("""
This layer serves as the central analytics warehouse where cleaned and validated data is loaded for downstream analytics.

### Stack

- MySQL → Raw ingestion + DQA
- PostgreSQL → Analytics warehouse
- dbt → Transformation engine
""")

# =========================
# DATA TRANSFORMATION
# =========================
elif page == "Data Transformation":

    st.title("Data Transformation")

    st.markdown("""
The transformation layer is implemented using dbt.
""")

    st.video("media/dbt_doc.webm")

    st.subheader("dbt Models Overview")

    st.markdown("""
### Staging Layer
- stg_customers
- stg_cdr_usage
- stg_billing_records
- stg_tariff_rates

### Intermediate Layer
- int_usage_aggregation
- int_revenue_reconciliation
- int_expected_revenue

### Feature Layer
- fct_customer_features
- fct_usage_features
- fct_revenue_features

### Marts Layer
- fct_actual_revenue
- fct_expected_revenue
- dim_customer
- dim_tariff
""")

# =========================
# PIPELINE DEMO
# =========================
elif page == "Pipeline Demo":

    st.title("Running Pipeline Demo")

    st.video("media/data_pipeline.webm")

# =========================
# POWER BI
# =========================
elif page == "Power BI Visuals":

    st.title("Power BI Dashboard")

    st.subheader("Dashboard Tabs")

    st.markdown("""
- Leakage Analysis
- DQA Issues
""")

    st.subheader("Key Metrics")

    c1, c2, c3, c4 = st.columns(4)

    with c1:
        st.metric("Expected Revenue", "$1.2M")

    with c2:
        st.metric("Billed Revenue", "$1.1M")

    with c3:
        st.metric("Leakage %", "8.5%")

    with c4:
        st.metric("High Risk Accounts", "245")

    st.subheader("Dashboard Images")

    col1, col2 = st.columns(2)

    with col1:
        st.image("media/visual1.jpg", use_container_width=True)

    with col2:
        st.image("media/visual2.jpg", use_container_width=True)

    with open("media/Leakage.pdf", "rb") as pdf:
        st.download_button(
            label="Download PDF",
            data=pdf,
            file_name="Leakage.pdf",
            mime="application/pdf"
        )

# =========================
# MODEL DEVELOPMENT
# =========================
elif page == "Model Development":

    st.title("Model Development")

    st.subheader("Supervised Learning")

    st.markdown("""
- Revenue Leakage Prediction
- Customer Churn Prediction
- Revenue Forecasting
""")

    st.subheader("Unsupervised Learning")

    st.markdown("""
- Customer Segmentation
- Fraud Detection
- Anomaly Detection
""")
# Chicago Crime Incidents: Predictive Analytics & Real-Time Stream Processing

**CIT652 — Advanced Big Data Analytics**

End-to-end big data project on 8.5 million Chicago crime records (2001–present), covering data engineering, machine learning, clustering, and real-time streaming.

---

## Project Overview

| Part | Description | Tools |
|---|---|---|
| 01 | Data Cleaning & Feature Engineering | PySpark |
| 02 | Exploratory Data Analysis | PySpark, Matplotlib, Seaborn |
| 03 | Classification — Arrest Prediction | PySpark MLlib |
| 04 | Clustering — Crime Pattern Grouping | PySpark MLlib |
| 05 | Real-Time Streaming Pipeline | Apache Kafka, Apache Flink |
| 06 | Interactive Dashboard | Python Dash |

---

## Dataset

**Source:** [City of Chicago Open Data Portal — Crimes 2001 to Present](https://data.cityofchicago.org/Public-Safety/Crimes-2001-to-Present/ijzp-q8t2/about_data)

- **Size:** ~8.5 million records, 2.3 GB
- **Scope used:** 2023 subset (~200K records)
- **Key columns:** `Date`, `Primary Type`, `Description`, `Location Description`, `Arrest`, `Domestic`, `Beat`, `District`, `Ward`, `Community Area`, `FBI Code`

---

## Repository Structure

```
Chicago_Crime_prediction/
├── notebooks/
│   ├── 01_data_cleaning.ipynb      # PySpark cleaning & feature engineering
│   ├── 02_eda.ipynb                # EDA & visualizations
│   ├── 03_classification.ipynb     # LR, Decision Tree, Random Forest
│   └── 04_clustering.ipynb         # KMeans with silhouette evaluation
├── scripts/
│   └── dashboard.py               # Dash multi-tab dashboard
├── streaming/
│   ├── producer.py                 # Kafka producer (timestamp-ordered replay)
│   ├── flink_job.py               # PyFlink 5-min tumbling-window aggregation
│   ├── docker-compose.yml         # Kafka + Zookeeper + Kafka UI + Flink
│   └── README.md                  # Streaming setup instructions
├── outputs/
│   ├── figures/                   # 14 generated visualizations
│   └── models/
│       └── classification_results.csv
├── requirements.txt
└── CIT652_Project_2026.docx       # Project specification
```

---

## Setup

### Prerequisites
- [Miniconda](https://docs.conda.io/en/latest/miniconda.html)
- Java 11+ (required for PySpark & Flink)
- Docker & Docker Compose (for streaming part)

### Create Environment

```bash
conda create -n cit652 python=3.11
conda activate cit652
pip install -r requirements.txt
```

### Register Jupyter Kernel

```bash
python -m ipykernel install --user --name=cit652 --display-name="CIT652 (conda)"
jupyter notebook
```

---

## Part 01 — Data Cleaning

Notebook: [notebooks/01_data_cleaning.ipynb](notebooks/01_data_cleaning.ipynb)

- Loads raw CSV with PySpark
- Filters to a single year (`SAMPLE_YEAR = 2023`)
- Drops rows with missing `Date`, `Primary Type`, `District`, `Beat`
- Removes duplicate IDs
- Engineers time features: `hour`, `day_of_week`, `month`, `is_weekend`, `is_night`
- Encodes categoricals with `StringIndexer`
- Saves cleaned data as Parquet (`data/crimes_clean.parquet`)

---

## Part 02 — Exploratory Data Analysis

Notebook: [notebooks/02_eda.ipynb](notebooks/02_eda.ipynb)

All figures saved to `outputs/figures/`:

| # | Figure |
|---|---|
| 01 | Top 15 crime types by incident count |
| 02 | Arrest vs non-arrest distribution |
| 03 | Domestic vs non-domestic distribution |
| 04 | Incidents by hour of day |
| 05 | Incidents by day of week |
| 06 | Incidents by month |
| 07 | Heatmap — hour × day of week |
| 08 | Top 10 districts by incident count |
| 09 | Top 10 community areas |
| 10 | Arrest rate by crime type (stacked bar) |

---

## Part 03 — Classification: Arrest Prediction

Notebook: [notebooks/03_classification.ipynb](notebooks/03_classification.ipynb)

**Goal:** Predict whether a reported incident results in an arrest.

**Features:** `Primary Type`, `Description`, `Location Description`, `Domestic`, `Beat`, `District`, `Ward`, `Community Area`, `FBI Code`, `hour`, `day_of_week`, `month`, `is_weekend`, `is_night`

### Results

| Model | Accuracy | Precision | Recall | F1 | ROC-AUC |
|---|---|---|---|---|---|
| Logistic Regression | 0.8756 | 0.8298 | 0.8756 | 0.8325 | 0.7244 |
| Decision Tree | **0.9228** | **0.9185** | **0.9228** | **0.9120** | 0.3212 |
| Random Forest | 0.9213 | 0.9216 | 0.9213 | 0.9069 | **0.8806** |

> **Best overall:** Decision Tree (highest F1). Random Forest preferred when ROC-AUC matters.

---

## Part 04 — Clustering: Crime Pattern Discovery

Notebook: [notebooks/04_clustering.ipynb](notebooks/04_clustering.ipynb)

**Goal:** Group incidents by crime behavior and context.

**Features:** `Primary Type`, `arrest_flag`, `domestic_flag`, `District`, `Beat`, `Community Area`, `hour`, `is_night`, `is_weekend`

KMeans evaluated for k = 3–8 using silhouette score. **Best k = 6.**

### Cluster Profiles

| Cluster | Size | Arrest % | Domestic % | Avg Hour | Night % | Profile |
|---|---|---|---|---|---|---|
| 0 | 111,378 | 0% | 0% | 14.9 | 9% | General daytime non-domestic |
| 1 | 40,663 | 0% | 100% | 12.2 | 33% | Domestic incidents (no arrest) |
| 2 | 25,680 | 99.6% | 0% | 14.2 | 21% | High-arrest non-domestic crimes |
| 3 | 38,881 | 0.7% | 0% | 1.7 | 100% | Nighttime incidents |
| 4 | 6,331 | 100% | 100% | 11.6 | 41% | Domestic arrests |
| 5 | 40,415 | 0% | 0% | 15.5 | 12% | Daytime non-arrest incidents |

---

## Part 05 — Real-Time Streaming

Scripts: [streaming/](streaming/)

### Architecture

```
CSV Data → Kafka Producer → [crime-events-raw] → Flink Job → [5-min window aggregates]
                                                              → outputs/streaming/
```

### Start the pipeline

```bash
# 1. Start infrastructure
cd streaming
docker compose up -d
# Kafka UI → http://localhost:8080
# Flink UI → http://localhost:8081

# 2. Run producer (terminal 1)
conda activate cit652
python streaming/producer.py --speed 500

# 3. Run Flink job (terminal 2)
conda activate cit652
python streaming/flink_job.py
```

**Flink aggregates per 5-min window per district:**
- Total incidents
- Arrest count & rate
- Domestic incident count

---

## Part 06 — Dashboard

Script: [scripts/dashboard.py](scripts/dashboard.py)

```bash
conda activate cit652
python scripts/dashboard.py
# Open → http://localhost:8050
```

**Tabs:**
- **EDA** — all 10 visualizations
- **Classification** — model comparison chart, metrics table, feature importance
- **Clustering** — silhouette plot, cluster sizes, rate profiles, summary table
- **Streaming** — live window aggregates (populated after running the streaming pipeline)

---

## Sample Visualizations

<table>
  <tr>
    <td><img src="outputs/figures/01_crime_types.png" width="400"/></td>
    <td><img src="outputs/figures/07_heatmap_dow_hour.png" width="400"/></td>
  </tr>
  <tr>
    <td><img src="outputs/figures/11_model_comparison.png" width="400"/></td>
    <td><img src="outputs/figures/14_cluster_profiles.png" width="400"/></td>
  </tr>
</table>

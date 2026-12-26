<div align="center">

# 🚕 NYC Taxi Trip Analytics using Apache Spark

[![Python](https://img.shields.io/badge/Python-3.10+-1b2230?style=flat-square&logo=python&logoColor=ff7a45)](https://www.python.org/downloads/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.5-1b2230?style=flat-square&logo=apachespark&logoColor=ff7a45)](https://spark.apache.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-1b2230?style=flat-square&labelColor=d9541e)](https://opensource.org/licenses/MIT)

A big data processing pipeline built with **PySpark** to analyze millions of New York City taxi trips. This project demonstrates distributed data processing, functional transformations, SQL-based declarative analytics, and performance optimization techniques using Apache Spark.

[Features](#features) · [Dataset](#dataset) · [Workflow](#architecture--workflow) · [Getting started](#getting-started) · [Key findings](#key-findings) · [Screenshots](#screenshots)

</div>

| ~3 million | 10 | 11.68x |
|:---:|:---:|:---:|
| records, January 2024 | distinct SQL queries | speedup from `.cache()` |

## Features

| Feature | What it does |
|:--|:--|
| **Data Ingestion & Cleaning** | Processing raw `.parquet` files from the official NYC TLC dataset. |
| **Spark Transformations** | Utilizing PySpark DataFrame APIs (`filter`, `select`, `withColumn`, `groupBy`, `join`, `repartition`) for feature engineering and aggregation. |
| **Declarative Analytics (Spark SQL)** | Executing ANSI SQL queries against distributed DataFrames to uncover business insights (e.g., peak hours, longest trips, revenue by vendor). |
| **Advanced Analytics** | Implementing Window Functions (`row_number`, `rank`, `dense_rank`) for partitioned ranking (e.g., top-revenue trips per pickup location). |
| **Performance Optimization** | Benchmarking Spark's in-memory caching (`.cache()`) and analyzing physical execution plans (`explain()`). |
| **Cluster Monitoring** | Tracking job execution, stage boundaries, shuffle reads/writes, and DAG visualization via the Spark Web UI. |

## Dataset

| Item | Details |
|:--|:--|
| **Source** | [NYC Taxi and Limousine Commission (TLC)](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) |
| **Data File** | Yellow Taxi Trip Records, January 2024 |
| **Format** | Apache Parquet |
| **Size** | ~3 million records / ~50 MB compressed |

## Architecture & Workflow

1. **Initialization:** A SparkSession is established with local mode execution (`local[*]`).
2. **Load & Schema Inference:** Parquet metadata is used to infer the dataframe schema without scanning the entire file.
3. **Data Quality Pipeline:** Removal of negative fares, zero-distance trips, and nulls in critical columns.
4. **Feature Engineering:** Calculation of trip durations (minutes) and cost-per-mile metrics.
5. **Analytics Execution:** Running 10 distinct SQL queries and window function aggregations.
6. **Result Extraction:** Collecting distributed results back to the driver node for reporting.

## Getting Started

### Prerequisites

- Python 3.8+
- Java 8 or 11 (required for Spark)
- `pip` package manager

### Installation

1. Clone this repository:
   ```bash
   git clone https://github.com/ZentaCros/pyspark-taxi-analysis.git
   cd pyspark-taxi-analysis
   ```

2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

3. Download the Dataset:
   Download the [January 2024 Yellow Taxi Parquet file](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet) and place it in the project root directory.

### Execution

Run the Python script directly:
```bash
python nyc_taxi_spark.py
```

Or open the Jupyter Notebook for interactive execution:
```bash
jupyter notebook nyc_taxi_analysis.ipynb
```

## Key Findings

- **Caching Performance:** Implementing `.cache()` before heavy aggregations yielded an **11.68x speedup** (execution time dropped from ~10.5 seconds to ~0.9 seconds).
- **Peak Demand:** Pickup volume peaks consistently between 5:00 PM and 7:00 PM (rush hour).
- **Vendor Dominance:** Creative Mobile Technologies (CMT) handled a significantly larger volume of the highest-revenue long-distance trips compared to VeriFone Inc.
- **Payment Trends:** Credit cards accounted for the vast majority of payments, consistently driving higher average tips compared to cash.

<table>
<tr>
<td width="50%"><img src="assets/performance.png" alt="Caching benchmark in the notebook"></td>
<td width="50%"><img src="assets/performance_2.png" alt="Caching benchmark in the notebook"></td>
</tr>
</table>

## Screenshots

<details>
<summary><b>Setup, schema and cleaning</b></summary>

| | |
|:--:|:--:|
| <img src="assets/spark_config.png" alt="Spark configuration"><br><sub>Spark configuration</sub> | <img src="assets/schema.png" alt="Schema"><br><sub>Schema</sub> |
| <img src="assets/first_20_rows.png" alt="First rows"><br><sub>First rows</sub> | <img src="assets/data_cleaning.png" alt="Data cleaning"><br><sub>Data cleaning</sub> |
| <img src="assets/eda_results.png" alt="EDA results"><br><sub>EDA results</sub> | |

</details>

<details>
<summary><b>Spark transformations</b></summary>

| | |
|:--:|:--:|
| <img src="assets/transform_1_filter.png" alt="filter"><br><sub><code>filter</code></sub> | <img src="assets/transform_2_select.png" alt="select"><br><sub><code>select</code></sub> |
| <img src="assets/transform_3_withColumn.png" alt="withColumn"><br><sub><code>withColumn</code></sub> | <img src="assets/transform_4_orderBy.png" alt="orderBy"><br><sub><code>orderBy</code></sub> |
| <img src="assets/transform_5_drop.png" alt="drop"><br><sub><code>drop</code></sub> | <img src="assets/transform_6_distinct.png" alt="distinct"><br><sub><code>distinct</code></sub> |
| <img src="assets/transform_7_groupBy.png" alt="groupBy"><br><sub><code>groupBy</code></sub> | <img src="assets/transform_8_join.png" alt="join"><br><sub><code>join</code></sub> |
| <img src="assets/transform_9_alias.png" alt="alias"><br><sub><code>alias</code></sub> | <img src="assets/transform_10_repartition.png" alt="repartition"><br><sub><code>repartition</code></sub> |

</details>

<details>
<summary><b>Spark SQL queries</b></summary>

| | |
|:--:|:--:|
| <img src="assets/sql_q1.png" alt="SQL query 1"><br><sub>Query 1</sub> | <img src="assets/sql_q2.png" alt="SQL query 2"><br><sub>Query 2</sub> |
| <img src="assets/sql_q3.png" alt="SQL query 3"><br><sub>Query 3</sub> | <img src="assets/sql_q4.png" alt="SQL query 4"><br><sub>Query 4</sub> |
| <img src="assets/sql_q5.png" alt="SQL query 5"><br><sub>Query 5</sub> | <img src="assets/sql_q6.png" alt="SQL query 6"><br><sub>Query 6</sub> |
| <img src="assets/sql_q7.png" alt="SQL query 7"><br><sub>Query 7</sub> | <img src="assets/sql_q8.png" alt="SQL query 8"><br><sub>Query 8</sub> |
| <img src="assets/sql_q9.png" alt="SQL query 9"><br><sub>Query 9</sub> | <img src="assets/sql_q10.png" alt="SQL query 10"><br><sub>Query 10</sub> |

</details>

<details>
<summary><b>Window functions</b></summary>

| | | |
|:--:|:--:|:--:|
| <img src="assets/window_row_number.png" alt="row_number"><br><sub><code>row_number</code></sub> | <img src="assets/window_rank.png" alt="rank"><br><sub><code>rank</code></sub> | <img src="assets/window_dense_rank.png" alt="dense_rank"><br><sub><code>dense_rank</code></sub> |

</details>

<details>
<summary><b>Spark Web UI and execution plan</b></summary>

| | |
|:--:|:--:|
| <img src="assets/jobs.png" alt="Jobs"><br><sub>Jobs</sub> | <img src="assets/stages.png" alt="Stages"><br><sub>Stages</sub> |
| <img src="assets/storage.png" alt="Storage"><br><sub>Storage</sub> | <img src="assets/executors.png" alt="Executors"><br><sub>Executors</sub> |
| <img src="assets/explain_plan.png" alt="Physical plan from explain()"><br><sub><code>explain()</code></sub> | |

</details>

## License

This project is licensed under the MIT License. See the `LICENSE` file for details.

<br>

<sub>*Developed by Muhammad Hamza Azeem as part of the Big Data Analytics (DS-313) coursework at GIFT University.*</sub>

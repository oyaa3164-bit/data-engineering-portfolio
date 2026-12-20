# Sales ETL Pipeline

A Python ETL (Extract, Transform, Load) pipeline that processes raw sales data, cleans it and loads it into a SQLite database.

## What This Project Does

1. **Extract** - Simulates pulling raw sales data (representing data from a company's order system)
2. **Transform** - Cleans the data by:
   - Standardizing inconsistent text formatting (e.g. "laptop" vs "Laptop")
   - Filling missing values (quantity, dates)
   - Removing incomplete records
   - Calculating total sale amounts 
3. **Load** - Saves the cleaned data into a SQLite database for further analysis

## Tech Stack

- **Python** - core scripting language
- **Pandas** - data cleaning and transformation
- **SQLAlchemy** - database connection and loading
- **Python's `logging` module** - tracking pipeline execution

## How to Run It

```bash
pip install pandas sqlalchemy
python etl_pipeline.py

---

## Orchestration with Apache Airflow

This pipeline has also been converted into an Airflow DAG (`sales_pipeline`) so it runs automatically on a daily schedule instead of being started by hand. The DAG file is `sales_dag.py`.


### How the DAG works

- **extract**: builds the raw sales data and passes it to the next task.
- **transform**: standardizes product and region names, fills missing quantities, and converts order dates.
- **load**: saves the cleaned data into a SQLite table called `sales_clean`.

### Running the Airflow version

In Ubuntu, run `source ~/airflow-env/bin/activate` and then `airflow standalone`. Open `localhost:8080`, switch on `sales_pipeline`, and click Trigger. All three tasks (extract, transform, load) should turn green. 
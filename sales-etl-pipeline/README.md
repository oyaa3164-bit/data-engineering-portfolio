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


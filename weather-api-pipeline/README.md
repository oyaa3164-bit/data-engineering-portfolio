# Weather API ETL Pipeline
 A Python ETL pipeline that pulls live weather data from a public API for multiple cities, transforms it and stores it as historical data in a SQLite database.

## What This Project Does

1. **Extract** - Pulls live current weather data from the Open-Meteo API for multiple cities (London, New York, Tokyo)
2. **Transform** - Cleans the data by:
   - Rounding temperature and windspeed values
   - Converting timestamps to proper datetime format
   - Categorizing temperature into Hot/Mild/Cold
3. **Load** - Appends each run's data into a SQLite database, building a historical record over time

## Tech Stack

- **Python** - core scripting language
- **Requests** - calling the weather API
- **Pandas** - data transformation
- **SQLAlchemy** - database connection and loading
- **Python's `logging` module** - tracking pipeline execution

## How to Run It

```bash
pip install requests pandas sqlalchemy
python weather_pipeline.py



## Orchestration with Apache Airflow


This pipeline has since been extended to run as an automated, scheduled Airflow DAG ('weather_pipeline'), rather than being triggered manually.

- **extract**: Calls the Open-Meteo API with error handling ('try/except', 'raise_for_status()'), and passes the raw response downstream via XCom.
- **transform**: Pulls the raw data via XCom and reshapes it into a clean schema.
- **load**: Pulls the transformed data via XCom and logs/stores it.

Pipeline activity is tracked using Python's 'logging' module (visible in Airflow's log viewer), and the DAG runs automatically on a daily schedule.

### Running the Airflow version

```bash
source ~/airflow-env/bin/activate
airflow standalone

Then open 'localhost:8080', log in, and trigger 'weather_pipeline' from the DAGs list.



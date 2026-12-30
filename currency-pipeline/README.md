# Currency Exchange Rate Pipeline

A daily data pipeline, orchestrated with Apache Airflow, that collects the US dollar exchange rates for the euro, British pound and Ghana cedi from the free Frankfurter API and stores them in a SQLite database, building up a history over time.

## How it works

- **Extract:** calls the Frankfurter API (no API key needed) and gets the latest rates for EUR, GBP and GHS.
- **Transform:** cleans the currency codes, rounds the rates to 4 decimal places and adds a `fetched_at` timestamp.
- **Validate:** checks that EUR, GBP and GHS are all present and that every rate is a positive number. If a check fails, the task fails and nothing is saved.
- **Load:** saves the new rates into a SQLite table called `exchange_rates`, skipping any rate that is already stored for that date and currency.

## Handling duplicate data

Running the pipeline more than once should not create duplicate rows. Before saving, the load step reads the dates and currency pairs already stored in the table and keeps only the rows that are new. This makes the pipeline safe to re-run.

## Tools used

- Python and pandas
- Apache Airflow (scheduling and orchestration)
- requests (calling the API)
- SQLite and SQLAlchemy (storage)
- Frankfurter API (free exchange rate data)

## Running it

1. Copy `currency_dag.py` into your Airflow `dags` folder.
2. In the `load` function, change the database path to match your machine.
3. Start Airflow and switch on the `currency_pipeline` DAG.
4. Trigger it manually, or let it run on its daily schedule.
5. Look inside the `exchange_rates` table of `currency_etl.db` to see the saved rates.

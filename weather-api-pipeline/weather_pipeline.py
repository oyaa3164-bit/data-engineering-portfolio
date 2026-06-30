import requests
import pandas as pd
from sqlalchemy import create_engine
import logging
from datetime import datetime

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

#Cities we'll track weather for
CITIES = {
    "London": {"lat": 51.5074, "lon": -0.1278},
    " New York": {"lat": 40.7128, "lon": -74.0060},
    "Tokyo": {"lat": 35.6762, "lon": 139.6503}, 
}

def extract_weather_data():
    """Extract live weather data for multiple cities from the API""" 
    logging.info("Starting EXTRACT step...")
    
    weather_records = []
    
    for city, coords in CITIES.items():
        try:
            url = f"https://api.open-meteo.com/v1/forecast?latitude={coords['lat']}&longitude={coords['lon']}&current_weather=true"
            response = requests.get(url)
            data = response.json()

            current = data["current_weather"]

            record = {
                "city": city,
                "date_time": current["time"],
                "temperature": current["temperature"],
                "windspeed": current["windspeed"],  
            }
            weather_records.append(record)
            logging.info(f"Successfully pulled weather for {city}")

        except Exception as e:
            logging.error(f"Failed to pull weather for {city}: {e}")

    df = pd.DataFrame(weather_records)
    logging.info(f"Extracted weather data for {len(df)} cities.")
    return df


def transform_weather_data(df):
    """Clean and transform the weather data"""
    logging.info("Starting TRANSFORM step...")

    try:
        # Round temperature and windspeed for cleaner display
        df["temperature"] = df["temperature"].round(1)
        df["windspeed"] = df["windspeed"].round(1)

        # Convert date_time to proper datetime
        df["date_time"] = pd.to_datetime(df["date_time"])

        # Add a simple weather category based on temperature
        df["temp_category"] = df["temperature"].apply(
            lambda t: "Hot" if t > 25 else ("Cold" if t < 10 else "Mild")
        )

        logging.info(f"Transform complete. {len(df)} rows processed")
        return df

    except Exception as e:
        logging.error(f"Transform step failed: {e}")    
        raise


def load_weather_data(df, db_path="weather_etl.db"):
    """Load weather data into database, appending to history""" 
    logging.info("Starting LOAD step...")
    
    try:
        engine = create_engine(f"sqlite:///{db_path}")
        df.to_sql("weather_history", engine, if_exists="append", index=False)
        logging.info(f"Successfully loaded {len(df)} rows into database")
        return engine

    except Exception as e:
        logging.error(f"Load step failed: {e}")
        raise

def run_pipeline():
    """Run the full weather ETL pipeline"""
    logging.info("=== WEATHER ETL PIPELINE STARTED ===")

    raw_data = extract_weather_data()
    clean_data = transform_weather_data(raw_data)
    engine = load_weather_data(clean_data)

    logging.info("=== WEATHER ETL PIPELINE COMPLETED SUCCESSFULLY ===")
    return clean_data

if __name__ == "__main__":
    run_pipeline()

        


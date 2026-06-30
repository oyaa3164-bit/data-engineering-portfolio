import pandas as pd
import numpy as np
from sqlalchemy import create_engine
import logging
from datetime import datetime

# Set up logging - this records what happens when the pipeline runs
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

def extract_sales_data():
    """Extract raw sales data (simulating data from a company system)"""
    logging.info("Starting EXTRACT step...")
    
    sales_data = {
        "order_id": [101, 102, 103, 104, 105, 106, 107],
        "product": ["Laptop", "Mouse", "Keyboard", "laptop", "Monitor", "Mouse", None],
        "quantity": [1, 3, 2, 1, None, 5, 2],
        "price": [999.99, 25.50, 45.00, 999.99, 250.00, 25.50, 15.00],
        "region": ["North", "south", "East", "North", "West", "South", "East"],
        "order_date": ["2024-01-15", "2024-01-16", "2024-01-16", "2024-01-17", "2024-01-18", None, "2024-01-19"]
    }

    df = pd.DataFrame(sales_data)
    logging.info(f"Extracted {len(df)} rows of sales data")
    return df
    

def transform_sales_data(df):
    """Clean and transform the raw sales data"""
    logging.info("Starting TRANSFORM step...")

    try:
        # Standardize text formatting
        df["product"] = df["product"].str.title()
        df["region"] = df["region"].str.title()

        # Handle missing values
        df["quantity"] = df["quantity"].fillna(1)
        df = df.dropna(subset=["product"])
        
        # Fix missing dates
        df["order_date"] = df["order_date"].ffill()
        
        # Calculate total sale amount
        df["total_amount"] = df["quantity"] * df["price"]

        # Convert order_date to proper datetime
        df["order_date"] = pd.to_datetime(df["order_date"])

        logging.info(f"Transform complete. {len(df)} clean rows remaining")
        return df

    except Exception as e:
        logging.error(f"Transform step failed: {e}")
        raise

def load_sales_data(df, db_path="sales_etl.db"):
    """Load clean data into a database"""
    logging.info("Starting LOAD step...")
    
    try:
        engine = create_engine(f"sqlite:///{db_path}")
        df.to_sql("sales_clean", engine, if_exists="replace", index=False)
        logging.info(f"Successfully loaded {len(df)} rows into database")
        return engine

    except Exception as e:
        logging.error(f"Load step failed: {e}")
        raise

def run_pipeline():
    """Run the full ETL pipeline fron start to finish""" 
    logging.info("ETL PIPELINE STARTED")

    raw_data = extract_sales_data()
    clean_data = transform_sales_data(raw_data)
    engine = load_sales_data(clean_data)

    logging.info("ETL PIPELINE COMPLETED")
    return clean_data

# This runs only whenthe script is executed directly(not when imported)
if __name__ == "__main__":
    run_pipeline()

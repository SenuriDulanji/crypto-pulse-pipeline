from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime, timedelta
import pandas as pd
import os
from io import StringIO
import logging

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# --- 1. CONFIGURATION & ARGS ---
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 4, 29),
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

# --- 2. TASK FUNCTIONS ---

def extract_crypto():
    """Task: Extract data from CoinGecko API"""
    hook = HttpHook(http_conn_id='coingecko_api', method='GET')
    
    api_key = os.getenv('COINGECKO_API_KEY')
    
    # REMOVED '/api/v3' from the start because it's already in the Connection Host
    endpoint = "coins/markets?vs_currency=usd&order=market_cap_desc&per_page=50&page=1"
    
    headers = {"x-cg-demo-api-key": api_key} if api_key else {}
    
    # Airflow will now combine Host + Endpoint correctly
    response = hook.run(endpoint, headers=headers)
    
    if response.status_code == 200:
        return response.json()
    else:
        raise Exception(f"Extract Failed: API returned status {response.status_code}")

def transform_crypto(ti):
    """Task: Parse JSON, Clean, and Standardize"""
    raw_data = ti.xcom_pull(task_ids='extract_crypto_task')
    
    if not raw_data:
        raise ValueError("No data received from extract_crypto_task")

    df = pd.DataFrame(raw_data)
    
    # 1. Select existing columns first
    expected_columns = ['id', 'symbol', 'market_cap_rank', 'current_price', 
        'market_cap', 'total_volume', 'price_change_percentage_24h', 
        'circulating_supply', 'last_updated']
    df = df[expected_columns].copy()

    # 2. Clean nulls using original names
    df = df.dropna(subset=['current_price'])

    # 3. Rename for our DB schema
    df = df.rename(columns={
        'current_price': 'price_usd',
        'last_updated': 'last_updated_at'
    })
    
    # 4. Standardize formats
    df['last_updated_at'] = pd.to_datetime(df['last_updated_at'])
    
    logger.info(f"Transformed {len(df)} rows.")
    return df.to_json(orient='records', date_format='iso')

def validate_data(ti):
    """Task: Data Quality Validation"""
    data = ti.xcom_pull(task_ids='transform_crypto_task')
    if not data:
        raise ValueError("No data found for validation.")
        
    df = pd.read_json(StringIO(data))

    # Validation Checks
    if df.empty:
        raise ValueError("Validation Failed: DataFrame is empty.")

    if df['id'].isnull().any():
        raise ValueError("Validation Failed: Found records with missing IDs.")
    
    # Check if Rank or Volume are negative (which is impossible)
    if (df['market_cap_rank'] <= 0).any():
        raise ValueError("Validation Failed: Invalid Market Cap Rank detected.")

    if (df['price_usd'] <= 0).any():
        raise ValueError("Validation Failed: Found records with zero or negative price.")

    logger.info(f"Validation Successful: {len(df)} records verified.")

def create_table():
    hook = PostgresHook(postgres_conn_id='crypto_pulse_vault')
    hook.run("""
        CREATE TABLE IF NOT EXISTS crypto_prices (
            id TEXT,
            symbol TEXT,
            market_cap_rank INT,
            price_usd NUMERIC,
            market_cap BIGINT,
            total_volume BIGINT,
            price_change_percentage_24h NUMERIC,
            circulating_supply NUMERIC,
            last_updated_at TIMESTAMP,
            PRIMARY KEY (id, last_updated_at)
        );
    """)
def create_comparison_table():
    hook = PostgresHook(postgres_conn_id='crypto_pulse_vault')
    hook.run("""
        CREATE TABLE IF NOT EXISTS crypto_trends (
            id TEXT,
            symbol TEXT,
            price_change_usd NUMERIC,
            rank_change INT,
            trend_type TEXT, -- e.g., 'New Entry', 'Rank Up', 'Rank Down'
            captured_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    """)

def load_to_postgres(ti):
    data = ti.xcom_pull(task_ids='transform_crypto_task')
    df = pd.read_json(StringIO(data))
    
    pg_hook = PostgresHook(postgres_conn_id='crypto_pulse_vault')
    
    with pg_hook.get_conn() as conn:
        with conn.cursor() as cursor:
            for _, row in df.iterrows():
                cursor.execute("""
                    INSERT INTO crypto_prices (
                        id, symbol, market_cap_rank, price_usd, 
                        market_cap, total_volume, price_change_percentage_24h, 
                        circulating_supply, last_updated_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (id, last_updated_at)
                    DO UPDATE SET
                        market_cap_rank = EXCLUDED.market_cap_rank,
                        price_usd = EXCLUDED.price_usd,
                        market_cap = EXCLUDED.market_cap,
                        total_volume = EXCLUDED.total_volume,
                        price_change_percentage_24h = EXCLUDED.price_change_percentage_24h,
                        circulating_supply = EXCLUDED.circulating_supply;
                """, (
                    row['id'], row['symbol'], row['market_cap_rank'], row['price_usd'],
                    row['market_cap'], row['total_volume'], row['price_change_percentage_24h'],
                    row['circulating_supply'], row['last_updated_at']
                ))
            conn.commit()

def compare_historical_data(ti):
    """Task 4.3: Compare current batch with the last batch in DB"""
    # 1. Get Current Data from XCom
    data = ti.xcom_pull(task_ids='transform_crypto_task')
    df_current = pd.read_json(StringIO(data))
    
    pg_hook = PostgresHook(postgres_conn_id='crypto_pulse_vault')
    
    # 2. Get the "Previous" state from Postgres 
    # We look for the most recent timestamp BEFORE the current run
    query = """
        SELECT id, price_usd, market_cap_rank 
        FROM crypto_prices 
        WHERE last_updated_at = (SELECT MAX(last_updated_at) FROM crypto_prices WHERE last_updated_at < %s)
    """
    # Use the timestamp from one of our current records to find 'previous'
    current_ts = df_current['last_updated_at'].iloc[0]
    df_previous = pg_hook.get_pandas_df(query, parameters=(current_ts,))

    if df_previous.empty:
        logger.info("No historical data found for comparison. Skipping.")
        return

    # 3. Merge to find changes
    comparison_df = pd.merge(
        df_current, 
        df_previous, 
        on='id', 
        how='left', 
        suffixes=('_now', '_then')
    )

    trends = []
    for _, row in comparison_df.iterrows():
        # A. Detect New Entries
        if pd.isna(row['price_usd_then']):
            trends.append((row['id'], row['symbol'], 0, 0, 'New Entry'))
            continue

        # B. Calculate Deltas
        price_diff = row['price_usd_now'] - row['price_usd_then']
        rank_diff = int(row['market_cap_rank_then'] - row['market_cap_rank_now']) # Positive = Climbing up
        
        trend_type = 'Stable'
        if rank_diff > 0: trend_type = 'Climbing'
        elif rank_diff < 0: trend_type = 'Falling'

        trends.append((row['id'], row['symbol'], price_diff, rank_diff, trend_type))

    # 4. Store results in the trends table
    with pg_hook.get_conn() as conn:
        with conn.cursor() as cursor:
            cursor.executemany("""
                INSERT INTO crypto_trends (id, symbol, price_change_usd, rank_change, trend_type)
                VALUES (%s, %s, %s, %s, %s)
            """, trends)
            conn.commit()
            
    logger.info(f"Historical comparison complete. Processed {len(trends)} records.")

def generate_quality_report(ti):
    """Task: Post-load summary"""
    pg_hook = PostgresHook(postgres_conn_id='crypto_pulse_vault')
    total_records = pg_hook.get_first("SELECT COUNT(*) FROM crypto_prices")[0]
    avg_price = pg_hook.get_first("SELECT AVG(price_usd) FROM crypto_prices")[0]

    logger.info("--- DATA QUALITY REPORT ---")
    logger.info(f"Total Records in DB: {total_records}")
    logger.info(f"Average Price: ${avg_price:,.2f}" if avg_price else "Average Price: N/A")
    logger.info("---------------------------")

def archive_to_csv(ti):
    """Task: Save a snapshot to local storage"""
    data = ti.xcom_pull(task_ids='transform_crypto_task')
    df = pd.read_json(StringIO(data))

    # Create folder if it doesn't exist
    path = "/usr/local/airflow/include/"
    if not os.path.exists(path):
        os.makedirs(path)

    archive_path = f"{path}crypto_archive_{datetime.now().strftime('%Y%m%d_%H%M')}.csv"
    df.to_csv(archive_path, index=False)
    logger.info(f"Data archived to: {archive_path}")

def on_failure(context):
    logger.error(f"Pipeline failed! Task: {context['task_instance'].task_id}")

# --- 3. DAG DEFINITION ---

with DAG(
    dag_id='crypto_pulse_pipeline',
    default_args=default_args,
    description='ETL pipeline for tracking crypto market data via CoinGecko',
    schedule='0 * * * *',
    catchup=False,
    dagrun_timeout=timedelta(minutes=15),
    tags=['finance', 'research']
) as dag:

    # Define Tasks
    extract = PythonOperator(task_id='extract_crypto_task', python_callable=extract_crypto)
    transform = PythonOperator(task_id='transform_crypto_task', python_callable=transform_crypto)
    validate = PythonOperator(task_id='validate_data_task', python_callable=validate_data)
    create = PythonOperator(task_id='create_table_task', python_callable=create_table)
    create_trend_table = PythonOperator(task_id='create_trend_table_task',python_callable=create_comparison_table)
    load = PythonOperator(task_id='load_crypto_task', python_callable=load_to_postgres)
    compare_data = PythonOperator(task_id='compare_historical_task',python_callable=compare_historical_data)
    report = PythonOperator(task_id='quality_report_task', python_callable=generate_quality_report)
    archive = PythonOperator(task_id='archive_data_task', python_callable=archive_to_csv, trigger_rule=TriggerRule.ALL_DONE)
    failure_task = PythonOperator(task_id='failure_handler_task', python_callable=on_failure, trigger_rule=TriggerRule.ONE_FAILED)

    # --- 4. WORKFLOW DEPENDENCIES ---

# 1. Setup Phase: Ensure all necessary tables exist before moving to ETL
# It's best practice to run these first
[create, create_trend_table] >> extract

# 2. The Core ETL Pipeline
extract >> transform >> validate >> load

# 3. Post-Load Analysis & Maintenance
# These tasks run in parallel once the data is safely in the 'crypto_prices' table
load >> [compare_data, report, archive]

# 4. Failure Management
# If any critical step in the ETL or analysis fails, trigger the failure handler
[extract, transform, validate, load, compare_data] >> failure_task
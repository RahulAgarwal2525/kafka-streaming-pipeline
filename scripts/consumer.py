import json
import logging
import psycopg2
from datetime import datetime
from kafka import KafkaConsumer
from psycopg2.errors import OperationalError

# 1. Configure Production-Grade Logging
# This replaces standard print() statements with formal logs that include timestamps and severity levels
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Database configuration
DB_CONFIG = {
    'dbname': 'streaming_db',
    'user': 'pipeline_user',
    'password': 'super_secret_password',
    'host': 'localhost',
    'port': '5433'
}

def connect_to_db():
    """Attempts to connect to the database with basic error handling."""
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        logger.info("✅ Successfully connected to PostgreSQL!")
        return conn
    except OperationalError as e:
        logger.error(f"❌ Failed to connect to the database. Is Docker running? Error: {e}")
        return None

def process_stream():
    # 2. Initialize Database Connection
    conn = connect_to_db()
    if not conn:
        return # Stop the script if we have no database

    cur = conn.cursor()

    # 3. Initialize Kafka Consumer
    try:
        consumer = KafkaConsumer(
            'live_website_clicks', 
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            api_version=(3, 7, 0)
        )
        logger.info("🎧 Listening for live website clicks... (Press Ctrl+C to stop)")
    except Exception as e:
        logger.error(f"❌ Failed to connect to Kafka. Error: {e}")
        return

    # 4. The Infinite Processing Loop with Error Handling
    try:
        for message in consumer:
            try:
                # Extract data from the Kafka message
                click_data = message.value
                user_id = click_data['user_id']
                page = click_data['page']
                
                # Convert the raw UNIX timestamp into a readable SQL timestamp
                raw_timestamp = click_data['timestamp']
                clicked_at = datetime.fromtimestamp(raw_timestamp).strftime('%Y-%m-%d %H:%M:%S')

                # Prepare and execute the SQL Insert
                insert_query = """
                    INSERT INTO live_website_clicks (user_id, page_visited, clicked_at)
                    VALUES (%s, %s, %s)
                """
                cur.execute(insert_query, (user_id, page, clicked_at))
                
                # We must commit to save the row to the database
                conn.commit()
                
                logger.info(f"💾 Saved click to DB: User {user_id} on {page.upper()}")

            except KeyError as e:
                # If a message arrives with missing data (e.g., no user_id), we catch it 
                # so the script doesn't crash. It just logs the error and moves to the next message.
                logger.warning(f"⚠️ Malformed message received, missing key: {e}. Skipping.")
            except psycopg2.Error as e:
                # If the database throws an error (e.g., column doesn't exist)
                logger.error(f"❌ Database insert failed: {e}")
                conn.rollback() # Undo the failed transaction so we can keep going

    except KeyboardInterrupt:
        logger.info("🛑 Stopping consumer gracefully...")
    finally:
        # Always close connections to prevent memory and network leaks
        if cur:
            cur.close()
        if conn:
            conn.close()
            logger.info("🔒 Database connection closed.")
        if consumer:
            consumer.close()
            logger.info("🔒 Kafka connection closed.")

if __name__ == "__main__":
    process_stream()
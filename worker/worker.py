import os
import json
import logging
import time
from datetime import datetime
from kafka import KafkaConsumer
import pymysql
from nltk.sentiment.vader import SentimentIntensityAnalyzer

logging.basicConfig(level=logging.INFO)

KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:9092')
MYSQL_HOST = os.getenv('MYSQL_HOST', 'localhost')
MYSQL_USER = os.getenv('MYSQL_USER', 'root')
MYSQL_PASSWORD = os.getenv('MYSQL_PASSWORD', 'root_password')
MYSQL_DATABASE = os.getenv('MYSQL_DATABASE', 'feedback_db')

analyzer = SentimentIntensityAnalyzer()

def get_db_connection():
    return pymysql.connect(
        host=MYSQL_HOST,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE
    )

def main():
    logging.info("Starting worker service...")

    # Wait for Kafka to be ready
    consumer = None
    while not consumer:
        try:
            consumer = KafkaConsumer(
                'customer_feedback_events',
                bootstrap_servers=[KAFKA_BROKER],
                auto_offset_reset='earliest',
                enable_auto_commit=False, # We commit manually after successful DB insert
                group_id='sentiment_analyzer_group',
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            logging.info(f"Connected to Kafka broker at {KAFKA_BROKER}")
        except Exception as e:
            logging.warning(f"Failed to connect to Kafka, retrying in 5 seconds... ({e})")
            time.sleep(5)

    for message in consumer:
        try:
            feedback = message.value
            message_id = feedback.get('message_id')
            customer_id = feedback.get('customer_id')
            feedback_text = feedback.get('feedback_text')
            feedback_timestamp = feedback.get('feedback_timestamp')

            if not all([message_id, customer_id, feedback_text, feedback_timestamp]):
                logging.error(f"Malformed message received: {feedback}")
                consumer.commit()
                continue

            # Perform sentiment analysis
            vs = analyzer.polarity_scores(feedback_text)
            if vs['compound'] >= 0.05:
                sentiment = 'positive'
            elif vs['compound'] <= -0.05:
                sentiment = 'negative'
            else:
                sentiment = 'neutral'

            logging.info(f"Processing message {message_id}: sentiment={sentiment}")

            # Store in MySQL (Idempotent: INSERT IGNORE)
            # This handles duplicate messages gracefully
            conn = get_db_connection()
            with conn.cursor() as cursor:
                sql = """
                    INSERT IGNORE INTO feedback_analysis 
                    (message_id, customer_id, feedback_text, sentiment_score, feedback_timestamp, analysis_timestamp)
                    VALUES (%s, %s, %s, %s, %s, %s)
                """
                
                # Convert ISO string to datetime for MySQL
                try:
                    fb_time = datetime.fromisoformat(feedback_timestamp.replace('Z', '+00:00'))
                    # Remove timezone info for MySQL DATETIME
                    fb_time = fb_time.replace(tzinfo=None) 
                except ValueError:
                     logging.error(f"Invalid timestamp in message: {feedback_timestamp}")
                     # Defaulting to now if timestamp parsing fails, or could skip
                     fb_time = datetime.utcnow()
                     
                analysis_time = datetime.utcnow()

                cursor.execute(sql, (message_id, customer_id, feedback_text, sentiment, fb_time, analysis_time))
            conn.commit()
            conn.close()

            # Commit the offset after successful processing
            consumer.commit()
            logging.info(f"Successfully processed and stored message {message_id}")

        except Exception as e:
            logging.error(f"Error processing message: {e}")
            # In a real system, might want to send to a DLQ (Dead Letter Queue) here
            # and potentially NOT commit the offset if it's a transient DB error.
            # For this task, we log the error.

if __name__ == "__main__":
    main()

import os
import uuid
import json
import logging
from datetime import datetime
from flask import Flask, request, jsonify
from kafka import KafkaProducer
import pymysql

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)

KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:9092')
MYSQL_HOST = os.getenv('MYSQL_HOST', 'localhost')
MYSQL_USER = os.getenv('MYSQL_USER', 'root')
MYSQL_PASSWORD = os.getenv('MYSQL_PASSWORD', 'root_password')
MYSQL_DATABASE = os.getenv('MYSQL_DATABASE', 'feedback_db')

# Initialize Kafka Producer
producer = None
try:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    logging.info(f"Connected to Kafka at {KAFKA_BROKER}")
except Exception as e:
    logging.error(f"Failed to connect to Kafka: {e}")

def get_db_connection():
    return pymysql.connect(
        host=MYSQL_HOST,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE,
        cursorclass=pymysql.cursors.DictCursor
    )

@app.route('/health', methods=['GET'])
def health_check():
    return jsonify({"status": "healthy"}), 200

@app.route('/feedback', methods=['POST'])
def submit_feedback():
    data = request.get_json()
    if not data:
        return jsonify({'error': 'Invalid JSON body'}), 400

    if not all(k in data for k in ['customer_id', 'feedback_text', 'timestamp']):
        return jsonify({'error': 'Missing required fields: customer_id, feedback_text, timestamp'}), 400

    try:
        # Validate ISO 8601 timestamp
        datetime.fromisoformat(data['timestamp'].replace('Z', '+00:00'))
    except ValueError:
        return jsonify({'error': 'Invalid timestamp format. Must be ISO 8601'}), 400

    if not producer:
        return jsonify({'error': 'Kafka producer is not available'}), 503

    message_id = str(uuid.uuid4())
    feedback_event = {
        'message_id': message_id,
        'customer_id': data['customer_id'],
        'feedback_text': data['feedback_text'],
        'feedback_timestamp': data['timestamp']
    }

    try:
        producer.send('customer_feedback_events', feedback_event)
        # Flush is not strictly necessary for an async API but helpful here to ensure send is triggered
        producer.flush() 
        return jsonify({'message': 'Feedback received for processing', 'message_id': message_id}), 202
    except Exception as e:
        logging.error(f"Failed to publish message to Kafka: {e}")
        return jsonify({'error': 'Failed to process feedback'}), 500

@app.route('/feedback/<message_id>', methods=['GET'])
def get_feedback(message_id):
    try:
        conn = get_db_connection()
        with conn.cursor() as cursor:
            sql = "SELECT * FROM feedback_analysis WHERE message_id = %s"
            cursor.execute(sql, (message_id,))
            result = cursor.fetchone()
            
        conn.close()
        
        if result:
            # Convert datetime to string for JSON serialization
            result['feedback_timestamp'] = result['feedback_timestamp'].isoformat()
            result['analysis_timestamp'] = result['analysis_timestamp'].isoformat()
            return jsonify(result), 200
        else:
            return jsonify({'error': 'Feedback not found'}), 404
    except Exception as e:
        logging.error(f"Database error: {e}")
        return jsonify({'error': 'Database error'}), 500

@app.route('/feedback', methods=['GET'])
def get_feedback_by_sentiment():
    sentiment = request.args.get('sentiment')
    if not sentiment or sentiment not in ['positive', 'negative', 'neutral']:
        return jsonify({'error': 'Invalid or missing sentiment parameter (positive, negative, neutral)'}), 400

    try:
        page = int(request.args.get('page', 1))
        limit = int(request.args.get('limit', 10))
    except ValueError:
        return jsonify({'error': 'Page and limit must be integers'}), 400

    offset = (page - 1) * limit

    try:
        conn = get_db_connection()
        with conn.cursor() as cursor:
            sql = "SELECT * FROM feedback_analysis WHERE sentiment_score = %s LIMIT %s OFFSET %s"
            cursor.execute(sql, (sentiment, limit, offset))
            results = cursor.fetchall()
            
        conn.close()
        
        for result in results:
            result['feedback_timestamp'] = result['feedback_timestamp'].isoformat()
            result['analysis_timestamp'] = result['analysis_timestamp'].isoformat()
            
        return jsonify({'data': results, 'page': page, 'limit': limit}), 200
    except Exception as e:
        logging.error(f"Database error: {e}")
        return jsonify({'error': 'Database error'}), 500

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)

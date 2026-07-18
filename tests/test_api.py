import unittest
from unittest.mock import patch, MagicMock
import json
import sys
import os

# Add the api directory to the path so we can import app
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'api')))

import app

class TestAPI(unittest.TestCase):
    def setUp(self):
        self.app = app.app.test_client()
        self.app.testing = True

    @patch('app.producer')
    def test_submit_feedback_success(self, mock_producer):
        # Mock the producer so it doesn't actually send to Kafka
        mock_producer.send.return_value = MagicMock()
        mock_producer.flush.return_value = None

        payload = {
            "customer_id": "cust123",
            "feedback_text": "Great service!",
            "timestamp": "2023-10-27T10:00:00Z"
        }
        response = self.app.post('/feedback', data=json.dumps(payload), content_type='application/json')
        
        self.assertEqual(response.status_code, 202)
        data = json.loads(response.data)
        self.assertIn('message_id', data)
        self.assertEqual(data['message'], 'Feedback received for processing')

    def test_submit_feedback_missing_fields(self):
        payload = {
            "customer_id": "cust123"
            # Missing feedback_text and timestamp
        }
        response = self.app.post('/feedback', data=json.dumps(payload), content_type='application/json')
        
        self.assertEqual(response.status_code, 400)
        data = json.loads(response.data)
        self.assertIn('Missing required fields', data['error'])

    def test_submit_feedback_invalid_timestamp(self):
        payload = {
            "customer_id": "cust123",
            "feedback_text": "Great service!",
            "timestamp": "invalid-time"
        }
        response = self.app.post('/feedback', data=json.dumps(payload), content_type='application/json')
        
        self.assertEqual(response.status_code, 400)
        data = json.loads(response.data)
        self.assertIn('Invalid timestamp format', data['error'])

    @patch('app.get_db_connection')
    def test_get_feedback_success(self, mock_get_db_connection):
        # Mock database connection and cursor
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_get_db_connection.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

        from datetime import datetime
        mock_cursor.fetchone.return_value = {
            "message_id": "test-uuid",
            "customer_id": "cust123",
            "feedback_text": "Great service!",
            "sentiment_score": "positive",
            "feedback_timestamp": datetime(2023, 10, 27, 10, 0, 0),
            "analysis_timestamp": datetime(2023, 10, 27, 10, 1, 0)
        }

        response = self.app.get('/feedback/test-uuid')
        
        self.assertEqual(response.status_code, 200)
        data = json.loads(response.data)
        self.assertEqual(data['sentiment_score'], 'positive')
        self.assertEqual(data['customer_id'], 'cust123')

    @patch('app.get_db_connection')
    def test_get_feedback_not_found(self, mock_get_db_connection):
        # Mock database connection and cursor
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_get_db_connection.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        
        mock_cursor.fetchone.return_value = None

        response = self.app.get('/feedback/nonexistent-uuid')
        
        self.assertEqual(response.status_code, 404)
        data = json.loads(response.data)
        self.assertIn('Feedback not found', data['error'])

    @patch('app.get_db_connection')
    def test_get_feedback_by_sentiment(self, mock_get_db_connection):
        # Mock database connection and cursor
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_get_db_connection.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

        from datetime import datetime
        mock_cursor.fetchall.return_value = [
            {
                "message_id": "test-uuid-1",
                "customer_id": "cust123",
                "feedback_text": "Great service!",
                "sentiment_score": "positive",
                "feedback_timestamp": datetime(2023, 10, 27, 10, 0, 0),
                "analysis_timestamp": datetime(2023, 10, 27, 10, 1, 0)
            }
        ]

        response = self.app.get('/feedback?sentiment=positive')
        
        self.assertEqual(response.status_code, 200)
        data = json.loads(response.data)
        self.assertEqual(len(data['data']), 1)
        self.assertEqual(data['data'][0]['sentiment_score'], 'positive')

    def test_get_feedback_by_sentiment_invalid(self):
        response = self.app.get('/feedback?sentiment=invalid_sentiment')
        
        self.assertEqual(response.status_code, 400)
        data = json.loads(response.data)
        self.assertIn('Invalid or missing sentiment parameter', data['error'])

if __name__ == '__main__':
    unittest.main()

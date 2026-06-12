import os
import unittest
import requests

API_URL = os.environ.get("API_URL", "http://localhost:8080")

class TestScoreboardEndpoints(unittest.TestCase):
    
    def test_1_scores_endpoint(self):
        """Verify GET /scores returns 200 OK and 5 valid match states."""
        url = f"{API_URL}/scores"
        try:
            response = requests.get(url, timeout=5)
        except requests.exceptions.ConnectionError:
            self.fail(f"Could not connect to consumer service at {url}. Make sure the docker-compose services are running.")

        self.assertEqual(response.status_code, 200, f"Expected 200 OK, got {response.status_code}")
        
        # Verify JSON body
        try:
            data = response.json()
        except ValueError:
            self.fail("Response body is not valid JSON")
            
        self.assertIsInstance(data, dict, "Expected JSON response to be a dictionary")
        
        # Verify 5 distinct matches are present
        expected_matches = ["match_1", "match_2", "match_3", "match_4", "match_5"]
        for m_id in expected_matches:
            self.assertIn(m_id, data, f"Missing expected match key: {m_id}")
            match_info = data[m_id]
            self.assertIn("teams", match_info, f"Match {m_id} missing 'teams'")
            self.assertIn("score", match_info, f"Match {m_id} missing 'score'")
            self.assertIn("status", match_info, f"Match {m_id} missing 'status'")
            
            # Verify teams list
            self.assertIsInstance(match_info["teams"], list)
            self.assertEqual(len(match_info["teams"]), 2)
            
            # Verify scores list
            self.assertIsInstance(match_info["score"], list)
            self.assertEqual(len(match_info["score"]), 2)
            self.assertIsInstance(match_info["score"][0], int)
            self.assertIsInstance(match_info["score"][1], int)

    def test_2_alerts_endpoint(self):
        """Verify GET /alerts returns 200 OK and a valid list of alert objects."""
        url = f"{API_URL}/alerts"
        try:
            response = requests.get(url, timeout=5)
        except requests.exceptions.ConnectionError:
            self.fail(f"Could not connect to consumer service at {url}.")

        self.assertEqual(response.status_code, 200)
        
        try:
            data = response.json()
        except ValueError:
            self.fail("Response body is not valid JSON")
            
        self.assertIsInstance(data, list, "Expected alerts response to be a list")
        
        # If alerts are populated, verify schema
        if len(data) > 0:
            alert = data[0]
            self.assertIn("eventId", alert)
            self.assertIn("matchId", alert)
            self.assertIn("eventType", alert)
            self.assertIn("timestamp", alert)
            self.assertIn("data", alert)

    def test_3_lag_endpoint(self):
        """Verify GET /lag returns 200 OK and reports partition lags."""
        url = f"{API_URL}/lag"
        try:
            response = requests.get(url, timeout=5)
        except requests.exceptions.ConnectionError:
            self.fail(f"Could not connect to consumer service at {url}.")

        self.assertEqual(response.status_code, 200)
        
        try:
            data = response.json()
        except ValueError:
            self.fail("Response body is not valid JSON")
            
        self.assertIsInstance(data, dict, "Expected lag response to be a dictionary")
        self.assertIn("match-events", data, "Lag object missing 'match-events'")
        self.assertIn("match-alerts", data, "Lag object missing 'match-alerts'")
        
        # Verify partition counts and types
        events_lag = data["match-events"]
        self.assertIsInstance(events_lag, dict)
        for i in range(5):
            self.assertIn(str(i), events_lag, f"Missing partition {i} lag for match-events")
            self.assertIsInstance(events_lag[str(i)], int, f"Lag for partition {i} is not an integer")
            
        alerts_lag = data["match-alerts"]
        self.assertIsInstance(alerts_lag, dict)
        self.assertIn("0", alerts_lag, "Missing partition 0 lag for match-alerts")
        self.assertIsInstance(alerts_lag["0"], int, "Lag for partition 0 is not an integer")

if __name__ == "__main__":
    unittest.main()

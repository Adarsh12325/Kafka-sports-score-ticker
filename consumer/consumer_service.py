import os
import sys
import time
import json
import logging
import threading
from collections import deque
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates
from confluent_kafka import Consumer, TopicPartition, KafkaError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
GROUP_ID = "scoreboard-service"

app = FastAPI(title="Live Sports Score Ticker API")

# Initialize templates path (relative to this file)
current_dir = os.path.dirname(os.path.abspath(__file__))
templates = Jinja2Templates(directory=os.path.join(current_dir, "templates"))

# Global states
match_state = {
    "match_1": {
        "teams": ["Real Madrid", "Barcelona"],
        "score": [0, 0],
        "status": "SCHEDULED",
        "last_event": "Match scheduled. Waiting for kickoff..."
    },
    "match_2": {
        "teams": ["Manchester City", "Liverpool"],
        "score": [0, 0],
        "status": "SCHEDULED",
        "last_event": "Match scheduled. Waiting for kickoff..."
    },
    "match_3": {
        "teams": ["Bayern Munich", "Borussia Dortmund"],
        "score": [0, 0],
        "status": "SCHEDULED",
        "last_event": "Match scheduled. Waiting for kickoff..."
    },
    "match_4": {
        "teams": ["Paris Saint-Germain", "Marseille"],
        "score": [0, 0],
        "status": "SCHEDULED",
        "last_event": "Match scheduled. Waiting for kickoff..."
    },
    "match_5": {
        "teams": ["Juventus", "AC Milan"],
        "score": [0, 0],
        "status": "SCHEDULED",
        "last_event": "Match scheduled. Waiting for kickoff..."
    }
}

# Latest 10 alerts (newest first)
alerts_deque = deque(maxlen=10)

# Thread control
stop_event = threading.Event()
consumer_thread = None
global_consumer = None  # Reference for checking lag

def process_event(event_dict):
    """Parses incoming Kafka event and updates global in-memory state."""
    match_id = event_dict.get("matchId")
    if not match_id or match_id not in match_state:
        logger.warning(f"Received event for unknown matchId: {match_id}")
        return
        
    event_type = event_dict.get("eventType")
    data = event_dict.get("data", {})
    
    # Update match status based on game milestone events
    if event_type == "KICKOFF":
        match_state[match_id]["status"] = "LIVE"
    elif event_type == "HALFTIME":
        match_state[match_id]["status"] = "HALFTIME"
    elif event_type == "SECOND_HALF":
        match_state[match_id]["status"] = "LIVE"
    elif event_type == "FULLTIME":
        match_state[match_id]["status"] = "FULLTIME"
        
    # Update score if present in event payload
    if "score" in data:
        match_state[match_id]["score"] = data["score"]
        
    # Update last event description
    match_state[match_id]["last_event"] = data.get("message", f"Event: {event_type}")
    logger.info(f"Updated match state for {match_id}: score={match_state[match_id]['score']}, status={match_state[match_id]['status']}")

def run_consumer():
    """Background consumer thread function."""
    global global_consumer
    logger.info(f"Starting consumer loop. Connecting to {BOOTSTRAP_SERVERS}...")
    
    conf = {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'group.id': GROUP_ID,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True,
        'client.id': 'scoreboard-service-consumer'
    }
    
    retries = 10
    while retries > 0 and not stop_event.is_set():
        try:
            global_consumer = Consumer(conf)
            break
        except Exception as e:
            logger.warning(f"Could not connect consumer to Kafka, retrying in 3s... ({e})")
            time.sleep(3)
            retries -= 1
            
    if not global_consumer:
        logger.error("Failed to start consumer thread. Exiting consumer.")
        return

    # Subscribe to both general and alert topics
    global_consumer.subscribe(['match-events', 'match-alerts'])

    try:
        while not stop_event.is_set():
            msg = global_consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    logger.error(f"Kafka consumer error: {msg.error()}")
                    continue
            
            try:
                topic = msg.topic()
                value_str = msg.value().decode('utf-8')
                event = json.loads(value_str)
                
                # Update local state
                process_event(event)
                
                # If alert topic, store in high-priority log
                if topic == "match-alerts":
                    alerts_deque.appendleft(event)
                    
            except Exception as e:
                logger.error(f"Error parsing event: {e}")
                
    except Exception as e:
        logger.error(f"Fatal error in consumer thread: {e}", exc_info=True)
    finally:
        logger.info("Closing Kafka consumer...")
        global_consumer.close()

@app.on_event("startup")
def startup_event():
    global consumer_thread
    stop_event.clear()
    consumer_thread = threading.Thread(target=run_consumer, daemon=True)
    consumer_thread.start()
    logger.info("Started background consumer thread.")

@app.on_event("shutdown")
def shutdown_event():
    stop_event.set()
    if consumer_thread:
        consumer_thread.join(timeout=5.0)
    logger.info("Shut down background consumer thread.")

# API Endpoints
@app.get("/", response_class=HTMLResponse)
async def get_dashboard(request: Request):
    """Serves the main scoreboard dashboard UI."""
    return templates.TemplateResponse("index.html", {"request": request})

@app.get("/scores")
async def get_scores():
    """Returns the current score and status for all active matches."""
    return JSONResponse(content=match_state)

@app.get("/alerts")
async def get_alerts():
    """Returns the last 10 alert messages."""
    return JSONResponse(content=list(alerts_deque))

@app.get("/lag")
async def get_lag():
    """Calculates consumer lag per partition for both topics."""
    lag_report = {
        "match-events": {},
        "match-alerts": {}
    }
    
    if global_consumer is None:
        return JSONResponse(content={"error": "Consumer not initialized"}, status_code=500)
        
    try:
        # Build TopicPartition list for the 5 match-events partitions and 1 match-alerts partition
        partitions = [
            TopicPartition("match-events", p) for p in range(5)
        ] + [
            TopicPartition("match-alerts", 0)
        ]
        
        # Get committed offsets for these partitions
        committed = global_consumer.committed(partitions, timeout=3.0)
        
        for tp in committed:
            # Get watermarks: low (oldest offset) and high (next offset to write)
            low, high = global_consumer.get_watermark_offsets(tp, timeout=3.0)
            
            # Committed offset is negative if no offsets have been committed yet
            committed_offset = tp.offset
            if committed_offset < 0:
                committed_offset = 0
                
            lag = max(0, high - committed_offset)
            lag_report[tp.topic][str(tp.partition)] = lag
            
        return JSONResponse(content=lag_report)
    except Exception as e:
        logger.error(f"Failed to fetch consumer lag: {e}", exc_info=True)
        return JSONResponse(content={"error": f"Failed to fetch lag: {str(e)}"}, status_code=500)

if __name__ == "__main__":
    import uvicorn
    # Start the FastAPI server on port 8080
    uvicorn.run("consumer_service:app", host="0.0.0.0", port=8080, reload=False)

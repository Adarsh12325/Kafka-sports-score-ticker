import os
import sys
import json
import time
import logging
from confluent_kafka import Producer
from simulator import MatchSimulator, MATCHES_CONFIG

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
ACKS_CONFIG = os.environ.get("PRODUCER_ACKS", "all")
INTERVAL_MIN = float(os.environ.get("MATCH_INTERVAL_MIN", 1.0))
INTERVAL_MAX = float(os.environ.get("MATCH_INTERVAL_MAX", 4.0))

# Statistics for LEARNINGS.md load-testing
stats = {
    "delivered": 0,
    "failed": 0,
    "total_bytes": 0,
    "start_time": 0.0,
    "latencies": []
}

def delivery_callback(err, msg):
    """Callback triggered on message delivery success/failure."""
    if err is not None:
        logger.error(f"Message delivery failed: {err}")
        stats["failed"] += 1
    else:
        stats["delivered"] += 1
        # Calculate bytes sent (key + value)
        key_bytes = len(msg.key()) if msg.key() else 0
        val_bytes = len(msg.value()) if msg.value() else 0
        stats["total_bytes"] += (key_bytes + val_bytes)
        
        # Log delivery
        logger.info(f"Delivered to {msg.topic()} [{msg.partition()}] offset {msg.offset()} key={msg.key().decode('utf-8') if msg.key() else 'None'}")

def main():
    logger.info(f"Starting Live Sports Score Ticker Producer...")
    logger.info(f"Kafka Bootstrap Servers: {BOOTSTRAP_SERVERS}")
    logger.info(f"Producer Acks: {ACKS_CONFIG}")

    # Initialize producer
    producer_conf = {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'acks': ACKS_CONFIG,
        'client.id': 'sports-ticker-producer'
    }
    
    # Wait for Kafka to be available
    retries = 10
    producer = None
    while retries > 0:
        try:
            producer = Producer(producer_conf)
            break
        except Exception as e:
            logger.warning(f"Could not connect to Kafka, retrying in 3 seconds... ({e})")
            time.sleep(3)
            retries -= 1
            
    if not producer:
        logger.error("Failed to initialize Kafka Producer. Exiting.")
        sys.exit(1)

    # Initialize simulators for the 5 matches
    simulators = [
        MatchSimulator(match_id, config["sport"], config["teams"])
        for match_id, config in MATCHES_CONFIG.items()
    ]
    
    stats["start_time"] = time.time()
    logger.info("Starting simulation loop...")

    try:
        while any(not sim.is_finished for sim in simulators):
            # Select active matches
            active_sims = [sim for sim in simulators if not sim.is_finished]
            if not active_sims:
                break
                
            # Pick a random match to simulate an event
            sim = active_sims[0] if len(active_sims) == 1 else active_sims[int(time.time() * 10) % len(active_sims)]
            
            # Generate event
            event, is_alert = sim.generate_event()
            
            if event:
                match_id = event["matchId"]
                message_json = json.dumps(event)
                message_bytes = message_json.encode('utf-8')
                key_bytes = match_id.encode('utf-8')
                
                # Determine destination topic
                # General events go to match-events. Alerts go to match-alerts.
                # To ensure a clean state representation, if it is a goal or match alert, 
                # we send it to match-alerts.
                topic = "match-alerts" if is_alert else "match-events"
                
                logger.info(f"Publishing event {event['eventType']} for {match_id} to {topic}")
                
                # Publish to Kafka
                producer.produce(
                    topic=topic,
                    key=key_bytes,
                    value=message_bytes,
                    callback=delivery_callback
                )
                
                # Poll to trigger delivery callbacks
                producer.poll(0)

            # Random interval between events
            sleep_time = INTERVAL_MIN + (INTERVAL_MAX - INTERVAL_MIN) * (int(time.time() * 100) % 100 / 100.0)
            time.sleep(sleep_time)

        # Flush remaining messages
        logger.info("Simulation complete. Flushing remaining messages...")
        producer.flush()
        
        # Print run statistics for configuration analysis
        duration = time.time() - stats["start_time"]
        throughput_msg = stats["delivered"] / duration if duration > 0 else 0
        throughput_kb = (stats["total_bytes"] / 1024.0) / duration if duration > 0 else 0
        logger.info(f"=== Producer Run Summary ===")
        logger.info(f"Duration: {duration:.2f} seconds")
        logger.info(f"Total Messages Delivered: {stats['delivered']}")
        logger.info(f"Total Bytes Sent: {stats['total_bytes']} bytes")
        logger.info(f"Throughput: {throughput_msg:.2f} msg/sec ({throughput_kb:.2f} KB/sec)")
        logger.info(f"============================")

    except KeyboardInterrupt:
        logger.info("Simulation interrupted by user. Exiting.")
    except Exception as e:
        logger.error(f"Error in producer loop: {e}", exc_info=True)
    finally:
        producer.flush()

if __name__ == "__main__":
    main()

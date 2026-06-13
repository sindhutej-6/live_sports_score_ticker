import json
import time
import uuid
import random
from datetime import datetime
import os
import threading
from confluent_kafka import Producer

KAFKA_BROKER = os.environ.get('KAFKA_BROKER', 'localhost:9092')
EVENT_TOPIC = 'match-events'
ALERT_TOPIC = 'match-alerts'

MATCHES = [
    {"id": "match-1", "teams": ["Team A", "Team B"]},
    {"id": "match-2", "teams": ["Team C", "Team D"]},
    {"id": "match-3", "teams": ["Team E", "Team F"]},
    {"id": "match-4", "teams": ["Team G", "Team H"]},
    {"id": "match-5", "teams": ["Team I", "Team J"]},
]

EVENT_TYPES = ["PASS", "FOUL", "TACKLE", "CORNER"]
ALERT_TYPES = ["GOAL", "RED_CARD"]

# To experiment with acks, we can read it from an env var
# We'll use default ('1') or 'all' if specified
PRODUCER_ACKS = os.environ.get('PRODUCER_ACKS', '1')

def create_producer():
    conf = {
        'bootstrap.servers': KAFKA_BROKER,
        'client.id': 'match-simulator',
        'acks': PRODUCER_ACKS
    }
    return Producer(conf)

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    # else:
    #     print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

def simulate_match(match, producer):
    print(f"Starting simulation for {match['id']}")
    minute = 1
    
    # Send kickoff event
    kickoff = {
        "eventId": str(uuid.uuid4()),
        "matchId": match['id'],
        "sport": "Football",
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "eventType": "KICKOFF",
        "data": {"team": match['teams'][0], "minute": minute}
    }
    
    producer.produce(EVENT_TOPIC, key=match['id'], value=json.dumps(kickoff), callback=delivery_report)
    producer.poll(0)
    
    while minute <= 90:
        time.sleep(random.uniform(1, 4)) # Event every 1-4 seconds
        
        is_alert = random.random() < 0.1 # 10% chance of an alert event
        
        event_type = random.choice(ALERT_TYPES) if is_alert else random.choice(EVENT_TYPES)
        team = random.choice(match['teams'])
        
        event_data = {
            "eventId": str(uuid.uuid4()),
            "matchId": match['id'],
            "sport": "Football",
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "eventType": event_type,
            "data": {
                "team": team,
                "player": f"Player {random.randint(1, 11)}",
                "minute": minute
            }
        }
        
        payload = json.dumps(event_data)
        
        # All events go to EVENT_TOPIC
        producer.produce(EVENT_TOPIC, key=match['id'], value=payload, callback=delivery_report)
        
        # Alerts also go to ALERT_TOPIC
        if is_alert:
            producer.produce(ALERT_TOPIC, key=match['id'], value=payload, callback=delivery_report)
            
        producer.poll(0)
        minute += random.randint(0, 2) # Advance game time

    producer.flush()
    print(f"Finished simulation for {match['id']}")

if __name__ == '__main__':
    # Wait for topics to be created before starting
    time.sleep(10)
    producer = create_producer()
    
    threads = []
    for match in MATCHES:
        t = threading.Thread(target=simulate_match, args=(match, producer))
        t.start()
        threads.append(t)
        
    for t in threads:
        t.join()

import json
import os
import threading
from collections import deque
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from confluent_kafka import Consumer, KafkaException, OFFSET_INVALID

KAFKA_BROKER = os.environ.get('KAFKA_BROKER', 'localhost:9092')

app = FastAPI()

# In-memory state
state = {}
alerts = deque(maxlen=10)

# Global consumer instance
consumer_instance = None
running = True

def update_state(event):
    match_id = event.get('matchId')
    event_type = event.get('eventType')
    data = event.get('data', {})
    team = data.get('team')
    
    if match_id not in state:
        state[match_id] = {
            "teams": [],
            "score": [0, 0],
            "status": "LIVE"
        }
        
    # Kickoff helps establish teams
    if event_type == 'KICKOFF' and team not in state[match_id]["teams"]:
        if len(state[match_id]["teams"]) < 2:
            state[match_id]["teams"].append(team)
            
    # Quick fix to populate teams if we missed kickoff
    if team and team not in state[match_id]["teams"] and len(state[match_id]["teams"]) < 2:
        state[match_id]["teams"].append(team)

    if event_type == 'GOAL':
        teams = state[match_id]["teams"]
        if team in teams:
            idx = teams.index(team)
            state[match_id]["score"][idx] += 1
            
    if event_type == 'FULL_TIME':
        state[match_id]["status"] = "FINISHED"

def consume_loop():
    global consumer_instance
    conf = {
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': 'scoreboard-service',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True
    }
    
    c = Consumer(conf)
    consumer_instance = c
    c.subscribe(['match-events', 'match-alerts'])
    
    print("Consumer started and subscribed.")
    
    try:
        while running:
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue
                
            topic = msg.topic()
            try:
                val = json.loads(msg.value().decode('utf-8'))
                if topic == 'match-events':
                    update_state(val)
                elif topic == 'match-alerts':
                    alerts.appendleft(val) # prepend to keep latest at index 0
            except Exception as e:
                print(f"Error processing message: {e}")
                
    finally:
        c.close()

@app.on_event("startup")
async def startup_event():
    t = threading.Thread(target=consume_loop, daemon=True)
    t.start()

@app.on_event("shutdown")
async def shutdown_event():
    global running
    running = False

@app.get("/scores")
async def get_scores():
    return state

@app.get("/alerts")
async def get_alerts():
    return list(alerts)

@app.get("/lag")
async def get_lag():
    lag_dict = {"match-events": {}, "match-alerts": {}}
    if not consumer_instance:
        return lag_dict
        
    try:
        assignment = consumer_instance.assignment()
        if not assignment:
            return lag_dict
            
        committed_tps = consumer_instance.committed(assignment, timeout=2.0)
        for tp in committed_tps:
            topic = tp.topic
            part = str(tp.partition)
            
            # Get high watermark
            low, high = consumer_instance.get_watermark_offsets(tp, timeout=2.0)
            offset = tp.offset
            
            if offset < 0: # OFFSET_INVALID
                lag = max(0, high - low)
            else:
                lag = max(0, high - offset)
                
            if topic not in lag_dict:
                lag_dict[topic] = {}
            lag_dict[topic][part] = lag
            
    except Exception as e:
        print(f"Error calculating lag: {e}")
        
    return lag_dict

# Mount static files at the root
app.mount("/", StaticFiles(directory="static", html=True), name="static")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)

import json
import time
import os
from kafka import KafkaProducer

# 1. Fix Imports: getenv is in os module
DATA_FILE = os.getenv("DATA_FILE", "./data/spotify_dataset.json")
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092") # Default to internal Docker name
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "playlist_row")

print(f"Loading data from: {DATA_FILE}")
print(f"Sending to Topic: {KAFKA_TOPIC}")
print(f"Kafka Broker: {KAFKA_BROKER}")

def load_data(data_file):
    # Handle both JSON list and JSON Lines (common in big data)
    if data_file.endswith('.json'):
        with open(data_file, "r") as f:
            try:
                data = json.load(f)
                # The Spotify dataset usually wraps playlists in a 'playlists' key
                if isinstance(data, dict) and 'playlists' in data:
                    return data['playlists']
                return data
            except json.JSONDecodeError:
                # If it's not a single JSON object/list, try reading line by line
                f.seek(0)
                return [json.loads(line) for line in f if line.strip()]
    else:
        raise ValueError("Unsupported file format. Use .json")

try:
    playlist_data = load_data(DATA_FILE)
    print(f"Data loaded successfully. Records: {len(playlist_data)}")
except FileNotFoundError:
    print(f"ERROR: File not found at {DATA_FILE}")
    exit(1)

# 2. Initialize Producer
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER], # Must be a list
    value_serializer=lambda x: json.dumps(x).encode('utf-8'),
    linger_ms=10,
    batch_size=32*1024,
    compression_type='gzip'
)

t0 = time.time()
total_records = len(playlist_data)

for i, record in enumerate(playlist_data):
    try:
        producer.send(KAFKA_TOPIC, value=record)
        
        # Progress log every 1000 records
        if (i + 1) % 1000 == 0:
            elapsed = time.time() - t0
            rate = (i + 1) / elapsed if elapsed > 0 else 0
            print(f"Progress: {i+1}/{total_records} | Rate: {rate:.0f} msg/s")
            
    except Exception as e:
        print(f"Error sending record {i}: {e}")

# 3. Ensure all messages are sent
producer.flush()
producer.close()

elapsed_total = time.time() - t0
print(f"Done. Sent {total_records} messages to '{KAFKA_TOPIC}' in {elapsed_total:.2f}s")
print(f"Average Throughput: {total_records/elapsed_total:.2f} msg/s")
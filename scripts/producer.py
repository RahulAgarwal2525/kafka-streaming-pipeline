import json
import time
import random
from kafka import KafkaProducer

# 1. Configure the Producer
# - bootstrap_servers: Tells the script where to find our Kafka engine.
# - value_serializer: Kafka only accepts data in bytes. This lambda function automatically 
#                     takes our Python dictionary, turns it into JSON, and encodes it into bytes.
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    api_version=(3, 7, 0)
)

# A Topic is like a category or a mailbox in Kafka. 
# If it doesn't exist, Kafka will automatically create it the first time we send data!
TOPIC_NAME = 'live_website_clicks'

print(f"🚀 Starting to send live data to Kafka Topic: {TOPIC_NAME}")
print("Press Ctrl+C to stop.")

# 2. The Infinite Loop (Streaming Data)
# Unlike batch processing which runs once and stops, a streaming producer runs forever.
try:
    while True:
        # Generate a fake user click event
        user_id = random.randint(1, 100)
        page = random.choice(['home', 'products', 'checkout', 'contact', 'cart'])
        
        message = {
            'user_id': user_id,
            'page': page,
            'timestamp': time.time()
        }
        
        # 3. Send the message to Kafka
        producer.send(TOPIC_NAME, value=message)
        print(f"Sent: {message}")
        
        # Wait 1 second before sending the next click to simulate real-time traffic
        time.sleep(1)

except KeyboardInterrupt:
    # This allows us to cleanly stop the script when we press Ctrl+C
    print("\n🛑 Stopping producer...")
finally:
    # Always close the connection to avoid memory leaks
    producer.close()
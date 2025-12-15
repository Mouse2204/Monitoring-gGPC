# consumer_fixed.py
from confluent_kafka import Consumer
import json
import signal
import sys

KAFKA_CONFIG = {
    'bootstrap.servers': '192.168.67.2:31092',
    'group.id': 'monitoring-consumer-group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,
    'session.timeout.ms': 30000,
}

def signal_handler(sig, frame):
    print('Stopping consumer...')
    sys.exit(0)

def test_kafka_consumer():
    consumer = Consumer(KAFKA_CONFIG)
    
    # Kiểm tra metadata
    metadata = consumer.list_topics(timeout=10)
    print("Connected to Kafka! Available topics:")
    for topic_name in metadata.topics:
        print(f"   - {topic_name}")
    
    consumer.subscribe(['monitoring-metrics'])
    print("Subscribed to 'monitoring-metrics'")
    
    signal.signal(signal.SIGINT, signal_handler)
    
    print("Waiting for monitoring messages...")
    message_count = 0
    
    try:
        while True:
            msg = consumer.poll(1.0)
            
            if msg is None:
                continue
                
            if msg.error():
                print(f"Error: {msg.error()}")
                continue
            
            # Parse message
            message_data = json.loads(msg.value().decode('utf-8'))
            message_count += 1
            
            print(f"- Received message #{message_count}:")
            print(f"   Host: {message_data.get('hostname', 'N/A')}")
            print(f"   Metric: {message_data.get('metric', 'N/A')}")
            print(f"   Value: {message_data.get('value', 'N/A')}")
            print(f"   Timestamp: {message_data.get('timestamp', 'N/A')}")
            print(f"   Partition: {msg.partition()}, Offset: {msg.offset()}")
            print("-" * 50)
            
    except KeyboardInterrupt:
        print("Stopping consumer...")
    finally:
        consumer.close()

if __name__ == '__main__':
    test_kafka_consumer()
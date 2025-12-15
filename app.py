# analysis_app.py
from confluent_kafka import Consumer, Producer
import json
import threading
import time

KAFKA_BOOTSTRAP = '192.168.67.2:31092' # IP của Minikube Profile lab1-kafka

# Cấu hình Kafka
conf_consumer = {
    'bootstrap.servers': KAFKA_BOOTSTRAP,
    'group.id': 'admin-console',
    'auto.offset.reset': 'latest'
}

conf_producer = {
    'bootstrap.servers': KAFKA_BOOTSTRAP
}

def monitor_metrics():
    """Luồng đọc metrics để hiển thị"""
    consumer = Consumer(conf_consumer)
    consumer.subscribe(['monitoring-metrics'])
    
    print("--- Live Metrics Stream ---")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue
                
            data = json.loads(msg.value().decode('utf-8'))
            # Chỉ in gọn hostname và metric để đỡ rối màn hình nhập lệnh
            print(f"[METRIC] {data.get('hostname')} | {data.get('metric')}: {data.get('value')}")
    except:
        pass
    finally:
        consumer.close()

def command_input_loop():
    """Luồng nhập lệnh từ Admin"""
    producer = Producer(conf_producer)
    
    print("\n=== ADMIN CONSOLE ===")
    print("Format: <hostname>:<command>")
    print("Example: LAPTOP-123:echo 'Hello from Kafka'")
    print("Type 'exit' to quit\n")
    
    while True:
        user_input = input() # Đợi nhập lệnh
        if user_input.strip() == 'exit':
            break
            
        try:
            # Parse cú pháp hostname:command
            if ":" not in user_input:
                print("❌ Invalid format. Use: hostname:command")
                continue
                
            target_host, cmd_content = user_input.split(":", 1)
            
            # Tạo message lệnh
            command_msg = {
                "target_host": target_host.strip(),
                "command": cmd_content.strip(),
                "timestamp": time.time()
            }
            
            # Gửi vào topic 'monitoring-commands'
            producer.produce(
                'monitoring-commands',
                value=json.dumps(command_msg).encode('utf-8')
            )
            producer.flush()
            print(f"📨 Command sent to Kafka topic 'monitoring-commands'")
            
        except Exception as e:
            print(f"Error sending command: {e}")

if __name__ == '__main__':
    # Chạy consumer đọc metrics ở background
    t = threading.Thread(target=monitor_metrics)
    t.daemon = True
    t.start()
    
    # Chạy input loop ở main thread
    try:
        command_input_loop()
    except KeyboardInterrupt:
        print("Exiting...")
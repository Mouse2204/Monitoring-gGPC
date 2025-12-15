# server/server.py
import os
os.environ['PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION'] = 'python'
import grpc
import time
import sys
import json
import etcd3
import threading
import queue
from concurrent import futures
from confluent_kafka import Producer, Consumer # Thêm Consumer

import monitor_pb2
import monitor_pb2_grpc

# Cấu hình Kafka
KAFKA_BOOTSTRAP = '192.168.67.2:31092'
KAFKA_CONFIG = {'bootstrap.servers': KAFKA_BOOTSTRAP, 'client.id': 'monitoring-server'}
KAFKA_CMD_CONFIG = {
    'bootstrap.servers': KAFKA_BOOTSTRAP,
    'group.id': 'server-command-group',
    'auto.offset.reset': 'latest'
}

class MonitorServicer(monitor_pb2_grpc.MonitorServicer):
    def __init__(self):
        self.kafka_producer = Producer(KAFKA_CONFIG)
        self.etcd = etcd3.client(host='localhost', port=2379)
        
        # Dictionary lưu queue lệnh cho từng client kết nối
        # Format: {'hostname': queue.Queue()}
        self.client_queues = {} 
        self.queues_lock = threading.Lock()
        
        # Bắt đầu thread lắng nghe lệnh từ Kafka
        threading.Thread(target=self.consume_kafka_commands, daemon=True).start()
        print("Started Kafka Command Consumer thread")

    def consume_kafka_commands(self):
        """Đọc lệnh từ Kafka và đẩy vào queue của client tương ứng"""
        consumer = Consumer(KAFKA_CMD_CONFIG)
        consumer.subscribe(['monitoring-commands'])
        print("Listening for commands on topic 'monitoring-commands'...")
        
        while True:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error():
                print(f"Kafka error: {msg.error()}")
                continue
            
            try:
                # Parse lệnh từ Analysis App
                data = json.loads(msg.value().decode('utf-8'))
                target = data.get('target_host')
                command_text = data.get('command')
                
                print(f"Received Kafka Command for {target}: {command_text}")
                
                # Tìm queue của client và đẩy lệnh vào
                with self.queues_lock:
                    if target in self.client_queues:
                        cmd_obj = monitor_pb2.ServerMessage(
                            command=command_text,
                            command_id=f"cmd_{int(time.time())}"
                        )
                        self.client_queues[target].put(cmd_obj)
                        print(f"   -> Forwarded to gRPC stream for {target}")
                    else:
                        print(f"   -> Client {target} not connected via gRPC")
            except Exception as e:
                print(f"Error processing command: {e}")

    def send_to_kafka(self, data):
        """Gửi metrics vào Kafka"""
        try:
            message = {
                'timestamp': data.timestamp,
                'hostname': data.hostname,
                'metric': data.metric,
                'value': data.value
            }
            self.kafka_producer.produce(
                'monitoring-metrics',
                value=json.dumps(message).encode('utf-8')
            )
            self.kafka_producer.poll(0)
            print(f"Sent metric: {data.metric}={data.value} from {data.hostname}")
        except Exception as e:
            print(f"Kafka error: {e}")

    def CommandStream(self, request_iterator, context):
        client_id = "unknown"
        command_queue = queue.Queue() # Queue riêng cho client này
        
        # Gửi lệnh chào mừng
        yield monitor_pb2.ServerMessage(
            command="echo 'Connected to Server v2'", 
            command_id="init"
        )
        
        # Vòng lặp xử lý request (Data từ Client) và response (Lệnh từ Server)
        # Vì gRPC stream là blocking, ta cần cách để vừa nhận vừa gửi.
        # Ở đây dùng cách đơn giản: check queue mỗi khi nhận data hoặc timeout
        
        try:
            for request in request_iterator:
                # 1. Xử lý dữ liệu gửi lên
                if request.HasField('data'):
                    data = request.data
                    client_id = data.hostname
                    
                    # Đăng ký queue nếu chưa có
                    with self.queues_lock:
                        if client_id not in self.client_queues:
                            self.client_queues[client_id] = command_queue
                            print(f"Registered command queue for {client_id}")

                    # Gửi Kafka
                    self.send_to_kafka(data)
                
                elif request.HasField('result'):
                    res = request.result
                    print(f"Command result [{res.command_id}]: Success={res.success}")

                # 2. Kiểm tra xem có lệnh nào trong Queue cần gửi xuống không?
                while not command_queue.empty():
                    cmd_to_send = command_queue.get()
                    yield cmd_to_send
                    
        except Exception as e:
            print(f"Connection error: {e}")
        finally:
            with self.queues_lock:
                if client_id in self.client_queues:
                    del self.client_queues[client_id]
            print(f"Client {client_id} disconnected")

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    monitor_pb2_grpc.add_MonitorServicer_to_server(MonitorServicer(), server)
    server.add_insecure_port('[::]:50051')
    server.start()
    print("gRPC Server running on port 50051...")
    server.wait_for_termination()

if __name__ == '__main__':
    serve()
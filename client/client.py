import os
import sys

os.environ['PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION'] = 'python'
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
sys.path.insert(0, parent_dir)
# ===================================================================

# Các import khác (CHỈ IMPORT SAU KHI ĐÃ CẤU HÌNH XONG)
import grpc
import time
import subprocess
import threading
import queue
import json
import socket
import etcd3

from utils.system_monitor import collect_all_metrics
from utils.plugin_manager import PluginManager 
import monitor_pb2
import monitor_pb2_grpc

class EtcdManager:
    def __init__(self, hostname):
        self.hostname = hostname
        self.heartbeat_key = f"/monitor/heartbeat/{hostname}"
        self.config_key = f"/monitor/config/{hostname}"
        
        # Kết nối etcd
        try:
            self.etcd = etcd3.client(host='localhost', port=2379, timeout=5)
            print(f"✓ Connected to etcd at localhost:2379")
        except:
            try:
                self.etcd = etcd3.client(
                    host='etcd-0.etcd-service.etcd.svc.cluster.local',
                    port=2379, timeout=5
                )
                print(f"✓ Connected to etcd in-cluster")
            except Exception as e:
                print(f"✗ Cannot connect to etcd: {e}")
                self.etcd = None
        
        # Config mặc định (THÊM PLUGINS VÀO ĐÂY)
        self.default_config = {
            "interval": 5,
            "metrics": ["cpu_usage", "memory_usage", "disk_usage"],
            "kafka_topic": "monitoring-metrics",
            "plugins": ["plugins.dedup.DeduplicationPlugin"], # <--- CONFIG PLUGIN MẶC ĐỊNH
            "alert_thresholds": {
                "cpu_usage": 80.0,
                "memory_usage": 85.0,
                "disk_usage": 90.0
            }
        }
        
        self.current_config = self.default_config.copy()
        self.config_lock = threading.RLock()
        self.lease = None
        self.watch_id = None
        
        self._load_initial_config()
    
    def _load_initial_config(self):
        if not self.etcd: return
        try:
            value, _ = self.etcd.get(self.config_key)
            if value:
                config = json.loads(value.decode('utf-8'))
                with self.config_lock:
                    self.current_config.update(config)
                print(f"✓ Loaded config from etcd: {self.current_config}")
            else:
                self.etcd.put(self.config_key, json.dumps(self.default_config))
                print(f"✓ Created default config in etcd")
        except Exception as e:
            print(f"Error loading config: {e}")
    
    def start_heartbeat(self, interval=5):
        if not self.etcd: return None
        def heartbeat_loop():
            self.lease = self.etcd.lease(interval * 2)
            print(f"✓ Heartbeat started with TTL: {interval*2}s")
            while True:
                try:
                    data = json.dumps({
                        "status": "alive", "timestamp": time.time(),
                        "hostname": self.hostname, "last_update": time.strftime("%H:%M:%S")
                    })
                    self.etcd.put(self.heartbeat_key, data, lease=self.lease)
                    self.lease.refresh()
                    time.sleep(interval)
                except Exception as e:
                    print(f"Heartbeat error: {e}")
                    time.sleep(interval)
        thread = threading.Thread(target=heartbeat_loop, daemon=True)
        thread.start()
        return thread
    
    def watch_config(self):
        if not self.etcd: return
        def watch_callback(watch_response):
            for event in watch_response.events:
                if isinstance(event, etcd3.events.PutEvent):
                    try:
                        new_config = json.loads(event.value.decode('utf-8'))
                        with self.config_lock:
                            self.current_config.update(new_config)
                        print(f"Config updated from etcd: {new_config}")
                    except Exception as e:
                        print(f"Error parsing config: {e}")
        self.watch_id = self.etcd.add_watch_callback(self.config_key, watch_callback)
        print(f"✓ Watching config key: {self.config_key}")
    
    def get_config(self):
        with self.config_lock:
            return self.current_config.copy()

def execute_command(command):
    print(f"   Executing: {command}")
    try:
        result = subprocess.run(command, shell=True, capture_output=True, text=True, timeout=10)
        return {"output": result.stdout if result.returncode == 0 else result.stderr, "success": result.returncode == 0}
    except Exception as e:
        return {"output": f"Execution error: {str(e)}", "success": False}

def run_client():
    hostname = socket.gethostname()
    print(f"=== Starting Monitoring Client (with Plugins) ===")
    print(f"Hostname: {hostname}")
    
    etcd_manager = EtcdManager(hostname)
    if etcd_manager.etcd:
        etcd_manager.start_heartbeat()
        etcd_manager.watch_config()
    
    channel = grpc.insecure_channel('localhost:50051')
    stub = monitor_pb2_grpc.MonitorStub(channel)
    print("✓ gRPC client initialized")

    message_queue = queue.Queue()
    stop_event = threading.Event()
    
    def request_iterator():
        while not stop_event.is_set():
            try:
                yield message_queue.get(timeout=1.0)
            except queue.Empty:
                continue
    
    def send_monitoring_data():
        current_plugin_list = []
        plugin_manager = None # <--- BIẾN QUẢN LÝ PLUGIN

        while not stop_event.is_set():
            try:
                config = etcd_manager.get_config()
                
                # === RELOAD PLUGIN NẾU CONFIG THAY ĐỔI ===
                new_plugin_list = config.get("plugins", [])
                # So sánh list plugin mới và cũ
                if new_plugin_list != current_plugin_list:
                    print(f"Plugins config changed: {new_plugin_list}")
                    if plugin_manager:
                        plugin_manager.cleanup()
                    plugin_manager = PluginManager(new_plugin_list) # Reload Plugins
                    current_plugin_list = new_plugin_list

                interval = config.get("interval", 5)
                metrics_to_collect = config.get("metrics", ["cpu_usage", "memory_usage", "disk_usage"])
                
                # Thu thập metrics
                timestamp, hostname, all_metrics = collect_all_metrics()
                sent_count = 0
                
                for metric in all_metrics:
                    if metric["metric"] in metrics_to_collect:
                        # Tạo payload data thô
                        raw_data = {
                            "metric": metric["metric"],
                            "value": metric["value"],
                            "timestamp": timestamp,
                            "hostname": hostname
                        }

                        # === CHẠY QUA PLUGIN PIPELINE ===
                        processed_data = None
                        if plugin_manager:
                            processed_data = plugin_manager.process_data(raw_data)
                        else:
                            processed_data = raw_data # Nếu không có plugin thì giữ nguyên
                        
                        # Nếu processed_data là None -> Đã bị plugin (Dedup) lọc bỏ
                        if processed_data is None:
                            continue

                        # Đóng gói và gửi đi
                        data_message = monitor_pb2.MonitoringData(
                            timestamp=processed_data["timestamp"],
                            hostname=processed_data["hostname"],
                            metric=processed_data["metric"],
                            value=processed_data["value"]
                        )
                        message_queue.put(monitor_pb2.ClientMessage(data=data_message))
                        sent_count += 1
                
                if sent_count > 0:
                    print(f"Sent {sent_count} metrics (filtered duplicates)")
                
                time.sleep(interval)
            except Exception as e:
                print(f"Error sending data: {e}")
                time.sleep(10)
    
    try:
        monitoring_thread = threading.Thread(target=send_monitoring_data)
        monitoring_thread.daemon = True
        monitoring_thread.start()
        
        print("Waiting for commands from server...")
        responses = stub.CommandStream(request_iterator())

        for response in responses:
            if response.command:
                print(f"- COMMAND: {response.command}")
                execution_result = execute_command(response.command)
                result_message = monitor_pb2.ClientMessage(
                    result=monitor_pb2.CommandResult(
                        command_id=response.command_id,
                        output=execution_result["output"],
                        success=execution_result["success"]
                    )
                )
                message_queue.put(result_message)
        
    except grpc.RpcError as e:
        print(f"gRPC error: {e.code()} - {e.details()}")
    except KeyboardInterrupt:
        print("\nShutting down client...")
        stop_event.set()
    except Exception as e:
        print(f"Unexpected error: {e}")
        stop_event.set()

if __name__ == '__main__':
    run_client()
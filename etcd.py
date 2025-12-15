import etcd3
import json
import sys

def load_initial_config():
    """Load cấu hình mặc định vào etcd"""
    etcd = etcd3.client(host='etcd-0.etcd-service.etcd.svc.cluster.local', port=2379)
    
    # Cấu hình mặc định
    default_config = {
        "interval": 10,
        "metrics": ["cpu_usage", "memory_usage", "disk_usage", "disk_read", "disk_write", "net_in", "net_out"],
        "kafka_topic": "monitoring-metrics",
        "alert_thresholds": {
            "cpu_usage": 80.0,
            "memory_usage": 85.0,
            "disk_usage": 90.0
        }
    }
    
    # Đặt cấu hình global (cho tất cả nodes)
    try:
        # Tạo config cho mỗi node nếu biết hostnames
        hostnames = ["node-1", "node-2", "node-3"]  # Thay bằng hostnames thực tế
        
        for hostname in hostnames:
            config_key = f"/monitor/config/{hostname}"
            etcd.put(config_key, json.dumps(default_config))
            print(f"✓ Config set for {hostname}")
        
        print("Initial configuration loaded successfully!")
        
    except Exception as e:
        print(f"Error loading config: {e}")
        sys.exit(1)

if __name__ == '__main__':
    load_initial_config()
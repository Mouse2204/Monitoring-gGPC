# file: utils/system_monitor.py
import subprocess
import socket
import json
import threading
from datetime import datetime

class ConfigManager:
    def __init__(self):
        self.config = {
            "interval": 5,
            "metrics": ["cpu_usage", "memory_usage", "disk_usage"],
            "alert_thresholds": {
                "cpu_usage": 80.0,
                "memory_usage": 85.0,
                "disk_usage": 90.0
            }
        }
        self.lock = threading.RLock()
    
    def update_config(self, new_config):
        with self.lock:
            self.config.update(new_config)
    
    def get_config(self):
        with self.lock:
            return self.config.copy()

# Global config manager
config_manager = ConfigManager()

def update_monitor_config(new_config):
    """Cập nhật cấu hình từ etcd"""
    config_manager.update_config(new_config)

def get_hostname():
    return socket.gethostname()

def get_memory_usage():
    try:
        result = subprocess.run(
            "free | awk '/^Mem/ {printf \"%.2f\", $3/$2 * 100}'",
            shell=True, capture_output=True, text=True
        )
        return result.stdout.strip() or "0"
    except Exception as e:
        return f"Error: {e}"

def get_cpu_usage():
    # Lấy config để kiểm tra xem có test high cpu không
    config = config_manager.get_config()
    
    # Nếu có flag test trong config
    if config.get("test_high_cpu", False):
        return "85.0"  # Giả lập CPU usage cao
    
    try:
        result = subprocess.run(
            "top -bn1 | grep '%Cpu(s)' | awk '{print $2}' | cut -d'%' -f1",
            shell=True, capture_output=True, text=True
        )
        cpu_usage = result.stdout.strip()
        return cpu_usage if cpu_usage else "0"
    except Exception as e:
        return f"Error: {e}"

def get_disk_usage():
    try:
        result = subprocess.run(
            "df / | awk 'NR==2 {printf \"%.2f\", $5}' | sed 's/%//'",
            shell=True, capture_output=True, text=True
        )
        return result.stdout.strip() or "0"
    except Exception as e:
        return f"Error: {e}"

def get_disk_read():
    try:
        result = subprocess.run(
            "iostat -d 1 2 | tail -n +4 | head -1 | awk '{print $3}'",
            shell=True, capture_output=True, text=True
        )
        return result.stdout.strip() or "0"
    except:
        return "0"

def get_disk_write():
    try:
        result = subprocess.run(
            "iostat -d 1 2 | tail -n +4 | head -1 | awk '{print $4}'",
            shell=True, capture_output=True, text=True
        )
        return result.stdout.strip() or "0"
    except:
        return "0"

def get_network_in():
    try:
        result = subprocess.run(
            "cat /proc/net/dev | grep ':' | head -1 | awk '{print $2}'",
            shell=True, capture_output=True, text=True
        )
        return result.stdout.strip() or "0"
    except:
        return "0"

def get_network_out():
    try:
        result = subprocess.run(
            "cat /proc/net/dev | grep ':' | head -1 | awk '{print $10}'",
            shell=True, capture_output=True, text=True
        )
        return result.stdout.strip() or "0"
    except:
        return "0"

# Map metric names to functions
METRIC_FUNCTIONS = {
    "cpu_usage": get_cpu_usage,
    "memory_usage": get_memory_usage,
    "disk_usage": get_disk_usage,
    "disk_read": get_disk_read,
    "disk_write": get_disk_write,
    "net_in": get_network_in,
    "net_out": get_network_out
}

def collect_all_metrics():
    """Thu thập tất cả metrics theo config"""
    timestamp = datetime.now().strftime("%H:%M:%S")
    hostname = get_hostname()
    
    # Lấy config để biết metrics nào cần thu thập
    config = config_manager.get_config()
    metrics_to_collect = config.get("metrics", ["cpu_usage", "memory_usage", "disk_usage"])
    
    metrics = []
    for metric_name in metrics_to_collect:
        if metric_name in METRIC_FUNCTIONS:
            value = METRIC_FUNCTIONS[metric_name]()
            threshold = config.get("alert_thresholds", {}).get(metric_name, 100.0)
            
            metrics.append({
                "metric": metric_name,
                "value": value,
                "threshold": threshold,
                "alert": float(value) > threshold if value.replace('.', '').isdigit() else False
            })
    
    return timestamp, hostname, metrics
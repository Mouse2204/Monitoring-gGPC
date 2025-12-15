# plugins/dedup.py
from plugins.base import BasePlugin
import json

class DeduplicationPlugin(BasePlugin):
    def initialize(self):
        print("   [DedupPlugin] Initialized: Filter duplicate data")
        self.last_data = {} # Lưu trạng thái metric cuối cùng của từng loại

    def run(self, data):
        # data format: {'metric': 'cpu_usage', 'value': '15.5', ...}
        metric_name = data.get('metric')
        current_value = data.get('value')
        
        # Kiểm tra nếu giá trị y hệt lần trước
        if metric_name in self.last_data:
            if self.last_data[metric_name] == current_value:
                # Log debug (có thể comment lại để đỡ rối)
                # print(f"   [DedupPlugin] Skipped duplicate {metric_name}: {current_value}")
                return None # Trả về None để báo hiệu KHÔNG gửi
        
        # Cập nhật giá trị mới và cho phép đi tiếp
        self.last_data[metric_name] = current_value
        return data

    def finalize(self):
        print("   [DedupPlugin] Finalized: Cleared cache")
        self.last_data.clear()
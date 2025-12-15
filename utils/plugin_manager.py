# utils/plugin_manager.py
import importlib
import sys
import os

# Thêm thư mục gốc vào path để import được thư mục plugins
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

class PluginManager:
    def __init__(self, plugin_list):
        """
        plugin_list: Danh sách chuỗi dạng "module_name.ClassName"
        Ví dụ: ["plugins.dedup.DeduplicationPlugin"]
        """
        self.plugins = []
        self.plugin_list = plugin_list
        self.load_plugins()

    def load_plugins(self):
        self.plugins = []
        for cls_path in self.plugin_list:
            try:
                # Tách module và class name. VD: "plugins.dedup.DeduplicationPlugin"
                module_name, class_name = cls_path.rsplit('.', 1)
                
                # Dynamic import
                module = importlib.import_module(module_name)
                plugin_cls = getattr(module, class_name)
                
                # Khởi tạo instance
                plugin_instance = plugin_cls()
                plugin_instance.initialize()
                self.plugins.append(plugin_instance)
                print(f"✓ Loaded plugin: {class_name}")
            except Exception as e:
                print(f"⚠️ Error loading plugin {cls_path}: {e}")

    def process_data(self, data):
        """Chạy dữ liệu qua tất cả plugins (Pipeline)"""
        current_data = data
        
        for plugin in self.plugins:
            if current_data is None:
                break # Dữ liệu đã bị drop bởi plugin trước đó
            
            try:
                current_data = plugin.run(current_data)
            except Exception as e:
                print(f"⚠️ Plugin error: {e}")
        
        return current_data

    def cleanup(self):
        for plugin in self.plugins:
            try:
                plugin.finalize()
            except:
                pass
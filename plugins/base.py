# plugins/base.py
from abc import ABC, abstractmethod

class BasePlugin(ABC):
    def __init__(self, config=None):
        self.config = config or {}

    @abstractmethod
    def initialize(self):
        """Khởi tạo tài nguyên (nếu cần)"""
        pass

    @abstractmethod
    def run(self, data):
        """
        Xử lý dữ liệu.
        Input: data (dict) - Metrics thu thập được
        Output: data (dict) hoặc None (nếu muốn chặn gửi)
        """
        pass

    @abstractmethod
    def finalize(self):
        """Dọn dẹp tài nguyên"""
        pass
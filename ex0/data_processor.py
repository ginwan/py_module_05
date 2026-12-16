from abc import ABC, abstractmethod
from typing import Any

class DataProcessor(ABC):
    def __init__(self):
        self.data = []
        self.rank = 0
        
    
    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass
    
    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass
    
    def output(self) -> tuple[int, str]:
        item = self.data.pop[0]
        self.rank += 1
        return (self.rank, item)

class NumericProcessor(DataProcessor):
    
    def validate(self, data: Any) -> bool:
        return isinstance(data, str)
            
    
    def ingest(self, data: int | float | list[int | float]) -> None:
        pass


class TextProcessor(DataProcessor):
    def ingest(self, data: str | list[str]) -> None:
        pass


class LogProcessor(DataProcessor):
    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        pass


def data_processor() -> None:
    print("=== Code Nexus - Data Processor ===\n")
    
    print("Testing Numeric Processor..")
    
    
if __name__ == "__main__":
    data_processor()
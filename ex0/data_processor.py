from abc import ABC, abstractmethod
from typing import Any


class DataProcessor(ABC):
    def __init__(self):
        self.content = []
        self.rank = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        rank = self.rank
        item = self.content.pop(0)
        self.rank += 1
        return (rank, item)


class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, list):
            return len(data) > 0 and all(
                isinstance(item, (int, float)) for item in data)
        else:
            return isinstance(data, (int, float))

    def ingest(self, data: int | float | list[int | float]) -> None:
        if self.validate(data):
            if isinstance(data, (int, float)):
                self.content.append(str(data))
            elif isinstance(data, list):
                for item in data:
                    if isinstance(item, (int, float)):
                        self.content.append(str(item))
        else:
            raise ValueError("Improper numeric data")


class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, list):
            return len(data) > 0 and all(
                isinstance(item, str) for item in data)
        else:
            return isinstance(data, str)

    def ingest(self, data: str | list[str]) -> None:
        if self.validate(data):
            if isinstance(data, str):
                self.content.append(data)
            elif isinstance(data, list):
                for item in data:
                    if isinstance(item, str):
                        self.content.append(item)
        else:
            raise ValueError("Improper text data")


class LogProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, list):
            return len(data) > 0 and all(
                isinstance(item, dict) and all(
                    isinstance(k, str) and isinstance(v, str)
                    for k, v in item.items()
                )
                for item in data
                )
        elif isinstance(data, dict):
            return all(
                    isinstance(k, str) and isinstance(v, str)
                    for k, v in data.items()
                    )
        return False

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        if self.validate(data):
            if isinstance(data, dict):
                self.content.append(": ".join(data.values()))
            elif isinstance(data, list):
                for item in data:
                    self.content.append(": ".join(item.values()))
        else:
            raise ValueError("Improper log data")


def data_processor() -> None:
    numeric = NumericProcessor()
    text = TextProcessor()
    log = LogProcessor()

    num_list: list[int | float] = [1, 2, 3, 4, 5]
    txt_list = ['Hello', 'Nexus', 'World']
    log_list = [
            {
                'log_level': 'NOTICE',
                'log_message': 'Connection to server'
            },
            {
                'log_level': 'ERROR',
                'log_message': 'Unauthorized access!!'
            }
        ]

    print("=== Code Nexus - Data Processor ===\n")

    print("Testing Numeric Processor..")
    print(f"Trying to validate input '42': {numeric.validate(42)}")
    print(f"Trying to validate input 'Hello': {numeric.validate('Hello')}")
    print("Test invalid ingestion of string 'foo' without prior validation:")
    try:
        numeric.ingest('foo')
    except ValueError as e:
        print(f"Got exception: {e}")
    print(f"Processing data: {num_list}")
    numeric.ingest(num_list)
    print("Extracting 3 values...")
    for _ in range(0, 3):
        result = numeric.output()
        print(f"Numeric value {result[0]}: {result[1]}")

    print("\nTesting Text Processor...")
    print(f"Trying to validate input '42': {text.validate(42)}")
    print(f"Processing data: {txt_list}")
    print("Extracting 1 value...")
    text.ingest(txt_list)
    result = text.output()
    print(f"Text value {result[0]}: {result[1]}")

    print("\nTesting Log Processor...")
    print(f"Trying to validate input 'Hello': {log.validate('Hello')}")
    print(f"Processing data: {log_list}")
    print("Extracting 2 values..")
    log.ingest(log_list)
    for _ in range(0, 2):
        result = log.output()
        print(f"Log entry {result[0]}: {result[1]}")


if __name__ == "__main__":
    data_processor()

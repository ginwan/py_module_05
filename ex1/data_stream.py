from abc import ABC, abstractmethod
from typing import Any


class DataProcessor(ABC):
    def __init__(self):
        self.content = []
        self.rank = 0
        self.total = 0
        self.proc_name = ""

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
    def __init__(self):
        super().__init__()
        self.proc_name = "Numeric Processor"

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
                self.total += 1
            elif isinstance(data, list):
                for item in data:
                    if isinstance(item, (int, float)):
                        self.content.append(str(item))
                        self.total += 1
        else:
            raise ValueError("Improper numeric data")


class TextProcessor(DataProcessor):
    def __init__(self):
        super().__init__()
        self.proc_name = "Text Processor"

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
                self.total += 1
            elif isinstance(data, list):
                for item in data:
                    if isinstance(item, str):
                        self.content.append(item)
                        self.total += 1
        else:
            raise ValueError("Improper text data")


class LogProcessor(DataProcessor):
    def __init__(self):
        super().__init__()
        self.proc_name = "Log Processor"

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
                self.total += 1
            elif isinstance(data, list):
                for item in data:
                    self.content.append(": ".join(item.values()))
                    self.total += 1
        else:
            raise ValueError("Improper log data")


class DataStream:
    def __init__(self) -> None:
        self.processors: list = []

    def register_processor(self, proc: DataProcessor) -> None:
        self.processors.append(proc)

    def process_stream(self, stream: list[Any]) -> None:
        self.total = len(stream)
        for item in stream:
            processed = False
            for proc in self.processors:
                if proc.validate(item):
                    proc.ingest(item)
                    processed = True
                    break

            if not processed:
                print("DataStream error - Can't process element in stream: "
                      f"{item}"
                      )

    def print_processors_stats(self) -> None:
        print("== DataStream statistics ==")
        if not self.processors:
            print("No processor found, no data\n")
            return
        for proc in self.processors:
            print(
                f"{proc.proc_name}: "
                f"total {proc.total} items processed, "
                f"remaining {len(proc.content)} on processor"
                )


def data_stream():
    stream = [
        'Hello world',
        [3.14, -1, 2.71],
        [
            {
                'log_level': 'WARNING',
                'log_message': 'Telnet access! Use ssh instead'
            },
            {
                'log_level': 'INFO',
                'log_message': 'User wil isconnected'
            }
        ],
        42,
        ['Hi', 'five']
        ]

    print("=== Code Nexus - Data Stream ===\n")

    print("Initialize Data Stream...")
    data_stream = DataStream()
    numeric_processor = NumericProcessor()
    text_processor = TextProcessor()
    log_processor = LogProcessor()

    data_stream.print_processors_stats()

    print("Registering Numeric Processor\n")
    print(f"Send first batch of data on stream: {stream}")
    data_stream.register_processor(numeric_processor)
    data_stream.process_stream(stream)
    data_stream.print_processors_stats()

    print("\nRegistering other data processors")
    print("Send the same batch again")
    data_stream.register_processor(text_processor)
    data_stream.register_processor(log_processor)
    data_stream.process_stream(stream)
    data_stream.print_processors_stats()

    for _ in range(3):
        numeric_processor.output()

    for _ in range(2):
        text_processor.output()

    for _ in range(1):
        log_processor.output()

    print("\nConsume some elements from the data processors: "
          "Numeric 3, Text 2, Log 1"
          )
    data_stream.print_processors_stats()


if __name__ == "__main__":
    data_stream()

from abc import ABC, abstractmethod
from typing import Any, Protocol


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


class ExportPlugin(Protocol):
    """ Blueprint for CSVExport and JSONExport"""

    def process_output(self, data: list[tuple[int, str]]) -> None:
        ...


class CSVExport:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        print("CSV Output:")
        item_lst = []

        for _, content in data:
            item_lst.append(content)
        print(",".join(item_lst))


class JSONExport:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        print("JSON Output:")
        item_lst = []

        for rank, content in data:
            item_lst.append(f'"item {rank}": "{content}"')
        print("{" + ", ".join(item_lst) + "}")


def data_pipeline() -> None:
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

    second_stream = [
        21,
        ['I love AI', 'LLMs are wonderful', 'Stay healthy'],
        [
            {
                'log_level': 'ERROR',
                'log_message': '500 server crash'
            },
            {
                'log_level': 'NOTICE',
                'log_message': 'Certificateexpires in 10 days'
            }
        ],
        [32, 42, 64, 84, 128, 168],
        'World hello'
    ]
    num_list = []
    text_list = []
    log_list = []

    print("=== Code Nexus - Data Pipeline ===\n")
    print("Initialize Data Stream...\n")
    data_stream = DataStream()
    numeric_processor = NumericProcessor()
    text_processor = TextProcessor()
    log_processor = LogProcessor()

    data_stream.print_processors_stats()

    print("Registering Processors\n")
    print(f"Send first batch of data on stream: {stream}\n")
    data_stream.register_processor(numeric_processor)
    data_stream.register_processor(text_processor)
    data_stream.register_processor(log_processor)
    data_stream.process_stream(stream)
    data_stream.print_processors_stats()

    print("\nSend 3 processed data from each processor to a CSV plugin:")
    csv_plugin = CSVExport()
    for _ in range(3):
        if numeric_processor.content:
            num_list.append(numeric_processor.output())
        if text_processor.content:
            text_list.append(text_processor.output())
        if log_processor.content:
            log_list.append(log_processor.output())

    csv_plugin.process_output(num_list)
    csv_plugin.process_output(text_list)
    csv_plugin.process_output(log_list)

    print()
    data_stream.print_processors_stats()
    print(f"\nSend another batch of data: {second_stream}\n")
    data_stream.process_stream(second_stream)
    data_stream.print_processors_stats()

    print("\nSend 5 processed data from each processor to a JSON plugin:")
    json_plugin = JSONExport()
    num_list = []
    text_list = []
    log_list = []
    for _ in range(5):
        if numeric_processor.content:
            num_list.append(numeric_processor.output())
        if text_processor.content:
            text_list.append(text_processor.output())
        if log_processor.content:
            log_list.append(log_processor.output())

    json_plugin.process_output(num_list)
    json_plugin.process_output(text_list)
    json_plugin.process_output(log_list)

    print()
    data_stream.print_processors_stats()


if __name__ == "__main__":
    data_pipeline()

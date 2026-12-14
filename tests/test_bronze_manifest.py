import csv
import json
import re
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
TABLES = json.loads(
    (REPOSITORY_ROOT / "jobs" / "bronze_tables.json").read_text(encoding="utf-8")
)


class BronzeManifestTests(unittest.TestCase):
    def test_manifest_tables_match_available_csv_files(self) -> None:
        csv_tables = {
            path.stem for path in (REPOSITORY_ROOT / "data" / "inbox").glob("*.csv")
        }
        self.assertEqual(set(TABLES), csv_tables)

    def test_manifest_columns_match_csv_headers(self) -> None:
        for table_name, columns in TABLES.items():
            with self.subTest(table=table_name):
                source_path = (
                    REPOSITORY_ROOT / "data" / "inbox" / f"{table_name}.csv"
                )
                with source_path.open(encoding="utf-8", newline="") as source_file:
                    csv_header = next(csv.reader(source_file))

                configured_columns = [column_name for column_name, _ in columns]
                self.assertEqual(configured_columns, csv_header)
                self.assertEqual(len(configured_columns), len(set(configured_columns)))

    def test_manifest_types_are_supported(self) -> None:
        supported_types = {"date", "integer", "long", "string"}
        decimal_type = re.compile(r"decimal\(\d+,\s*\d+\)")

        for table_name, columns in TABLES.items():
            for column_name, type_name in columns:
                with self.subTest(table=table_name, column=column_name):
                    self.assertTrue(
                        type_name in supported_types
                        or decimal_type.fullmatch(type_name) is not None,
                        f"Unsupported type: {type_name}",
                    )


if __name__ == "__main__":
    unittest.main()

import unittest

from pipeline import CSV_COLUMNS, CSVValidationError, serialize_jsonl, transform_csv


def make_csv(rows: list[list[str]]) -> bytes:
    header = ",".join(CSV_COLUMNS)
    return ("\n".join([header] + [",".join(row) for row in rows]) + "\n").encode()


def valid_row(**overrides: str) -> list[str]:
    values = {
        "Date": "2023-01-01",
        "Product_ID": "P001",
        "Base_Sales": "50",
        "Marketing_Campaign": "social media",
        "Marketing_Effect": "1.25",
        "Seasonal_Trend": "spring",
        "Seasonal_Effect": "1.0",
        "Price": "12.5",
        "Discount": "0.1",
        "Competitor_Price": "14.0",
        "Stock_Availability": "30",
        "Public_Holiday": "false",
        "Demand": "100",
    }
    values.update(overrides)
    return [values[column] for column in CSV_COLUMNS]


class PipelineTests(unittest.TestCase):
    def test_transform_cleans_deduplicates_and_aggregates(self) -> None:
        rows = [
            valid_row(),
            valid_row(),
            valid_row(Product_ID="P002", Demand="200", Marketing_Campaign=""),
            valid_row(Date="not-a-date"),
        ]

        result = transform_csv(make_csv(rows), "upload-1")

        self.assertEqual(result.input_rows, 4)
        self.assertEqual(result.rejected_rows, 1)
        self.assertEqual(result.duplicates_removed, 1)
        self.assertEqual(len(result.silver), 2)
        self.assertIsInstance(result.silver[0]["public_holiday"], bool)
        self.assertEqual(result.silver[0]["marketing_campaign"], "Social Media")
        self.assertEqual(result.silver[1]["marketing_campaign"], "Unknown")
        self.assertEqual(len(result.gold), 2)
        self.assertEqual(result.gold[0]["total_demand"], 100)

    def test_missing_required_column_is_rejected(self) -> None:
        content = b"Date,Product_ID\n2023-01-01,P001\n"

        with self.assertRaisesRegex(CSVValidationError, "missing required columns"):
            transform_csv(content, "upload-1")

    def test_jsonl_ends_each_document_with_a_newline(self) -> None:
        self.assertEqual(serialize_jsonl([{"id": "one"}, {"id": "two"}]), b'{"id":"one"}\n{"id":"two"}\n')


if __name__ == "__main__":
    unittest.main()

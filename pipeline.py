import csv
import io
import math
from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from typing import Any


CSV_COLUMNS = (
    "Date",
    "Product_ID",
    "Base_Sales",
    "Marketing_Campaign",
    "Marketing_Effect",
    "Seasonal_Trend",
    "Seasonal_Effect",
    "Price",
    "Discount",
    "Competitor_Price",
    "Stock_Availability",
    "Public_Holiday",
    "Demand",
)


class CSVValidationError(ValueError):
    pass


@dataclass
class PipelineData:
    bronze: list[dict[str, Any]]
    silver: list[dict[str, Any]]
    gold: list[dict[str, Any]]
    input_rows: int
    rejected_rows: int
    duplicates_removed: int


def _required_text(row: dict[str, str | None], column: str) -> str:
    value = (row.get(column) or "").strip()
    if not value:
        raise ValueError(f"{column} is required")
    return value


def _integer(row: dict[str, str | None], column: str) -> int:
    return int(_required_text(row, column))


def _number(row: dict[str, str | None], column: str) -> float:
    value = float(_required_text(row, column))
    if not math.isfinite(value):
        raise ValueError(f"{column} must be finite")
    return value


def _clean_row(row: dict[str, str | None]) -> dict[str, Any]:
    date_value = date.fromisoformat(_required_text(row, "Date")).isoformat()
    holiday_value = _required_text(row, "Public_Holiday").lower()
    if holiday_value not in {"true", "false"}:
        raise ValueError("Public_Holiday must be true or false")

    return {
        "date": date_value,
        "product_id": _required_text(row, "Product_ID"),
        "base_sales": _integer(row, "Base_Sales"),
        "marketing_campaign": (row.get("Marketing_Campaign") or "").strip().title()
        or "Unknown",
        "marketing_effect": _number(row, "Marketing_Effect"),
        "seasonal_trend": (row.get("Seasonal_Trend") or "").strip().title()
        or "Unknown",
        "seasonal_effect": _number(row, "Seasonal_Effect"),
        "price": _number(row, "Price"),
        "discount": _number(row, "Discount"),
        "competitor_price": _number(row, "Competitor_Price"),
        "stock_availability": _integer(row, "Stock_Availability"),
        "public_holiday": holiday_value == "true",
        "demand": _integer(row, "Demand"),
    }


def _aggregate(silver_rows: list[dict[str, Any]], upload_id: str) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str], dict[str, Any]] = defaultdict(
        lambda: {
            "record_count": 0,
            "total_demand": 0,
            "total_base_sales": 0,
            "price_sum": 0.0,
            "discount_sum": 0.0,
            "stock_sum": 0,
        }
    )

    for row in silver_rows:
        group = groups[(row["date"], row["product_id"])]
        group["record_count"] += 1
        group["total_demand"] += row["demand"]
        group["total_base_sales"] += row["base_sales"]
        group["price_sum"] += row["price"]
        group["discount_sum"] += row["discount"]
        group["stock_sum"] += row["stock_availability"]

    gold_rows = []
    for index, ((date_value, product_id), totals) in enumerate(sorted(groups.items())):
        count = totals["record_count"]
        gold_rows.append(
            {
                "id": f"{upload_id}-gold-{index}",
                "upload_id": upload_id,
                "date": date_value,
                "product_id": product_id,
                "record_count": count,
                "total_demand": totals["total_demand"],
                "average_demand": round(totals["total_demand"] / count, 6),
                "total_base_sales": totals["total_base_sales"],
                "average_price": round(totals["price_sum"] / count, 6),
                "average_discount": round(totals["discount_sum"] / count, 6),
                "average_stock_availability": round(totals["stock_sum"] / count, 6),
            }
        )
    return gold_rows


def transform_csv(content: bytes, upload_id: str) -> PipelineData:
    try:
        text = content.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise CSVValidationError("CSV must use UTF-8 encoding") from exc

    reader = csv.DictReader(io.StringIO(text, newline=""))
    headers = reader.fieldnames
    if not headers:
        raise CSVValidationError("CSV is empty or has no header row")
    if len(headers) != len(set(headers)):
        raise CSVValidationError("CSV header contains duplicate column names")
    missing_columns = sorted(set(CSV_COLUMNS) - set(headers))
    if missing_columns:
        raise CSVValidationError(
            "CSV is missing required columns: " + ", ".join(missing_columns)
        )

    bronze_rows: list[dict[str, Any]] = []
    silver_rows: list[dict[str, Any]] = []
    seen_rows: set[tuple[Any, ...]] = set()
    rejected_rows = 0
    duplicates_removed = 0

    try:
        for source_row, raw_row in enumerate(reader, start=2):
            bronze_rows.append(
                {
                    "id": f"{upload_id}-bronze-{source_row}",
                    "upload_id": upload_id,
                    "source_row": source_row,
                    **{header: raw_row.get(header) for header in headers},
                }
            )
            try:
                cleaned = _clean_row(raw_row)
            except (TypeError, ValueError):
                rejected_rows += 1
                continue

            row_key = tuple(cleaned.values())
            if row_key in seen_rows:
                duplicates_removed += 1
                continue
            seen_rows.add(row_key)
            silver_rows.append(
                {
                    "id": f"{upload_id}-silver-{source_row}",
                    "upload_id": upload_id,
                    "source_row": source_row,
                    **cleaned,
                }
            )
    except csv.Error as exc:
        raise CSVValidationError(f"Unable to parse CSV: {exc}") from exc

    input_rows = len(bronze_rows)
    if input_rows == 0:
        raise CSVValidationError("CSV contains no data rows")
    if not silver_rows:
        raise CSVValidationError("CSV contains no valid, unique data rows")

    return PipelineData(
        bronze=bronze_rows,
        silver=silver_rows,
        gold=_aggregate(silver_rows, upload_id),
        input_rows=input_rows,
        rejected_rows=rejected_rows,
        duplicates_removed=duplicates_removed,
    )


def serialize_jsonl(rows: list[dict[str, Any]]) -> bytes:
    import json

    return (
        "".join(
            json.dumps(row, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
            + "\n"
            for row in rows
        ).encode("utf-8")
    )

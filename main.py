import os
from collections import defaultdict
from typing import Any
from uuid import uuid4

from azure.core.exceptions import ResourceExistsError
from azure.cosmos import ContainerProxy, CosmosClient, PartitionKey
from azure.storage.blob import BlobServiceClient, ContentSettings
from fastapi import FastAPI, File, HTTPException, UploadFile

from pipeline import CSVValidationError, PipelineData, serialize_jsonl, transform_csv


app = FastAPI(title="Demand Forecasting Data Pipeline")

STORAGE_CONTAINER = os.getenv("AZURE_STORAGE_CONTAINER", "demand-forecasting")
COSMOS_DATABASE = os.getenv("COSMOS_DATABASE", "demand_forecasting")
COSMOS_BATCH_SIZE = 100


def _required_setting(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Required environment variable {name} is not set")
    return value


def _storage_container(service: BlobServiceClient):
    container = service.get_container_client(STORAGE_CONTAINER)
    try:
        container.create_container()
    except ResourceExistsError:
        pass
    return container


def _upload_and_read_raw_blob(upload_id: str, raw_content: bytes) -> tuple[str, bytes]:
    connection_string = _required_setting("AZURE_STORAGE_CONNECTION_STRING")
    service = BlobServiceClient.from_connection_string(connection_string)
    try:
        container = _storage_container(service)
        blob_name = f"bronze/{upload_id}.csv"
        blob = container.get_blob_client(blob_name)
        blob.upload_blob(
            data=raw_content,
            overwrite=False,
            content_settings=ContentSettings(content_type="text/csv; charset=utf-8"),
        )
        return blob_name, blob.download_blob().readall()
    finally:
        service.close()


def _upload_derived_blob_layers(upload_id: str, data: PipelineData) -> dict[str, str]:
    connection_string = _required_setting("AZURE_STORAGE_CONNECTION_STRING")
    service = BlobServiceClient.from_connection_string(connection_string)
    try:
        container = _storage_container(service)
        blob_names = {
            "silver": f"silver/{upload_id}.jsonl",
            "gold": f"gold/{upload_id}.jsonl",
        }
        container.upload_blob(
            name=blob_names["silver"],
            data=serialize_jsonl(data.silver),
            overwrite=False,
            content_settings=ContentSettings(
                content_type="application/x-ndjson; charset=utf-8"
            ),
        )
        container.upload_blob(
            name=blob_names["gold"],
            data=serialize_jsonl(data.gold),
            overwrite=False,
            content_settings=ContentSettings(
                content_type="application/x-ndjson; charset=utf-8"
            ),
        )
        return blob_names
    finally:
        service.close()


def _upsert_layer(
    container: ContainerProxy,
    documents: list[dict[str, Any]],
    partition_field: str,
) -> None:
    partitions: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for document in documents:
        partitions[document[partition_field]].append(document)

    for partition_value, partition_documents in partitions.items():
        for start in range(0, len(partition_documents), COSMOS_BATCH_SIZE):
            batch = partition_documents[start : start + COSMOS_BATCH_SIZE]
            container.execute_item_batch(
                batch_operations=[("upsert", (document,)) for document in batch],
                partition_key=partition_value,
            )


def _load_cosmos_layers(data: PipelineData) -> None:
    endpoint = _required_setting("COSMOS_ENDPOINT")
    key = _required_setting("COSMOS_KEY")
    client = CosmosClient(
        endpoint,
        credential=key,
        enable_endpoint_discovery=False,
    )
    try:
        database = client.create_database_if_not_exists(id=COSMOS_DATABASE)
        containers = {
            "bronze": database.create_container_if_not_exists(
                id="bronze",
                partition_key=PartitionKey(path="/upload_id"),
            ),
            "silver": database.create_container_if_not_exists(
                id="silver",
                partition_key=PartitionKey(path="/date"),
            ),
            "gold": database.create_container_if_not_exists(
                id="gold",
                partition_key=PartitionKey(path="/date"),
            ),
        }
        _upsert_layer(containers["bronze"], data.bronze, "upload_id")
        _upsert_layer(containers["silver"], data.silver, "date")
        _upsert_layer(containers["gold"], data.gold, "date")
    finally:
        client.close()


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/upload", status_code=201)
def upload_csv(file: UploadFile = File(...)) -> dict[str, object]:
    if not file.filename or not file.filename.lower().endswith(".csv"):
        raise HTTPException(status_code=400, detail="Upload a file with a .csv extension")

    raw_content = file.file.read()
    if not raw_content:
        raise HTTPException(status_code=400, detail="The uploaded CSV is empty")

    upload_id = str(uuid4())
    raw_blob_name, downloaded_content = _upload_and_read_raw_blob(
        upload_id, raw_content
    )
    try:
        data = transform_csv(downloaded_content, upload_id)
    except CSVValidationError as exc:
        raise HTTPException(
            status_code=422,
            detail=f"{exc}. Original file is retained at {raw_blob_name}.",
        ) from exc

    blob_names = {
        "bronze": raw_blob_name,
        **_upload_derived_blob_layers(upload_id, data),
    }
    _load_cosmos_layers(data)

    return {
        "upload_id": upload_id,
        "input_rows": data.input_rows,
        "bronze_rows": len(data.bronze),
        "silver_rows": len(data.silver),
        "gold_rows": len(data.gold),
        "rejected_rows": data.rejected_rows,
        "duplicates_removed": data.duplicates_removed,
        "blob_paths": blob_names,
        "cosmos_containers": ["bronze", "silver", "gold"],
    }

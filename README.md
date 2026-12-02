# Azure demand forecasting ingestion pipeline

The FastAPI service accepts a CSV at `POST /upload`, writes the original file
to Azure Blob Storage, then reads that Bronze blob back for transformation.
The Silver and Gold JSONL files are also written to Blob Storage, and all
three layer records are upserted into corresponding Azure Cosmos DB containers.

## Configure and run

Install the Python dependencies and set the service connection details:

```powershell
python -m pip install -r requirements.txt
$env:AZURE_STORAGE_CONNECTION_STRING = "<Azure Storage connection string>"
$env:COSMOS_ENDPOINT = "<Azure Cosmos DB endpoint>"
$env:COSMOS_KEY = "<Azure Cosmos DB key>"
```

By default, the service uses the `demand-forecasting` Blob Storage container
and the `demand_forecasting` Cosmos DB database. Override these with
`AZURE_STORAGE_CONTAINER` and `COSMOS_DATABASE` if needed.

Start the API:

```powershell
uvicorn main:app --reload
```

Open `http://127.0.0.1:8000/docs` to upload a CSV, or submit it from PowerShell:

```powershell
curl.exe -X POST "http://127.0.0.1:8000/upload" `
  -F "file=@demand_forecasting_data.csv"
```

`GET /health` checks that the API process is responsive. It does not check the
availability of Azure services.

## Layer behavior

- **Bronze:** stores the original uploaded bytes at `bronze/<upload-id>.csv`.
  Cosmos receives one document per source row with its original CSV values.
- **Silver:** stores typed JSONL rows at `silver/<upload-id>.jsonl`. Dates and
  category labels are standardized, empty campaign/season values become
  `Unknown`, invalid rows are rejected, and duplicate cleaned rows are removed.
- **Gold:** stores one JSONL record per date and product at
  `gold/<upload-id>.jsonl`, with demand and base-sales totals plus average
  demand, price, discount, and stock availability.

The service creates the Blob container, Cosmos database, and three Cosmos
containers if they do not already exist. Bronze documents use `/upload_id` as
their partition key; Silver and Gold use `/date`. Cosmos writes are grouped
into same-partition transactional batches of at most 100 documents.

## Validate

```powershell
python -m unittest discover -s tests
```

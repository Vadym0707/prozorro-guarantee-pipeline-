# Prozorro Bank Guarantee Tender Pipeline

Fetches tenders from Ukraine's [Prozorro](https://prozorro.gov.ua/) public procurement API, filters for those requiring a bank guarantee, and exports the results to CSV + Google Sheets.

## How It Works

The pipeline runs in two stages:

1. **`fetch_data.py`** -- Queries the Prozorro API v2.5 for tenders created on a target date (defaults to yesterday, Kyiv timezone). Paginates through all results, fetches each tender's details in parallel (10 workers, batches of 50), filters for tenders where a bank guarantee amount > 0 exists (at tender or lot level), and writes matched results to `tender.csv` and `tender.json`.

2. **`export_to_gsheet.py`** -- Reads `tender.csv` and appends new rows to a Google Sheet, deduplicating by Tender ID to avoid re-inserting on repeated runs.

### Output Fields

| Column | Source |
|---|---|
| Tender ID | `tenderID` |
| Beneficiary Name | `procuringEntity.name` |
| Beneficiary Code (EDRPOU) | `procuringEntity.identifier.id` |
| Guarantee Amount | `guarantee.amount` + `guarantee.currency` (tender or first lot) |
| CPV Code | Unique `items[].classification.id` values |
| Submission Deadline | `tenderPeriod.endDate` |
| Tender Link | `https://prozorro.gov.ua/tender/{tenderID}` |

## Setup

### Requirements

```
pip install requests gspread google-auth
```

### Google Sheets Auth

Place a GCP service account JSON key file in the project root. Update the filename and spreadsheet ID in `export_to_gsheet.py`:

```python
CREDENTIALS_PATH = "your-service-account-key.json"
SPREADSHEET_ID = "your-google-sheet-id"
```

Share the target Google Sheet with the service account email (Editor access).

## Usage

```bash
# Fetch yesterday's tenders (default)
python fetch_data.py

# Fetch tenders for a specific date
python fetch_data.py 2025-03-25

# Push CSV results to Google Sheets
python export_to_gsheet.py
```

## Configuration

Key constants in `fetch_data.py`:

| Constant | Default | Description |
|---|---|---|
| `MAX_WORKERS` | 10 | Concurrent threads for detail fetches |
| `BATCH_SIZE` | 50 | Tenders per parallel batch |
| `MAX_RETRIES` | 3 | Retry attempts per API call |
| `BACKOFF_BASE` | 2 | Exponential backoff base (seconds) |
| `PAGE_LIMIT` | 100 | Tenders per API page |

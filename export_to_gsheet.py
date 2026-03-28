"""
Prozorro Pipeline — Google Sheets Export
Reads tender.csv and pushes rows to Google Sheet, skipping duplicates by Tender ID.

Usage:
  python export_to_gsheet.py
"""

import csv
import logging

import gspread
from google.oauth2.service_account import Credentials

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]

HEADERS = [
    "Tender ID",
    "Beneficiary Name",
    "Beneficiary Code (EDRPOU)",
    "Guarantee Amount",
    "CPV Code",
    "Submission Deadline",
    "Tender Link",
]

CREDENTIALS_PATH = r"C:\Users\PREET\Downloads\fetch pronzo\pronzo-57f711f3dc2f.json"
SPREADSHEET_ID = "1cdj3S30OXji8VP8EAE4p5xV99WO6ZL5PvFFS0KZc6-I"
WORKSHEET_NAME = "Sheet1"
CSV_PATH = "tender.csv"


def get_credentials() -> Credentials:
    return Credentials.from_service_account_file(CREDENTIALS_PATH, scopes=SCOPES)


def read_csv(path: str) -> list[list[str]]:
    rows = []
    with open(path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for record in reader:
            rows.append([record.get(h, "") for h in HEADERS])
    return rows


def push_to_sheet(rows: list[list[str]]):
    creds = get_credentials()
    client = gspread.authorize(creds)
    sheet = client.open_by_key(SPREADSHEET_ID)

    try:
        ws = sheet.worksheet(WORKSHEET_NAME)
    except gspread.exceptions.WorksheetNotFound:
        ws = sheet.add_worksheet(title=WORKSHEET_NAME, rows=1000, cols=len(HEADERS))
        log.info("Created new worksheet: %s", WORKSHEET_NAME)

    existing = ws.get_all_values()

    # Add headers if sheet is empty
    if not existing:
        ws.append_row(HEADERS, value_input_option="USER_ENTERED")
        log.info("Added header row")
        existing_ids = set()
    else:
        # Column A (index 0) is Tender ID — collect all existing IDs
        existing_ids = set()
        for row in existing[1:]:  # skip header row
            if row:
                existing_ids.add(row[0])
        log.info("Found %d existing tender IDs in sheet", len(existing_ids))

    # Filter out duplicates
    new_rows = [row for row in rows if row[0] not in existing_ids]
    dupes = len(rows) - len(new_rows)

    if dupes:
        log.info("Skipped %d duplicate(s) already in sheet", dupes)

    if not new_rows:
        log.info("No new rows to append.")
        return

    ws.append_rows(new_rows, value_input_option="USER_ENTERED")
    log.info("Appended %d new rows to '%s'", len(new_rows), WORKSHEET_NAME)


def main():
    rows = read_csv(CSV_PATH)
    log.info("Read %d rows from %s", len(rows), CSV_PATH)
    push_to_sheet(rows)


if __name__ == "__main__":
    main()
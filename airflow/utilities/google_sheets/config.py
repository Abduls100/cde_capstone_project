"""Settings for the Google Sheets ingestion."""

import os

SECRET_NAME = "/cdebite/google/service_account"
SCOPES = ["https://www.googleapis.com/auth/spreadsheets.readonly"]
DEST_ROOT = "raw/google_sheets"


def get_sheet_ids():
    """Read the spreadsheet IDs from the comma-separated GOOGLE_SHEET_IDS variable."""
    ids = [i.strip() for i in os.getenv("GOOGLE_SHEET_IDS", "").split(",") if i.strip()]
    if not ids:
        raise ValueError("GOOGLE_SHEET_IDS is empty")
    return ids

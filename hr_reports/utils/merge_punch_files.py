# merge_punch_files.py
"""
Utility to merge multiple single-day punch report Excel files into ONE
combined monthly Excel (with a Date column added per file), so it can be
uploaded as a single Crystal Attendance Upload record instead of 30
separate daily uploads.

Each input file is assumed to be a single day's punch report, with the
date encoded in the FILENAME (e.g. "01.07.2026.xlsx", "02_07_2026.xlsx").
"""

import os
import re
import json
import frappe
import pandas as pd
from datetime import datetime


def _parse_date_from_filename(filename: str):
    """Try a few common filename date patterns: DD.MM.YYYY, DD_MM_YYYY, DD-MM-YYYY"""
    name = os.path.splitext(filename)[0]
    match = re.search(r"(\d{1,2})[._-](\d{1,2})[._-](\d{4})", name)
    if not match:
        return None
    day, month, year = match.groups()
    try:
        return datetime(int(year), int(month), int(day)).strftime("%Y-%m-%d")
    except ValueError:
        return None


@frappe.whitelist()
def merge_uploaded_files(file_urls):
    """
    file_urls: list (or JSON string) of file_url strings already uploaded
    via Frappe's standard upload_file API.

    Returns: dict with file_url of the newly created MERGED excel file.
    """
    if isinstance(file_urls, str):
        file_urls = json.loads(file_urls)

    if not file_urls:
        frappe.throw("No files provided to merge.")

    all_dfs = []
    skipped = []

    for file_url in file_urls:
        file_doc = frappe.get_doc("File", {"file_url": file_url})
        local_path = file_doc.get_full_path()
        filename = os.path.basename(local_path)

        date_str = _parse_date_from_filename(filename)
        if not date_str:
            skipped.append(filename)
            continue

        df = pd.read_excel(local_path, dtype=object)
        df.insert(0, "Date", date_str)  # add Date as first column
        all_dfs.append(df)

    if not all_dfs:
        frappe.throw(
            f"Could not parse dates from any filenames. Skipped: {skipped}. "
            "Filenames must contain a date like DD.MM.YYYY or DD_MM_YYYY."
        )

    combined = pd.concat(all_dfs, ignore_index=True)

    merged_dir = frappe.get_site_path("private", "files", "merged_punch_uploads")
    os.makedirs(merged_dir, exist_ok=True)
    merged_filename = f"merged_punch_{frappe.generate_hash(length=8)}.xlsx"
    merged_path = os.path.join(merged_dir, merged_filename)
    combined.to_excel(merged_path, index=False)

    with open(merged_path, "rb") as f:
        content = f.read()

    merged_file_doc = frappe.get_doc({
        "doctype": "File",
        "file_name": merged_filename,
        "is_private": 1,
        "content": content,
    })
    merged_file_doc.save(ignore_permissions=True)
    frappe.db.commit()

    return {
        "file_url": merged_file_doc.file_url,
        "total_rows": len(combined),
        "files_merged": len(all_dfs),
        "skipped": skipped,
    }


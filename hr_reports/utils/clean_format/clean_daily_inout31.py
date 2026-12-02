# clean_daily_inout31.py
"""
Cleaner for KCL MUNDRA PUNCH REPORT (monthly matrix format).

Source file layout:
  - Row 0: "Name of the Principal Employer : ..." (title)
  - Row 1: "For the Month of : Jul-2026"  (also carries the period range)
  - Row 2: headers - Sl.No., Entry Pass No, Name of Workman,
    Father's/Husband's Name, Contractor name, Department, Sub Area,
    Work Order, EIC, Trade, Skill, then one column per day of the month
    (e.g. "01-Wed", "02-Thu", ...), followed by Total Present Days /
    Total Leave Days / Total C-Off / Total Holidays / Total Weekly-Off /
    Total Paid Days / Total Unpaid Days summary columns.
  - Row 3+: one row per workman. Each day column holds a status code.

This is a pure attendance-status report - there are no in/out punch times
anywhere in the file, so In Time / Out Time / Working Hours / Shift /
Over Time are always left blank for every record.

Status mapping (source code -> Attendance Status), derived by reverse
engineering the Total Present Days / Total Unpaid Days summary columns:
  - P     -> Present   (full day, paid)
  - HD    -> Half Day  (half paid, half unpaid)
  - UHD   -> Half Day  (present half day, but fully unpaid)
  - A     -> Absent
  - SP    -> Absent    (single punch, no checkout recorded)
  - LHD   -> Absent    (despite the "HD" in the name, contributes 0 to
    Total Present Days - it's a full unpaid day, not a worked half day)
  - ULHD  -> Absent    (same reasoning as LHD)
"""

import os
import re
from datetime import datetime
from typing import Optional

import frappe
import pandas as pd


# -------------------------
# Helpers
# -------------------------
def parse_month_year(input_path: str) -> Optional[datetime]:
    """
    Parse the report month/year from the header rows (e.g. "For the Month of : Jul-2026")
    or fallback to the filename.
    Returns a datetime set to the 1st of that month, or None if not found.
    """
    try:
        raw = pd.read_excel(input_path, header=None, nrows=10)
        for i in range(len(raw)):
            for val in raw.iloc[i].tolist():
                if pd.isna(val):
                    continue
                text = str(val)
                m = re.search(r'([A-Za-z]{3,9})[\s\-]+(\d{4})', text)
                if m and ("month" in text.lower() or "period" in text.lower() or "attendance" in text.lower()):
                    try:
                        return datetime.strptime(f"{m.group(1)[:3]}-{m.group(2)}", "%b-%Y")
                    except Exception:
                        pass
    except Exception as e:
        print(f"[parse_month_year] Error reading excel: {e}")

    # Fallback to filename (e.g. "... Sep 2026.xls" or "... Sep-2026.xls")
    try:
        base = os.path.basename(input_path)
        m = re.search(r'\b(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*[\s\-_]+(\d{4})\b', base, re.IGNORECASE)
        if m:
            return datetime.strptime(f"{m.group(1)[:3].title()}-{m.group(2)}", "%b-%Y")
    except Exception as e:
        print(f"[parse_month_year] Error parsing filename: {e}")

    return None


def normalize_id(id_val) -> str:
    """Normalize an Entry Pass No (may come in as int64) to a plain string."""
    if id_val is None or (isinstance(id_val, float) and pd.isna(id_val)):
        return ""
    if isinstance(id_val, float) and id_val.is_integer():
        return str(int(id_val))
    return str(id_val).strip()


STATUS_MAP = {
    "P": "Present",
    "HD": "Half Day",
    "UHD": "Half Day",
    "A": "Absent",
    "SP": "Absent",
    "LHD": "Absent",
    "ULHD": "Absent",
}


def map_status(status_code: str) -> Optional[str]:
    """
    Map the source day-cell status code to an Attendance Status.
    Returns None for unrecognized/blank codes so the caller can skip them.
    """
    code = str(status_code).strip().upper() if pd.notna(status_code) else ""
    if not code:
        return None

    if code in STATUS_MAP:
        return STATUS_MAP[code]

    print(f"[map_status] Unrecognized status code '{status_code}' - skipping cell")
    return None


# -------------------------
# Main cleaning function
# -------------------------
def clean_daily_inout31(input_path: str, output_path: str, company: str = None, branch: str = None) -> pd.DataFrame:
    print("=" * 80)
    print("[clean_daily_inout31] Starting - KCL MUNDRA PUNCH REPORT (monthly matrix)")
    print(f"[clean_daily_inout31] Input: {input_path}")
    print(f"[clean_daily_inout31] Output: {output_path}")
    print("=" * 80)

    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")

    month_start = parse_month_year(input_path)
    if not month_start:
        raise ValueError("Could not determine report month from 'For the Month of : ...' row")
    print(f"[clean_daily_inout31] Report month: {month_start:%B %Y}")

    # Detect header row dynamically
    header_row = 2
    df = pd.read_excel(input_path, header=header_row)
    df.columns = [str(c).strip() for c in df.columns]

    if not any("entry pass" in c.lower() for c in df.columns):
        for h in [0, 1, 3, 4, 5]:
            try:
                temp_df = pd.read_excel(input_path, header=h)
                temp_cols = [str(c).strip() for c in temp_df.columns]
                if any("entry pass" in c.lower() for c in temp_cols):
                    df = temp_df
                    df.columns = temp_cols
                    header_row = h
                    break
            except Exception:
                pass

    print(f"[clean_daily_inout31] Header row: {header_row}, Raw shape: {df.shape}")
    print(f"[clean_daily_inout31] Columns: {df.columns.tolist()}")

    entry_pass_col = next((c for c in df.columns if "entry pass" in c.lower()), None)
    workman_col = next((c for c in df.columns if "workman" in c.lower() or "employee name" in c.lower() or "workmen" in c.lower()), None)
    contractor_col = next((c for c in df.columns if "contractor" in c.lower()), None)

    if not entry_pass_col:
        raise ValueError(f"Could not find 'Entry Pass No' column in headers: {df.columns.tolist()[:15]}")

    # Day columns: "01-Wed", "01-Sep", or "01", etc.
    day_cols = []
    for c in df.columns:
        m = re.match(r'^\s*(\d{1,2})(?:[-_][A-Za-z]{3,4})?\s*$', str(c))
        if m:
            day_num = int(m.group(1))
            if 1 <= day_num <= 31:
                day_cols.append(c)

    if not day_cols:
        raise ValueError("No day columns (e.g. '01-Wed' or '01') found in input")

    # Pre-compute date string for each day column, skipping days that don't
    # exist in this month (e.g. a "31-..." column in a 30-day month).
    date_for_col = {}
    for col in day_cols:
        m = re.match(r'^\s*(\d{1,2})', str(col))
        if m:
            day_num = int(m.group(1))
            try:
                date_for_col[col] = datetime(month_start.year, month_start.month, day_num).strftime("%Y-%m-%d")
            except ValueError:
                continue

    print(f"[clean_daily_inout31] Found {len(date_for_col)} valid day columns")

    records = []

    for idx, row in df.iterrows():
        try:
            entry_pass = row.get(entry_pass_col)
            if pd.isna(entry_pass):
                continue

            token = normalize_id(entry_pass)
            if not token:
                continue

            workmen = str(row.get(workman_col, "")).strip() if workman_col and pd.notna(row.get(workman_col)) else ""
            contractor = str(row.get(contractor_col, "")).strip() if contractor_col and pd.notna(row.get(contractor_col)) else ""

            try:
                emp_code = (
                    frappe.db.get_value("Employee", {"attendance_device_id": token}, "name")
                    or frappe.db.get_value("Employee", {"attendance_device_id": str(entry_pass).strip()}, "name")
                    or frappe.db.get_value("Employee", {"name": token}, "name")
                    or (frappe.db.get_value("Employee", {"employee_name": workmen}, "name") if workmen else None)
                    or ""
                )
                if not emp_code:
                    print(f"[clean_daily_inout31] Warning: No Employee found for Entry Pass No {token} / Name '{workmen}' - keeping blank")
            except Exception as e:
                emp_code = ""
                print(f"[clean_daily_inout31] Error looking up Entry Pass No {token}: {e} - keeping blank")

            for col, date_str in date_for_col.items():
                status = map_status(row.get(col))
                if status is None:
                    continue

                record = {
                    "Attendance Date": date_str,
                    "Employee": emp_code,
                    "Employee Name": workmen,
                    "Status": status,
                    "In Time": "",
                    "Out Time": "",
                    "Working Hours": 0.0,
                    "Over Time": "",
                    "Shift": "",
                    "Company": company if company else contractor,
                    "Branch": branch if branch else "",
                }
                records.append(record)

        except Exception as e:
            print(f"[clean_daily_inout31] Error processing row {idx}: {e}")
            continue

    df_final = pd.DataFrame.from_records(
        records,
        columns=[
            "Attendance Date",
            "Employee",
            "Employee Name",
            "Status",
            "In Time",
            "Out Time",
            "Working Hours",
            "Over Time",
            "Shift",
            "Company",
            "Branch",
        ],
    )

    if df_final.empty:
        raise ValueError(
            "❌ No attendance records could be parsed. "
            "Please check that the file format is correct."
        )

    print(f"[clean_daily_inout31] Total records parsed: {len(df_final)}")

    out_dir = os.path.dirname(output_path)
    if out_dir and not os.path.exists(out_dir):
        os.makedirs(out_dir, exist_ok=True)

    df_final.to_excel(output_path, index=False)
    print(f"[clean_daily_inout31] Saved cleaned file: {output_path}")
    print("[clean_daily_inout31] Done ✅")

    return df_final

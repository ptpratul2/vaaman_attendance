
import os
import re
import calendar
from datetime import date
from typing import Optional

import frappe
import pandas as pd


STATUS_MAP = {
    "PR": "Present",
    "AB": "Absent",
    "WO": "Weekly Off",
    
    "HLF": "Half Day",

    # IMPORTANT:
    # PH and PPH are completely different
    "PH": "Public Holiday",
    "PPH": "Present on Public Holiday",
    "PHP": "Present on Public Holiday",

    "OD": "On Duty",
    "CL": "Leave",
    "SL": "Leave",
    "PL": "Leave",
    "CO": "Comp Off",
}


# DOLVI-specific additions
STATUS_MAP.update({
    "P": "Present",
    "COM": "Comp Off",
    "WOP": "Weekly Off Paid",
    "W/OP": "Weekly Off Paid",
    "1/2P": "Half Day",
    "1/2 P": "Half Day",
    "L": "Leave",
    "A": "Absent",
    "HD": "Half Day",
    "R": "Weekly Off",
    "C-OFF": "Comp Off",
    "COFF": "Comp Off",
    "FL": "Leave",
    "EL": "Leave",
    "ML": "Leave",
    "GP": "Present",
    "SP": "Absent",
    "LHD": "Absent",
    "ULHD": "Absent",
    "UHD": "Half Day",
    "OFF": "Weekly Off",
    "HL": "Half Day",
    "W/O": "Weekly Off",
    "H": "Public Holiday",
    "H/D": "Half Day",
    "PRESENT": "Present",
    "ABSENT": "Absent",
})


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_employee_cache = {}


def get_employee_by_gp_no(gp_no: str) -> str:
    """
    Resolve GP NO / CSLD CODE / device ID
    to ERPNext Employee.
    """

    if not gp_no:
        return ""

    gp_no = str(gp_no).strip()

    if gp_no in _employee_cache:
        return _employee_cache[gp_no]

    try:
        emp = frappe.db.get_value(
            "Employee",
            {"attendance_device_id": gp_no},
            "name"
        )
    except Exception:
        emp = None

    _employee_cache[gp_no] = emp or ""

    return _employee_cache[gp_no]


def extract_day_number(col) -> Optional[int]:
    """Extract day of month (1-31) from a day column header."""

    if col is None or (isinstance(col, float) and pd.isna(col)):
        return None

    if hasattr(col, "day") and not isinstance(col, str):
        day_num = getattr(col, "day", None)
        if isinstance(day_num, int) and 1 <= day_num <= 31:
            return day_num

    col_str = str(col).strip()
    if not col_str:
        return None

    try:
        day_num = int(float(col_str))
        if 1 <= day_num <= 31:
            return day_num
    except (ValueError, TypeError):
        pass

    # ISO date/datetime headers (e.g. '2026-11-01' or '2026-11-01 00:00:00')
    iso_match = re.match(
        r'^\d{4}-(\d{1,2})-(\d{1,2})(?:[T\s]\d{1,2}:\d{2}(?::\d{2}(?:\.\d+)?)?)?$',
        col_str,
    )
    if iso_match:
        month_num = int(iso_match.group(1))
        day_num = int(iso_match.group(2))
        if 1 <= month_num <= 12 and 1 <= day_num <= 31:
            return day_num

    # DD-MM-YYYY or DD/MM/YYYY headers
    dmy_match = re.match(r'^(\d{1,2})[-/](\d{1,2})[-/]\d{4}$', col_str)
    if dmy_match:
        day_num = int(dmy_match.group(1))
        month_num = int(dmy_match.group(2))
        if 1 <= month_num <= 12 and 1 <= day_num <= 31:
            return day_num

    m = re.match(r'^(\d{1,2})(?:[\s\-_/][A-Za-z0-9]{1,4})?$', col_str)
    if m:
        day_num = int(m.group(1))
        if 1 <= day_num <= 31:
            return day_num

    return None


def get_day_columns(df: pd.DataFrame) -> list:
    """Return columns representing days 1-31."""

    return [col for col in df.columns if extract_day_number(col) is not None]


def build_date(year: int, month: int, day: int) -> Optional[str]:
    """Return YYYY-MM-DD if valid."""

    try:
        last_day = calendar.monthrange(year, month)[1]

        if day < 1 or day > last_day:
            return None

        return date(year, month, day).strftime("%Y-%m-%d")

    except Exception:
        return None


# ---------------------------------------------------------------------------
# IMPORTANT STATUS MAPPING
# ---------------------------------------------------------------------------

def map_status(raw_code) -> Optional[str]:
    """
    Convert raw HR status to standardized status.

    PH
        -> Public Holiday

    PPH
        -> Present on Public Holiday
    """

    if pd.isna(raw_code):
        return None

    code = str(raw_code).strip().upper()

    if code == "":
        return None

    # ------------------------------------------------------------
    # IMPORTANT:
    # Never allow PPH to become Paid Holiday.
    # ------------------------------------------------------------

    if code == "PH":
        return "Public Holiday"

    if code in ("PPH", "PHP"):
        return "Present on Public Holiday"

    return STATUS_MAP.get(code, code)


# ---------------------------------------------------------------------------
# Generic engine
# Tata Angul + DOLVI (+ future sites, same day-grid layout)
# ---------------------------------------------------------------------------

def _summarize_preview_headers(preview: pd.DataFrame, max_cols: int = 4) -> str:
    """Return a concise description of the most likely header row in a sheet preview."""

    best_row_idx = None
    best_values = []
    best_score = -1

    for row_idx in range(len(preview)):
        vals = [
            str(v).strip()
            for v in preview.iloc[row_idx].tolist()
            if not pd.isna(v) and str(v).strip() != ""
        ]
        if not vals:
            continue
        # Score by unique multi-character text labels so header rows beat repeated flags ('ATT', 'P', 'WO')
        unique_labels = {
            v.upper()
            for v in vals
            if len(v) >= 2 and any(ch.isalpha() for ch in v)
        }
        score = len(unique_labels) * 10 + len(vals)
        if score > best_score:
            best_score = score
            best_row_idx = row_idx
            best_values = vals

    if best_row_idx is None:
        return "empty in first 10 rows"

    return f"row {best_row_idx + 1}: {', '.join(best_values[:max_cols])}"


def _clean_manual_attendance_grid(
    input_path: str,
    output_path: str,
    year: int,
    month: int,
    company: str = None,
    branch: str = None,
    sheets: list = None,
    id_column: str = "GP NO",
    name_column: str = "Name",
    status_map_override: dict = None,
    employee_name_fallback: bool = True,
) -> pd.DataFrame:

    print("=" * 80)

    print(
        f"[hr_attendance_cleaning] Grid format "
        f"(id_column='{id_column}')"
    )

    print(
        f"[hr_attendance_cleaning] Input: {input_path}"
    )

    print(
        f"[hr_attendance_cleaning] Period: {month}/{year}"
    )

    print("=" * 80)

    if not os.path.exists(input_path):
        raise FileNotFoundError(
            f"Input file not found: {input_path}"
        )

    # ------------------------------------------------------------
    # Default sheets
    # ------------------------------------------------------------

    if sheets is None:
        sheets = [
            "Staff",
            "Staff-OT",
            "Worker",
            "Workers",
            "Tech Staff",
            "STAFF",
            "WORKER",
            "Sweeper & Cook",
            "Sheet1",
            "Sheet 1",
            "Attendance",
            "ATTENDANCE",
            "Muster",
            "MUSTER",
            "Query Report",
            "QUERY REPORT",
        ]

    requested_sheet_names = {
        str(s).strip().upper()
        for s in sheets
    }

    xl = pd.ExcelFile(input_path)

    actual_sheet_map = {
        str(sheet).strip().upper(): sheet
        for sheet in xl.sheet_names
    }

    available_sheets = [
        actual_sheet_map[name]
        for name in requested_sheet_names
        if name in actual_sheet_map
    ]

    if not available_sheets:
        # Fall back to all sheets present in the workbook if default sheets not found
        available_sheets = xl.sheet_names

    print(
        f"[hr_attendance_cleaning] "
        f"Sheets found: {available_sheets}"
    )

    records = []
    sheet_diagnostics = []

    # ------------------------------------------------------------
    # Process sheets
    # ------------------------------------------------------------

    for sheet_name in available_sheets:

        print(
            f"\n[hr_attendance_cleaning] "
            f"Processing sheet: '{sheet_name}'"
        )

        preview = pd.read_excel(
            xl,
            sheet_name=sheet_name,
            header=None,
            dtype=object,
            nrows=10,
        )

        # --------------------------------------------------------
        # Find header row
        # --------------------------------------------------------

        header_row = None
        actual_id_col = None

        id_candidates = [id_column] if isinstance(id_column, str) else list(id_column)
        for extra_id in [
            "Employee", "EMPLOYEE",
            "Get Pass Number", "GET PASS NUMBER", "Gate Pass Number", "GATE PASS NUMBER",
            "EmployeeNo", "Employee No", "EMPLOYEE NO", "EMPLOYEE NO.",
            "EMP CODE", "Emp Code", "emp code", "Employee Code", "EMPLOYEE CODE",
            "GP NO", "GP No", "gp no", "GP NO.", "GP_NO",
            "CSLD CODE", "CSLD Code",
            "Emp ID", "EMP ID", "Employee ID", "EMPLOYEE ID", "EmpId", "emp_id",
            "Card No", "CARD NO", "Card No.", "CardNo",
            "Token No", "TOKEN NO", "Token No.",
            "Badge No", "BADGE NO",
            "Biometric ID", "Device ID"
        ]:
            if extra_id not in id_candidates:
                id_candidates.append(extra_id)

        for row_index in range(
            min(10, len(preview))
        ):

            row_values = [
                str(value).strip()
                if not pd.isna(value)
                else ""
                for value in preview.iloc[row_index].tolist()
            ]

            for cand in id_candidates:
                if cand in row_values:
                    header_row = row_index
                    actual_id_col = cand
                    break

            if header_row is not None:
                break

        if header_row is None:

            header_hint = _summarize_preview_headers(preview)
            sheet_diagnostics.append(
                f"- {sheet_name}: ID header missing ({header_hint})"
            )
            print(
                f"[hr_attendance_cleaning] "
                f"Skipping sheet '{sheet_name}': "
                f"could not find any ID header {id_candidates} "
                f"in first 10 rows ({header_hint})."
            )

            continue

        print(
            f"[hr_attendance_cleaning] "
            f"Sheet '{sheet_name}': "
            f"detected header row = {header_row + 1}, id_col = '{actual_id_col}'"
        )

        # --------------------------------------------------------
        # Read sheet
        # --------------------------------------------------------

        df = pd.read_excel(
            xl,
            sheet_name=sheet_name,
            header=header_row,
            dtype=object,
        )

        df.columns = [
            str(c).strip()
            for c in df.columns
        ]

        if actual_id_col not in df.columns:
            for cand in id_candidates:
                if cand in df.columns:
                    actual_id_col = cand
                    break

        if not actual_id_col or actual_id_col not in df.columns:

            sheet_diagnostics.append(
                f"- {sheet_name}: '{actual_id_col}' column missing"
            )
            print(
                f"[hr_attendance_cleaning] "
                f"Skipping sheet '{sheet_name}': "
                f"no '{actual_id_col}' column after header detection."
            )

            continue

        # --------------------------------------------------------
        # Day columns
        # --------------------------------------------------------

        day_cols = get_day_columns(df)

        if not day_cols:

            sheet_diagnostics.append(
                f"- {sheet_name}: matched '{actual_id_col}' (row {header_row + 1}), no day columns (1-31)"
            )
            print(
                f"[hr_attendance_cleaning] "
                f"Skipping sheet '{sheet_name}': "
                f"no day columns found."
            )

            continue

        print(
            f"[hr_attendance_cleaning] "
            f"Sheet '{sheet_name}': "
            f"{len(df)} raw rows, "
            f"{len(day_cols)} day columns detected"
        )

        row_count = 0
        records_before_sheet = len(records)

        # --------------------------------------------------------
        # Employees
        # --------------------------------------------------------

        for _, row in df.iterrows():

            emp_id = row.get(actual_id_col or id_column)

            if (
                pd.isna(emp_id)
                or str(emp_id).strip() == ""
            ):
                continue

            emp_id = str(emp_id).strip()

            emp_name = str(
                row.get(name_column, "")
            ).strip()

            if not emp_name:
                emp_name = str(
                    row.get("Employee Name", "")
                ).strip()

            if not emp_name:
                emp_name = str(
                    row.get("Name", "")
                ).strip()

            if not emp_name:
                emp_name = str(
                    row.get("NAME", "")
                ).strip()

            site = str(
                row.get("Site", "")
            ).strip()

            department = str(
                row.get("DEPARTMENT", "")
            ).strip()

            if not department:
                department = str(
                    row.get("Department", "")
                ).strip()

            designation = str(
                row.get("Designation", "")
            ).strip()

            if not designation:
                designation = str(
                    row.get("DESIGNATION", "")
                ).strip()

            # ----------------------------------------------------
            # Employee matching
            # ----------------------------------------------------

            emp_code = get_employee_by_gp_no(
                emp_id
            )

            # Fallback if attendance_device_id lookup failed:
            if not emp_code and employee_name_fallback:
                try:
                    emp_code = frappe.db.get_value(
                        "Employee",
                        {"name": emp_id},
                        "name"
                    ) or ""
                except Exception:
                    emp_code = ""

            # Check alternative ID fields in row if primary ID didn't match:
            if not emp_code:
                for alt_field in ["Get Pass Number", "Gate Pass Number", "GP NO", "GP No", "CSLD CODE", "Employee", "Emp Code", "EMP ID", "Emp ID", "Employee ID", "EmployeeNo"]:
                    alt_val = str(row.get(alt_field, "")).strip()
                    if alt_val and alt_val != emp_id:
                        emp_code = get_employee_by_gp_no(alt_val)
                        if emp_code:
                            break
                        if employee_name_fallback:
                            try:
                                emp_code = frappe.db.get_value("Employee", {"name": alt_val}, "name") or ""
                                if emp_code:
                                    break
                            except Exception:
                                pass

            if not emp_code and employee_name_fallback and emp_name:
                try:
                    emp_code = frappe.db.get_value(
                        "Employee",
                        {"employee_name": emp_name},
                        "name"
                    ) or ""
                except Exception:
                    emp_code = ""

            row_count += 1

            # ----------------------------------------------------
            # Process each day
            # ----------------------------------------------------

            for day_col in day_cols:

                raw_val = row.get(day_col)

                if status_map_override is not None:
                    raw_code = str(raw_val).strip().upper()

                    if raw_code == "":
                        status = None
                    else:
                        status = status_map_override.get(
                            raw_code,
                            map_status(raw_val)
                        )
                else:
                    status = map_status(
                        raw_val
                    )

                day_int = extract_day_number(day_col)

                # ------------------------------------------------
                # DEBUG FOR V40957 / 16 JULY
                # ------------------------------------------------

                if (
                    str(emp_id).strip() == "V40957"
                    and day_int == 16
                ):

                    frappe.log_error(
                        message=(
                            f"Employee ID: {emp_id}\n"
                            f"Employee Code: {emp_code}\n"
                            f"Employee Name: {emp_name}\n"
                            f"Day: {day_col}\n"
                            f"Raw Status: {repr(raw_val)}\n"
                            f"Mapped Status: {repr(status)}\n"
                            f"PH Mapping: {STATUS_MAP.get('PH')}\n"
                            f"PPH Mapping: {STATUS_MAP.get('PPH')}"
                        ),
                        title="CLEANING DEBUG - V40957"
                    )

                if status is None or not day_int:
                    continue

                att_date = build_date(
                    year,
                    month,
                    day_int
                )

                if not att_date:
                    continue

                records.append({
                    "Attendance Date": att_date,
                    "GP NO": emp_id,
                    "Employee": emp_code,
                    "Employee Name": emp_name,
                    "Site": site,
                    "Department": department,
                    "Designation": designation,
                    "Raw Status": str(raw_val).strip(),
                    "Status": status,
                    "Sheet": sheet_name,
                    "Company": company or "",
                    "Branch": branch or "",
                })

        sheet_added = len(records) - records_before_sheet
        if sheet_added == 0:
            sheet_diagnostics.append(
                f"- {sheet_name}: 0 attendance rows parsed ({row_count} employees, {len(day_cols)} days)"
            )
        else:
            sheet_diagnostics.append(
                f"- {sheet_name}: parsed {sheet_added} records ({row_count} employees)"
            )

        print(
            f"[hr_attendance_cleaning] "
            f"Sheet '{sheet_name}': "
            f"{row_count} employees processed"
        )

    # ------------------------------------------------------------
    # Create final dataframe
    # ------------------------------------------------------------

    df_final = pd.DataFrame.from_records(
        records,
        columns=[
            "Attendance Date",
            "GP NO",
            "Employee",
            "Employee Name",
            "Site",
            "Department",
            "Designation",
            "Raw Status",
            "Status",
            "Sheet",
            "Company",
            "Branch",
        ],
    )

    if df_final.empty:
        details = "\n".join(sheet_diagnostics) if sheet_diagnostics else "- Workbook contains no sheets."
        raise ValueError(
            f"No attendance rows parsed for '{branch or ''}' ({int(month):02d}/{int(year)}, expected ID: '{id_column}').\n"
            f"{details}"
        )

    # ------------------------------------------------------------
    # Unresolved employees
    # ------------------------------------------------------------

    unresolved = df_final[
        df_final["Employee"] == ""
    ]["GP NO"].nunique()

    if unresolved:

        print(
            f"[hr_attendance_cleaning] "
            f"WARNING: {unresolved} "
            f"{id_column}(s) could not be resolved "
            f"to an Employee."
        )

        unresolved_ids = (
            df_final[
                df_final["Employee"] == ""
            ]["GP NO"]
            .drop_duplicates()
            .tolist()
        )

        print(
            "[hr_attendance_cleaning] "
            "Unresolved IDs (first 20):"
        )

        for unresolved_id in unresolved_ids[:20]:

            print(
                f"   - {unresolved_id}"
            )

    # ------------------------------------------------------------
    # Save cleaned file
    # ------------------------------------------------------------

    out_dir = os.path.dirname(
        output_path
    )

    if out_dir and not os.path.exists(
        out_dir
    ):
        os.makedirs(
            out_dir,
            exist_ok=True
        )

    df_final.to_excel(
        output_path,
        index=False
    )

    print(
        f"[hr_attendance_cleaning] "
        f"Saved cleaned file: {output_path}"
    )

    print(
        f"[hr_attendance_cleaning] "
        f"Total records: {len(df_final)}"
    )

    print(
        "[hr_attendance_cleaning] "
        "Done"
    )

    return df_final


# ---------------------------------------------------------------------------
# Tata Angul
# ---------------------------------------------------------------------------

def clean_manual_attendance_1(
    input_path,
    output_path,
    year,
    month,
    company=None,
    branch=None,
    sheets=None
):

    return _clean_manual_attendance_grid(
        input_path,
        output_path,
        year,
        month,
        company,
        branch,
        sheets=sheets,
        id_column="GP NO",
    )


# ---------------------------------------------------------------------------
# DOLVI
# ---------------------------------------------------------------------------

def clean_manual_attendance_2(
    input_path,
    output_path,
    year,
    month,
    company=None,
    branch=None,
    sheets=None
):

    return _clean_manual_attendance_grid(
        input_path,
        output_path,
        year,
        month,
        company,
        branch,
        sheets=sheets,
        id_column="CSLD CODE",
    )


# ---------------------------------------------------------------------------
# TATA STEEL JAMSHEDPUR
# ---------------------------------------------------------------------------

def clean_manual_attendance_jamshedpur(
    input_path,
    output_path,
    year,
    month,
    company=None,
    branch=None,
    sheets=None
):

    jamshedpur_status_map = {
        "P": "Present",
        "A": "Absent",
        "R": "Weekly Off",
        "C-OFF": "Comp Off",
        "COFF": "Comp Off",
        "CL": "Leave",
        "FL": "Leave",
        "PL": "Leave",
        "GP": "Present",
    }

    return _clean_manual_attendance_grid(
        input_path=input_path,
        output_path=output_path,
        year=year,
        month=month,
        company=company,
        branch=branch,
        sheets=sheets or [
            "STAFF",
            "WORKER",
        ],
        id_column="Emp Code",
        name_column="Name of Employee",
        status_map_override=jamshedpur_status_map,
        employee_name_fallback=True,
    )


# ---------------------------------------------------------------------------
# KCL MUNDRA
# ---------------------------------------------------------------------------

def clean_manual_attendance_mundra(
    input_path,
    output_path,
    year,
    month,
    company=None,
    branch=None,
    sheets=None
):

    mundra_status_map = {
        "P": "Present",
        "A": "Absent",
        "HD": "Half Day",
        "WO": "Weekly Off",
        "WOP": "Weekly Off Paid",
        "W/OP": "Weekly Off Paid",
        "R": "Weekly Off",
        "C-OFF": "Comp Off",
        "COFF": "Comp Off",
        "CO": "Comp Off",
        "CL": "Leave",
        "SL": "Leave",
        "FL": "Leave",
        "PL": "Leave",
        "L": "Leave",
        "PH": "Public Holiday",
        "PPH": "Present on Public Holiday",
        "PHP": "Present on Public Holiday",
        "OD": "On Duty",
        "SP": "Absent",
        "LHD": "Absent",
        "ULHD": "Absent",
        "UHD": "Half Day",
    }

    return _clean_manual_attendance_grid(
        input_path=input_path,
        output_path=output_path,
        year=year,
        month=month,
        company=company,
        branch=branch,
        sheets=sheets or [
            "Staff",
            "Tech Staff",
            "Workers",
            "Worker",
            "STAFF",
            "WORKER",
            "Sweeper & Cook",
        ],
        id_column="EmployeeNo",
        name_column="Employee Name",
        status_map_override=mundra_status_map,
        employee_name_fallback=True,
    )


# ---------------------------------------------------------------------------
# HZL Branches
# ---------------------------------------------------------------------------

def clean_manual_attendance_hzl(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# Vedanta Jharsuguda
# ---------------------------------------------------------------------------

def clean_manual_attendance_vedanta_jharsuguda(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# Vedanta Lanjigarh
# ---------------------------------------------------------------------------

def clean_manual_attendance_lanjigarh(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# Kakinada
# ---------------------------------------------------------------------------

def clean_manual_attendance_kakinada(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# Balco
# ---------------------------------------------------------------------------

def clean_manual_attendance_balco(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# STL Jharsuguda
# ---------------------------------------------------------------------------

def clean_manual_attendance_stl_jharsuguda(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# Bellari
# ---------------------------------------------------------------------------

def clean_manual_attendance_bellari(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# Paradip
# ---------------------------------------------------------------------------

def clean_manual_attendance_paradip(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# JSW Jharsuguda
# ---------------------------------------------------------------------------

def clean_manual_attendance_jsw_jharsuguda(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# JSPL / JSOL Angul
# ---------------------------------------------------------------------------

def clean_manual_attendance_jspl_angul(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="GP NO", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# Hindalco Lapanga
# ---------------------------------------------------------------------------

def clean_manual_attendance_hindalco(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# Walunj / STL Aurangabad
# ---------------------------------------------------------------------------

def clean_manual_attendance_aurangabad(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# STL Shendra / STL Walunj
# ---------------------------------------------------------------------------

def clean_manual_attendance_stl_shendra(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# Polycab
# ---------------------------------------------------------------------------

def clean_manual_attendance_polycab(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# Hirakud FRP
# ---------------------------------------------------------------------------

def clean_manual_attendance_hirakud_frp(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# Hirakud Smelter
# ---------------------------------------------------------------------------

def clean_manual_attendance_hirakud_smelter(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# AMNS Surat
# ---------------------------------------------------------------------------

def clean_manual_attendance_amns(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    return _clean_manual_attendance_grid(
        input_path=input_path, output_path=output_path, year=year, month=month,
        company=company, branch=branch, sheets=sheets, id_column="Emp Code", employee_name_fallback=True
    )


# ---------------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------------

def append_log(doc, message):

    new_log = (
        doc.processing_log or ""
    ) + f"\n{frappe.utils.now()} - {message}"

    doc.db_set(
        "processing_log",
        new_log,
        update_modified=False
    )


def _record_manual_upload_error(doc_name: str, title: str, error_message: str, full_log: str):
    """Persist Error Log and Draft document error status outside the rolled-back submit transaction."""

    frappe.log_error(
        title=title[:140],
        message=full_log,
        reference_doctype="Manual Attendance Upload",
        reference_name=doc_name,
    )

    if doc_name and frappe.db.exists("Manual Attendance Upload", doc_name):
        docstatus = frappe.db.get_value("Manual Attendance Upload", doc_name, "docstatus")
        if docstatus == 0:
            existing_log = frappe.db.get_value("Manual Attendance Upload", doc_name, "processing_log") or ""
            new_log = existing_log + f"\n{frappe.utils.now()} - ERROR: {error_message}"
            frappe.db.set_value(
                "Manual Attendance Upload",
                doc_name,
                {"status": "Error", "processing_log": new_log},
                update_modified=False,
            )


def process_manual_upload(doc, method):
    """Triggered on submit of Manual Attendance Upload."""

    clean_fn = None
    local_path = None

    try:

        if not doc.manual_attendance_file:
            frappe.throw(
                "No file found in Manual Attendance File field."
            )

        if not doc.attendance_month or not doc.attendance_year:
            frappe.throw(
                "Attendance Month and Attendance Year are required before submitting."
            )

        month_int = int(doc.attendance_month)
        year_int = int(doc.attendance_year)
        if not (1 <= month_int <= 12):
            frappe.throw(
                f"Invalid Attendance Month: {doc.attendance_month}. Expected 1-12."
            )

        file_doc = frappe.get_doc(
            "File",
            {
                "file_url":
                    doc.manual_attendance_file
            }
        )

        file_name = os.path.basename(
            file_doc.file_url
        )

        local_path = frappe.get_site_path(
            "private",
            "files",
            file_name
        )

        if not os.path.exists(local_path):
            raise FileNotFoundError(f"Uploaded file not found on disk: {local_path}")

        append_log(
            doc,
            f"Step 1: Found raw HR file at {local_path}"
        )

        cleaned_dir = frappe.get_site_path(
            "private",
            "files",
            "manual_attendance_cleaned"
        )

        os.makedirs(
            cleaned_dir,
            exist_ok=True
        )

        cleaned_path = os.path.join(
            cleaned_dir,
            f"cleaned_{os.path.splitext(file_name)[0]}.xlsx"
        )

        # --------------------------------------------------------
        # BRANCH -> CLEANER MAPPING
        #
        # No manual "format" field. Branch decides everything,
        # same pattern as attendance_flow.py's branch dispatch.
        # Add new elif blocks here as new sites' Final Sheets
        # come online.
        # --------------------------------------------------------

        hzl_branches = [
            "HZL SK MILL", "HZL RD PASTEFILL", "HZL Debari O&M", "HZL Debari MH",
            "HZL Zawar Stores", "HZL SKM Shaft", "HZL SKM MH", "HZL SKM Conveyor",
            "HZL RDM MH", "HZL Ram MH", "HZL Pyro O&M", "HZL Kayad MH",
            "HZL Debari MCTP", "Dariba CPP", "HZL Dariba MH", "HZL Chanderia MH",
            "HZL Silver Pantnagar", "HZL Pantnagar", "HZL Haridwar", "Agucha"
        ]

        if doc.branch in ["Tata Angul"]:

            clean_fn = clean_manual_attendance_1

        elif doc.branch in [
            "DOLVI",
            "JSW DOLVI",
            "JSW Dolvi BF"
        ]:

            clean_fn = clean_manual_attendance_2

        elif doc.branch in [
            "Tata Steel Jamshedpur",
            "JAMSHEDPUR",
            "Jamshedpur",
            "Tata Kalinganagar"
        ]:

            clean_fn = clean_manual_attendance_jamshedpur

        elif doc.branch and "mundra" in doc.branch.lower():

            clean_fn = clean_manual_attendance_mundra

        elif doc.branch in [
            "Vedanta Jharsuguda P2",
            "Vedanta Jharsuguda P1"
        ]:

            clean_fn = clean_manual_attendance_vedanta_jharsuguda

        elif doc.branch in ["Vedanta Lanjigarh"]:

            clean_fn = clean_manual_attendance_lanjigarh

        elif doc.branch == "HZL Debari O&M":

            from hr_reports.utils.debari_om_attendance_cleaning import (
                get_debari_om_cleaner,
            )

            clean_fn = get_debari_om_cleaner(doc)

        elif doc.branch in hzl_branches:

            clean_fn = clean_manual_attendance_hzl

        elif doc.branch in ["Kakinada"]:

            clean_fn = clean_manual_attendance_kakinada

        elif doc.branch in ["Balco", "Balco CH"]:

            clean_fn = clean_manual_attendance_balco

        elif doc.branch in ["STL Jharsuguda"]:

            clean_fn = clean_manual_attendance_stl_jharsuguda

        elif doc.branch in ["Bellari obp2", "Bellari (JVML & STEEL)"]:

            clean_fn = clean_manual_attendance_bellari

        elif doc.branch in ["PARADIP", "JSW Paradeep"]:

            clean_fn = clean_manual_attendance_paradip

        elif doc.branch in ["JSW Jharsuguda"]:

            clean_fn = clean_manual_attendance_jsw_jharsuguda

        elif doc.branch in [
            "Jsol Angul",
            "JSPL Angul Sinter O&M",
            "Jspl & Jsol angul",
            "JSPL Angul BF 2 JSOL - VEIL"
        ]:

            clean_fn = clean_manual_attendance_jspl_angul

        elif doc.branch in [
            "hindalco lapanga",
            "Hindalco Lapanga",
            "HINDALCO LAPANGA"
        ]:

            clean_fn = clean_manual_attendance_hindalco

        elif doc.branch in [
            "Walunj OFC Aurangabad",
            "stl aurangabad ofc",
            "STL Aurangabad OFC"
        ]:

            clean_fn = clean_manual_attendance_aurangabad

        elif doc.branch in [
            "STL Shendra",
            "STL Walunj",
            "stl walunj",
            "stl shendra"
        ]:

            clean_fn = clean_manual_attendance_stl_shendra

        elif doc.branch in [
            "polycab",
            "Polycab OFC Halol",
            "Polycab WRM Halol"
        ]:

            clean_fn = clean_manual_attendance_polycab

        elif doc.branch in ["Hirakud FRP"]:

            clean_fn = clean_manual_attendance_hirakud_frp

        elif doc.branch in ["Hirakud Smelter"]:

            clean_fn = clean_manual_attendance_hirakud_smelter

        elif doc.branch in ["AMNS Surat"]:

            clean_fn = clean_manual_attendance_amns

        else:

            # Default fallback - keep existing behavior.
            clean_fn = clean_manual_attendance_1

        clean_fn(
            input_path=local_path,
            output_path=cleaned_path,
            year=year_int,
            month=month_int,
            company=doc.company,
            branch=doc.branch,
        )

        append_log(
            doc,
            f"Step 2: Cleaned using "
            f"{clean_fn.__name__}, "
            f"saved at {cleaned_path}"
        )

        # --------------------------------------------------------
        # Attach cleaned file
        # --------------------------------------------------------

        with open(
            cleaned_path,
            "rb"
        ) as f:

            file_data = f.read()

        cleaned_file_doc = frappe.get_doc({
            "doctype": "File",
            "file_name":
                os.path.basename(cleaned_path),
            "attached_to_doctype":
                doc.doctype,
            "attached_to_name":
                doc.name,
            "attached_to_field":
                "cleaned_file",
            "is_private": 1,
            "content": file_data,
        })

        cleaned_file_doc.save(
            ignore_permissions=True
        )

        doc.db_set(
            "cleaned_file",
            cleaned_file_doc.file_url,
            update_modified=False
        )

        doc.db_set(
            "status",
            "Cleaned",
            update_modified=False
        )

        append_log(
            doc,
            "Cleaning complete. "
            "Cleaned file attached. "
            "Ready for Attendance Mismatch report."
        )

    except frappe.ValidationError:
        raise

    except Exception as e:

        traceback_str = frappe.get_traceback(with_context=True)
        cleaner_name = clean_fn.__name__ if clean_fn else "not resolved"
        summary_line = str(e).splitlines()[0] if str(e) else e.__class__.__name__
        error_title = (
            f"Manual Attendance Upload {doc.name} ({doc.branch or 'No Branch'}): {summary_line}"
        )[:140]
        full_error_log = (
            f"Document: Manual Attendance Upload / {doc.name}\n"
            f"Company: {doc.company or ''}\n"
            f"Branch: {doc.branch or ''}\n"
            f"Period: {doc.attendance_month}/{doc.attendance_year}\n"
            f"File: {doc.manual_attendance_file or ''} ({local_path or 'unresolved'})\n"
            f"Cleaner: {cleaner_name}\n\n"
            f"Error Details:\n{str(e)}\n\n"
            f"Traceback:\n{traceback_str}"
        )

        try:
            if not frappe.flags.in_test:
                frappe.enqueue(
                    "hr_reports.utils.hr_attendance_cleaning._record_manual_upload_error",
                    queue="short",
                    enqueue_after_commit=False,
                    doc_name=doc.name,
                    title=error_title,
                    error_message=str(e),
                    full_log=full_error_log,
                )
            else:
                frappe.log_error(
                    title=error_title,
                    message=full_error_log,
                    reference_doctype=doc.doctype,
                    reference_name=doc.name,
                    defer_insert=True,
                )
        except Exception:
            frappe.log_error(
                title=error_title,
                message=full_error_log,
                reference_doctype=doc.doctype,
                reference_name=doc.name,
                defer_insert=True,
            )

        err_lines = str(e).splitlines()
        if len(err_lines) > 6:
            short_lines = err_lines[:6] + [f"(+{len(err_lines) - 6} more — see Error Log)"]
        else:
            short_lines = err_lines

        user_msg = frappe.utils.escape_html("\n".join(short_lines)).replace("\n", "<br>")
        frappe.throw(user_msg, title="Manual Attendance Upload Failed")
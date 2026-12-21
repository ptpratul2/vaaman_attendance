"""
Manual attendance cleaner for HZL Debari O&M.

One sheet holds several tables stacked on top of each other, and each table
has its own column layout. Every row containing an E-ID header starts a new
table, and the columns are located again for that table.
"""

import calendar
import os
import re
from typing import Optional

import frappe
import pandas as pd

from hr_reports.utils.hr_attendance_cleaning import (
    append_log,
    build_date,
    get_employee_by_gp_no,
    map_status,
)


DEBARI_ID_HEADERS = {
    "eid", "empid", "empcode", "empno",
    "employeeid", "employeecode", "employeeno",
}
DEBARI_GP_HEADERS = {"gpno", "gatepassno", "gatepassnumber"}
DEBARI_NAME_HEADERS = {"nameofemployee", "employeename", "empname", "name"}
DEBARI_NS_HEADERS = {"nsdays", "nsday", "nightshiftdays"}

# Shorter runs of 1, 2, 3... are not treated as a block of dates.
DEBARI_MIN_DAY_RUN = 7


def _cell_text(value) -> str:
    """Return a cell as stripped text, with blanks as '' and 123.0 as '123'."""

    if pd.isna(value):
        return ""

    if isinstance(value, float) and value.is_integer():
        value = int(value)

    return str(value).strip()


def _normalize_header(value) -> str:
    """Lowercase a header and drop spaces and punctuation."""

    return re.sub(r"[^a-z0-9]", "", _cell_text(value).lower())


def _cell_number(value) -> Optional[float]:
    """Return a cell as a number, or None if it is blank or not numeric."""

    try:
        return float(_cell_text(value))
    except ValueError:
        return None


def _header_day(value) -> Optional[int]:
    """Return the day number of a date header (1, '1' or a real date)."""

    if pd.isna(value):
        return None

    if hasattr(value, "day"):
        return value.day

    text = _cell_text(value)

    return int(text) if re.fullmatch(r"\d{1,2}", text) else None


def _find_day_runs(header: list) -> list:
    """Return (start column, length) of each consecutive 1, 2, 3... run."""

    days = [_header_day(value) for value in header]
    runs = []
    col = 0

    while col < len(days):

        if days[col] != 1:
            col += 1
            continue

        length = 1

        while (
            length < 31
            and col + length < len(days)
            and days[col + length] == length + 1
        ):
            length += 1

        if length >= DEBARI_MIN_DAY_RUN:
            runs.append((col, length))

        col += length

    return runs


def _first_column(headers: list, names: set) -> Optional[int]:
    """Return the first column whose normalized header is in names."""

    return next(
        (col for col, header in enumerate(headers) if header in names),
        None
    )


def _find_debari_employee(emp_id: str, gp_no: str) -> str:
    """E-ID is the Employee ID. Fall back to the device ID (GP No.)."""

    return (
        frappe.db.get_value("Employee", {"name": emp_id}, "name")
        or get_employee_by_gp_no(gp_no)
        or get_employee_by_gp_no(emp_id)
        or ""
    )


def clean_manual_attendance_debari_om(
    input_path, output_path, year, month, company=None, branch=None, sheets=None
):
    """
    Clean the HZL Debari O&M sheet into one row per employee per day.

    Adds two columns to the standard output:
        Overtime -> OT hours of that date
        NS Days  -> monthly total, only on the employee's first row,
                    so that summing the column gives the correct total
    """

    if not 1 <= month <= 12 or not 2000 <= year <= 2100:
        frappe.throw(
            "Please enter a valid Attendance Month (1-12) "
            "and Attendance Year (for example 2026)."
        )

    last_day = calendar.monthrange(year, month)[1]
    records = []
    log = []

    workbook = pd.read_excel(
        input_path,
        sheet_name=sheets,
        header=None,
        dtype=object
    )

    for sheet_name, df in workbook.items():

        rows = df.values.tolist()

        header_rows = [
            index
            for index, row in enumerate(rows)
            if _first_column(
                [_normalize_header(value) for value in row],
                DEBARI_ID_HEADERS
            ) is not None
        ]

        if not header_rows:
            log.append(f"Sheet '{sheet_name}': skipped, no E-ID header found")
            continue

        for position, header_index in enumerate(header_rows):

            header = rows[header_index]
            names = [_normalize_header(value) for value in header]
            label = f"Sheet '{sheet_name}', table at row {header_index + 1}"

            # ----------------------------------------------------
            # Locate the columns of this table
            # ----------------------------------------------------

            day_runs = _find_day_runs(header)

            if not day_runs:
                frappe.throw(
                    f"{label}: found an E-ID header "
                    "but no date columns (1, 2, 3...)."
                )

            att_start, att_length = day_runs[0]
            ot_start, ot_length = None, 0

            # The second run of dates is the OT block. The row above it
            # says "OT"; do not use a block labelled as something else.
            if len(day_runs) > 1:

                ot_label = (
                    _normalize_header(rows[header_index - 1][day_runs[1][0]])
                    if header_index
                    else ""
                )

                if not ot_label or ot_label.startswith(("ot", "overtime")):
                    ot_start, ot_length = day_runs[1]
                else:
                    log.append(
                        f"WARNING: {label}: second date block is labelled "
                        f"'{ot_label}', not OT, so it was ignored"
                    )

            if att_length < last_day:
                log.append(
                    f"WARNING: {label}: only {att_length} date columns "
                    f"for a {last_day}-day month"
                )

            id_col = _first_column(names, DEBARI_ID_HEADERS)
            gp_col = _first_column(names, DEBARI_GP_HEADERS)
            name_col = _first_column(names, DEBARI_NAME_HEADERS)
            ns_col = _first_column(names, DEBARI_NS_HEADERS)
            dept_col = next(
                (
                    col for col, name in enumerate(names)
                    if name.startswith("department")
                ),
                None
            )

            # ----------------------------------------------------
            # Employees of this table
            # ----------------------------------------------------

            table_end = (
                header_rows[position + 1]
                if position + 1 < len(header_rows)
                else len(rows)
            )

            employee_count = 0
            ot_total = 0
            ns_total = 0

            for row_index in range(header_index + 1, table_end):

                row = rows[row_index]
                emp_id = _cell_text(row[id_col])

                # Skips blank rows, titles and totals.
                if not re.search(r"\d", emp_id):
                    continue

                gp_no = _cell_text(row[gp_col]) if gp_col is not None else ""
                emp_code = _find_debari_employee(emp_id, gp_no)
                employee_count += 1

                # Written once, on the employee's first row.
                ns_days = (
                    _cell_number(row[ns_col]) if ns_col is not None else None
                )

                for day in range(1, min(att_length, last_day) + 1):

                    raw_val = row[att_start + day - 1]
                    status = map_status(raw_val)

                    overtime = None

                    if day <= ot_length:
                        ot_cell = row[ot_start + day - 1]
                        overtime = _cell_number(ot_cell)

                        if overtime is None and _cell_text(ot_cell):
                            log.append(
                                f"WARNING: row {row_index + 1}, {emp_id}, "
                                f"day {day}: OT '{_cell_text(ot_cell)}' "
                                "is not a number"
                            )

                    if status is None:
                        if overtime:
                            log.append(
                                f"WARNING: row {row_index + 1}, {emp_id}, "
                                f"day {day}: OT {overtime:g} ignored because "
                                "attendance is blank"
                            )
                        continue

                    records.append({
                        "Attendance Date": build_date(year, month, day),
                        "GP NO": gp_no or emp_id,
                        "Employee": emp_code,
                        "Employee Name": (
                            _cell_text(row[name_col])
                            if name_col is not None
                            else ""
                        ),
                        "Site": "",
                        "Department": (
                            _cell_text(row[dept_col])
                            if dept_col is not None
                            else ""
                        ),
                        "Designation": "",
                        "Raw Status": _cell_text(raw_val),
                        "Status": status,
                        "Sheet": sheet_name,
                        "Company": company or "",
                        "Branch": branch or "",
                        "Overtime": overtime,
                        "NS Days": ns_days,
                    })

                    ot_total += overtime or 0
                    ns_total += ns_days or 0
                    ns_days = None

                if ns_days:
                    log.append(
                        f"WARNING: row {row_index + 1}, {emp_id}: "
                        f"NS days {ns_days:g} ignored because the employee "
                        "has no attendance"
                    )

            log.append(
                f"{label}: {employee_count} employees, "
                + (
                    f"OT total {ot_total:g}, "
                    if ot_start is not None
                    else "no OT block, "
                )
                + (
                    f"NS days total {ns_total:g}"
                    if ns_col is not None
                    else "no NS days column"
                )
            )

    if not records:
        frappe.throw(
            "No attendance rows found. The sheet needs a header row with "
            "E-ID and the dates 1, 2, 3... " + " | ".join(log)
        )

    df_final = pd.DataFrame.from_records(records)

    # ------------------------------------------------------------
    # Things the user should check
    # ------------------------------------------------------------

    unresolved = df_final.loc[
        df_final["Employee"] == "", "GP NO"
    ].drop_duplicates().tolist()

    if unresolved:
        log.append(
            f"WARNING: {len(unresolved)} employees not found in ERP "
            f"(first 20): {', '.join(unresolved[:20])}"
        )

    resolved = df_final[df_final["Employee"] != ""]
    repeated = resolved.loc[
        resolved.duplicated(["Employee", "Attendance Date"]), "Employee"
    ].drop_duplicates().tolist()

    if repeated:
        log.append(
            f"WARNING: {len(repeated)} employees appear more than once for "
            f"the same date (first 20): {', '.join(repeated[:20])}"
        )

    out_dir = os.path.dirname(output_path)

    if out_dir:
        os.makedirs(out_dir, exist_ok=True)

    df_final.to_excel(output_path, index=False)

    # get_debari_om_cleaner copies these lines to the processing log.
    df_final.attrs["cleaning_log"] = log

    return df_final


def get_debari_om_cleaner(doc):
    """Return the cleaner, set to write its summary to doc's processing log."""

    def clean_manual_attendance_debari_om_with_log(**kwargs):

        df = clean_manual_attendance_debari_om(**kwargs)

        for message in df.attrs["cleaning_log"]:
            append_log(doc, message)

        return df

    return clean_manual_attendance_debari_om_with_log

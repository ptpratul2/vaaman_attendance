# clean_daily_inout_monthly_flag.py
"""
Cleaner for a MERGED MONTHLY punch report (multiple daily files combined
into one, via merge_punch_files.py, with a Date column added per row).

This is a Date-column-aware version of clean_daily_inout7_1.py — instead
of extracting the date from the filename (which only works for a single
day's file), it reads a "Date" column directly from each row.

ASSUMED INPUT FORMAT (same columns as the original Tata Angul daily
punch file, PLUS a Date column, produced by merge_punch_files.py):

    Date | Safety Pass No | Workman Name | Gatepass Dept. | Flag | Shift |
    Punch Time/HH:MM:SS | Reader Department | Reader Location

    - Flag = "IN" or "OUT" (each punch is a separate row)
    - Multiple IN/OUT rows per employee per day are possible

Output (same shape as clean_daily_inout7_1.py, so it plugs into the same
Data Import -> Attendance pipeline):
    Attendance Date, Employee, Employee Name, Status, In Time, Out Time,
    Working Hours, Over Time, Shift, Company, Branch
"""

import os
from datetime import datetime, timedelta
from typing import Optional
from collections import defaultdict

import frappe
import pandas as pd


def detect_shift(punch_time_str: str) -> str:
    if not punch_time_str:
        return "G"
    try:
        hour = int(punch_time_str.split(":")[0])
        if 6 <= hour < 14:
            return "A"
        elif 14 <= hour < 22:
            return "B"
        elif hour >= 22 or hour < 6:
            return "C"
        return "G"
    except Exception:
        return "G"


def parse_time_to_datetime(date_str: str, time_str: str) -> Optional[datetime]:
    if not date_str or not time_str or pd.isna(time_str):
        return None
    try:
        date_obj = pd.to_datetime(date_str).date()
        parts = str(time_str).split(":")
        hour = int(parts[0])
        minute = int(parts[1]) if len(parts) > 1 else 0
        second = int(parts[2]) if len(parts) > 2 else 0
        return datetime.combine(date_obj, datetime.min.time().replace(hour=hour, minute=minute, second=second))
    except Exception as e:
        print(f"[clean_daily_inout_monthly_flag] Error parsing datetime: {e}, date={date_str}, time={time_str}")
        return None


def format_datetime_output(dt_obj: Optional[datetime]) -> str:
    if not dt_obj:
        return ""
    return dt_obj.strftime("%Y-%m-%d %I:%M:%S %p")


def calculate_working_hours(intime_dt: datetime, outtime_dt: datetime) -> Optional[float]:
    if not intime_dt or not outtime_dt:
        return None
    try:
        if outtime_dt < intime_dt:
            outtime_dt += timedelta(days=1)
        diff = outtime_dt - intime_dt
        return round(diff.total_seconds() / 3600, 2)
    except Exception as e:
        print(f"[clean_daily_inout_monthly_flag] Error calculating hours: {e}")
        return None


def determine_status(total_hours: float) -> str:
    if total_hours >= 7.0:
        return "Present"
    elif total_hours >= 4.5:
        return "Half Day"
    else:
        return "Absent"


def calculate_overtime(working_hours: float) -> str:
    if not working_hours or working_hours <= 0:
        return ""
    overtime = round(working_hours - 9, 2)
    return str(overtime) if overtime >= 1 else ""


_employee_cache = {}


def get_employee_code(safety_pass: str) -> str:
    safety_pass = str(safety_pass).strip()
    if safety_pass in _employee_cache:
        return _employee_cache[safety_pass]
    try:
        emp = frappe.db.get_value("Employee", {"attendance_device_id": safety_pass}, "name")
    except Exception:
        emp = None
    _employee_cache[safety_pass] = emp or ""
    return _employee_cache[safety_pass]


def clean_daily_inout_monthly_flag(
    input_path: str, output_path: str, company: str = None, branch: str = None
) -> pd.DataFrame:
    print("=" * 80)
    print("[clean_daily_inout_monthly_flag] Merged Monthly Punch Report (Date column)")
    print(f"[clean_daily_inout_monthly_flag] Input: {input_path}")
    print("=" * 80)

    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")

    df = pd.read_excel(input_path, dtype=object)
    df.columns = [str(c).strip() for c in df.columns]
    print(f"[clean_daily_inout_monthly_flag] Raw shape: {df.shape}")
    print(f"[clean_daily_inout_monthly_flag] Columns: {df.columns.tolist()}")

    required_cols = ["Date", "Safety Pass No", "Workman Name", "Flag", "Punch Time/HH:MM:SS"]
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        raise ValueError(
            f"Missing required columns: {missing}. This cleaner expects: {required_cols}."
        )

    grouped = defaultdict(lambda: {"in": [], "out": [], "name": ""})

    for idx, row in df.iterrows():
        date_val = row.get("Date")
        safety_pass = row.get("Safety Pass No")
        emp_name = row.get("Workman Name")
        flag = str(row.get("Flag") or "").strip().upper()
        time_val = row.get("Punch Time/HH:MM:SS")

        if pd.isna(date_val) or pd.isna(safety_pass):
            continue

        date_str = pd.to_datetime(date_val).strftime("%Y-%m-%d")
        safety_pass = str(safety_pass).strip()
        emp_name = str(emp_name).strip() if pd.notna(emp_name) else ""

        key = (safety_pass, date_str)
        grouped[key]["name"] = emp_name

        punch_dt = parse_time_to_datetime(date_str, time_val)
        if not punch_dt:
            continue

        if flag == "IN":
            grouped[key]["in"].append(punch_dt)
        elif flag == "OUT":
            grouped[key]["out"].append(punch_dt)

        if (idx + 1) % 5000 == 0:
            print(f"[clean_daily_inout_monthly_flag] Processed {idx + 1} raw rows...")

    print(f"[clean_daily_inout_monthly_flag] Found {len(grouped)} unique employee-date combinations")

    records = []
    for (safety_pass, date_str), data in grouped.items():
        in_times = sorted(data["in"])
        out_times = sorted(data["out"])
        emp_name = data["name"]

        first_in = in_times[0] if in_times else None
        last_out = out_times[-1] if out_times else None

        emp_code = get_employee_code(safety_pass)

        if not first_in or not last_out:
            status = "Absent"
            working_hours = ""
        else:
            hrs = calculate_working_hours(first_in, last_out)
            working_hours = hrs if hrs is not None else ""
            status = determine_status(hrs) if hrs is not None else "Absent"

        shift_code = detect_shift(first_in.strftime("%H:%M:%S")) if first_in else ""
        overtime = calculate_overtime(working_hours) if (working_hours and working_hours > 0) else ""

        records.append({
            "Attendance Date": date_str,
            "Employee": emp_code,
            "Employee Name": emp_name,
            "Status": status,
            "In Time": format_datetime_output(first_in),
            "Out Time": format_datetime_output(last_out),
            "Working Hours": working_hours,
            "Over Time": overtime,
            "Shift": shift_code,
            "Company": company or "",
            "Branch": branch or "",
        })

    df_final = pd.DataFrame.from_records(
        records,
        columns=[
            "Attendance Date", "Employee", "Employee Name", "Status",
            "In Time", "Out Time", "Working Hours", "Over Time",
            "Shift", "Company", "Branch",
        ],
    )

    if df_final.empty:
        raise ValueError("No attendance records could be parsed from the merged file.")

    unresolved = df_final[df_final["Employee"] == ""].shape[0]
    if unresolved:
        print(f"[clean_daily_inout_monthly_flag] WARNING: {unresolved} rows could not "
              f"resolve an Employee (no matching attendance_device_id)")

    out_dir = os.path.dirname(output_path)
    if out_dir and not os.path.exists(out_dir):
        os.makedirs(out_dir, exist_ok=True)

    df_final.to_excel(output_path, index=False)
    print(f"[clean_daily_inout_monthly_flag] Saved cleaned file: {output_path}")
    print(f"[clean_daily_inout_monthly_flag] Total records: {len(df_final)}")
    print("[clean_daily_inout_monthly_flag] Done ✅")

    return df_final
    




# """
# Cleaner for a MERGED MONTHLY punch report.

# Input:
#     One merged Excel containing multiple daily Crystal punch files.

# Expected input columns:
#     Date
#     Safety Pass No
#     Workman Name
#     Gatepass Dept.
#     Flag
#     Shift
#     Punch Time/HH:MM:SS
#     Reader Department
#     Reader Location

# Matching logic:
#     Crystal "Safety Pass No"
#             ↓
#     HR Cleaned Manual Attendance "GP NO"
#             ↓
#     HR Cleaned Manual Attendance "Employee"

# This avoids depending on Employee.attendance_device_id.

# Output:
#     Attendance Date
#     Employee
#     Employee Name
#     Status
#     In Time
#     Out Time
#     Working Hours
#     Over Time
#     Shift
#     Company
#     Branch
# """

# import os
# from datetime import datetime, timedelta
# from typing import Optional
# from collections import defaultdict

# import frappe
# import pandas as pd


# # ---------------------------------------------------------------------------
# # Helpers
# # ---------------------------------------------------------------------------

# def detect_shift(punch_time_str: str) -> str:
#     """Determine shift code from first IN punch time."""

#     if not punch_time_str:
#         return "G"

#     try:
#         hour = int(str(punch_time_str).split(":")[0])

#         if 6 <= hour < 14:
#             return "A"

#         elif 14 <= hour < 22:
#             return "B"

#         elif hour >= 22 or hour < 6:
#             return "C"

#         return "G"

#     except Exception:
#         return "G"


# def parse_time_to_datetime(
#     date_str: str,
#     time_str: str
# ) -> Optional[datetime]:
#     """Convert date + time into Python datetime."""

#     if not date_str or not time_str or pd.isna(time_str):
#         return None

#     try:
#         date_obj = pd.to_datetime(date_str).date()

#         parts = str(time_str).strip().split(":")

#         hour = int(parts[0])
#         minute = int(parts[1]) if len(parts) > 1 else 0
#         second = int(parts[2]) if len(parts) > 2 else 0

#         return datetime.combine(
#             date_obj,
#             datetime.min.time().replace(
#                 hour=hour,
#                 minute=minute,
#                 second=second
#             )
#         )

#     except Exception as e:
#         print(
#             "[clean_daily_inout_monthly_flag] "
#             f"Error parsing datetime: {e}, "
#             f"date={date_str}, time={time_str}"
#         )

#         return None


# def format_datetime_output(
#     dt_obj: Optional[datetime]
# ) -> str:
#     """Format datetime for Attendance import."""

#     if not dt_obj:
#         return ""

#     return dt_obj.strftime(
#         "%Y-%m-%d %I:%M:%S %p"
#     )


# def calculate_working_hours(
#     intime_dt: datetime,
#     outtime_dt: datetime
# ) -> Optional[float]:
#     """Calculate working hours."""

#     if not intime_dt or not outtime_dt:
#         return None

#     try:
#         if outtime_dt < intime_dt:
#             outtime_dt += timedelta(days=1)

#         diff = outtime_dt - intime_dt

#         return round(
#             diff.total_seconds() / 3600,
#             2
#         )

#     except Exception as e:
#         print(
#             "[clean_daily_inout_monthly_flag] "
#             f"Error calculating hours: {e}"
#         )

#         return None


# def determine_status(total_hours: float) -> str:
#     """Determine Attendance status from working hours."""

#     if total_hours >= 7.0:
#         return "Present"

#     elif total_hours >= 4.5:
#         return "Half Day"

#     else:
#         return "Absent"


# def calculate_overtime(
#     working_hours: float
# ) -> str:
#     """Calculate overtime above 9 hours."""

#     if not working_hours or working_hours <= 0:
#         return ""

#     overtime = round(
#         working_hours - 9,
#         2
#     )

#     return str(overtime) if overtime >= 1 else ""


# # ---------------------------------------------------------------------------
# # HR Employee Mapping
# # ---------------------------------------------------------------------------

# def get_hr_employee_mapping(
#     company: str = None,
#     branch: str = None
# ) -> dict:
#     """
#     Build:

#         GP NO -> Employee

#     from the latest submitted and cleaned
#     Manual Attendance Upload for the same company/branch.
#     """

#     upload_filters = {
#         "company": company,
#         "status": "Cleaned",
#         "docstatus": 1,
#     }

#     if branch:
#         upload_filters["branch"] = branch

#     upload_name = frappe.db.get_value(
#         "Manual Attendance Upload",
#         upload_filters,
#         "name",
#         order_by="creation desc"
#     )

#     if not upload_name:
#         frappe.throw(
#             "No cleaned Manual Attendance Upload found for "
#             f"Company: {company}, Branch: {branch}. "
#             "Please upload and submit the HR attendance file first."
#         )

#     print(
#         "[clean_daily_inout_monthly_flag] "
#         f"Using Manual Attendance Upload: {upload_name}"
#     )

#     upload_doc = frappe.get_doc(
#         "Manual Attendance Upload",
#         upload_name
#     )

#     if not upload_doc.cleaned_file:
#         frappe.throw(
#             f"Manual Attendance Upload {upload_name} "
#             "does not have a cleaned file attached."
#         )

#     file_doc = frappe.get_doc(
#         "File",
#         {
#             "file_url": upload_doc.cleaned_file
#         }
#     )

#     hr_file_path = file_doc.get_full_path()

#     print(
#         "[clean_daily_inout_monthly_flag] "
#         f"Reading HR cleaned file: {hr_file_path}"
#     )

#     hr_df = pd.read_excel(
#         hr_file_path,
#         dtype=object
#     )

#     hr_df.columns = [
#         str(col).strip()
#         for col in hr_df.columns
#     ]

#     print(
#         "[clean_daily_inout_monthly_flag] "
#         f"HR cleaned file shape: {hr_df.shape}"
#     )

#     required_columns = [
#         "GP NO",
#         "Employee"
#     ]

#     missing_columns = [
#         column
#         for column in required_columns
#         if column not in hr_df.columns
#     ]

#     if missing_columns:
#         frappe.throw(
#             "HR cleaned attendance file is missing required "
#             f"columns: {', '.join(missing_columns)}"
#         )

#     mapping = {}

#     for _, row in hr_df.iterrows():

#         gp_no = row.get("GP NO")
#         employee = row.get("Employee")

#         if pd.isna(gp_no):
#             continue

#         if pd.isna(employee):
#             continue

#         gp_no = str(gp_no).strip()
#         employee = str(employee).strip()

#         if not gp_no:
#             continue

#         if not employee:
#             continue

#         mapping[gp_no] = employee

#     if not mapping:
#         frappe.throw(
#             "No GP NO → Employee mapping could be created "
#             "from the cleaned Manual Attendance file."
#         )

#     print(
#         "[clean_daily_inout_monthly_flag] "
#         f"Loaded {len(mapping)} GP NO → Employee mappings"
#     )

#     return mapping


# # ---------------------------------------------------------------------------
# # Main Cleaner
# # ---------------------------------------------------------------------------

# def clean_daily_inout_monthly_flag(
#     input_path: str,
#     output_path: str,
#     company: str = None,
#     branch: str = None
# ) -> pd.DataFrame:

#     print("=" * 80)

#     print(
#         "[clean_daily_inout_monthly_flag] "
#         "Merged Monthly Punch Report"
#     )

#     print(
#         "[clean_daily_inout_monthly_flag] "
#         f"Input: {input_path}"
#     )

#     print("=" * 80)

#     # -----------------------------------------------------------------------
#     # Step 1: Validate input file
#     # -----------------------------------------------------------------------

#     if not os.path.exists(input_path):
#         raise FileNotFoundError(
#             f"Input file not found: {input_path}"
#         )

#     # -----------------------------------------------------------------------
#     # Step 2: Load HR GP NO -> Employee mapping
#     # -----------------------------------------------------------------------

#     hr_employee_mapping = get_hr_employee_mapping(
#         company=company,
#         branch=branch
#     )

#     print(
#         "[clean_daily_inout_monthly_flag] "
#         f"Employee mapping loaded: "
#         f"{len(hr_employee_mapping)}"
#     )

#     # -----------------------------------------------------------------------
#     # Step 3: Read merged Crystal Excel
#     # -----------------------------------------------------------------------

#     df = pd.read_excel(
#         input_path,
#         dtype=object
#     )

#     df.columns = [
#         str(column).strip()
#         for column in df.columns
#     ]

#     print(
#         "[clean_daily_inout_monthly_flag] "
#         f"Raw shape: {df.shape}"
#     )

#     print(
#         "[clean_daily_inout_monthly_flag] "
#         f"Columns: {df.columns.tolist()}"
#     )

#     # -----------------------------------------------------------------------
#     # Step 4: Validate required Crystal columns
#     # -----------------------------------------------------------------------

#     required_cols = [
#         "Date",
#         "Safety Pass No",
#         "Workman Name",
#         "Flag",
#         "Punch Time/HH:MM:SS",
#     ]

#     missing = [
#         column
#         for column in required_cols
#         if column not in df.columns
#     ]

#     if missing:
#         raise ValueError(
#             "Missing required columns: "
#             f"{missing}. "
#             f"This cleaner expects: {required_cols}."
#         )

#     # -----------------------------------------------------------------------
#     # Step 5: Group punches by Employee/Safety Pass + Date
#     # -----------------------------------------------------------------------

#     grouped = defaultdict(
#         lambda: {
#             "in": [],
#             "out": [],
#             "name": ""
#         }
#     )

#     for idx, row in df.iterrows():

#         date_val = row.get("Date")

#         safety_pass = row.get(
#             "Safety Pass No"
#         )

#         emp_name = row.get(
#             "Workman Name"
#         )

#         flag = str(
#             row.get("Flag") or ""
#         ).strip().upper()

#         time_val = row.get(
#             "Punch Time/HH:MM:SS"
#         )

#         # Skip rows without date or Safety Pass
#         if pd.isna(date_val) or pd.isna(safety_pass):
#             continue

#         try:
#             date_str = pd.to_datetime(
#                 date_val
#             ).strftime("%Y-%m-%d")

#         except Exception:
#             print(
#                 "[clean_daily_inout_monthly_flag] "
#                 f"Skipping invalid date at row {idx + 2}: "
#                 f"{date_val}"
#             )
#             continue

#         safety_pass = str(
#             safety_pass
#         ).strip()

#         emp_name = (
#             str(emp_name).strip()
#             if pd.notna(emp_name)
#             else ""
#         )

#         key = (
#             safety_pass,
#             date_str
#         )

#         grouped[key]["name"] = emp_name

#         punch_dt = parse_time_to_datetime(
#             date_str,
#             time_val
#         )

#         if not punch_dt:
#             continue

#         if flag == "IN":
#             grouped[key]["in"].append(
#                 punch_dt
#             )

#         elif flag == "OUT":
#             grouped[key]["out"].append(
#                 punch_dt
#             )

#         if (idx + 1) % 5000 == 0:
#             print(
#                 "[clean_daily_inout_monthly_flag] "
#                 f"Processed {idx + 1} raw rows..."
#             )

#     print(
#         "[clean_daily_inout_monthly_flag] "
#         f"Found {len(grouped)} unique "
#         "employee-date combinations"
#     )

#     # -----------------------------------------------------------------------
#     # Step 6: Create cleaned Attendance rows
#     # -----------------------------------------------------------------------

#     records = []

#     unresolved_safety_passes = set()

#     for (
#         safety_pass,
#         date_str
#     ), data in grouped.items():

#         in_times = sorted(
#             data["in"]
#         )

#         out_times = sorted(
#             data["out"]
#         )

#         emp_name = data["name"]

#         first_in = (
#             in_times[0]
#             if in_times
#             else None
#         )

#         last_out = (
#             out_times[-1]
#             if out_times
#             else None
#         )

#         # ---------------------------------------------------------------
#         # IMPORTANT:
#         # Safety Pass No -> HR GP NO -> Employee
#         # ---------------------------------------------------------------

#         emp_code = hr_employee_mapping.get(
#             safety_pass,
#             ""
#         )

#         if not emp_code:
#             unresolved_safety_passes.add(
#                 safety_pass
#             )

#         # ---------------------------------------------------------------
#         # Attendance status
#         # ---------------------------------------------------------------

#         if not first_in or not last_out:

#             status = "Absent"

#             working_hours = ""

#         else:

#             hrs = calculate_working_hours(
#                 first_in,
#                 last_out
#             )

#             working_hours = (
#                 hrs
#                 if hrs is not None
#                 else ""
#             )

#             status = (
#                 determine_status(hrs)
#                 if hrs is not None
#                 else "Absent"
#             )

#         # ---------------------------------------------------------------
#         # Shift
#         # ---------------------------------------------------------------

#         shift_code = (
#             detect_shift(
#                 first_in.strftime(
#                     "%H:%M:%S"
#                 )
#             )
#             if first_in
#             else ""
#         )

#         # ---------------------------------------------------------------
#         # Overtime
#         # ---------------------------------------------------------------

#         overtime = (
#             calculate_overtime(
#                 working_hours
#             )
#             if (
#                 working_hours
#                 and working_hours > 0
#             )
#             else ""
#         )

#         # ---------------------------------------------------------------
#         # Add final record
#         # ---------------------------------------------------------------

#         records.append({

#             "Attendance Date": date_str,

#             "Employee": emp_code,

#             "Employee Name": emp_name,

#             "Status": status,

#             "In Time": format_datetime_output(
#                 first_in
#             ),

#             "Out Time": format_datetime_output(
#                 last_out
#             ),

#             "Working Hours": working_hours,

#             "Over Time": overtime,

#             "Shift": shift_code,

#             "Company": company or "",

#             "Branch": branch or "",
#         })

#     # -----------------------------------------------------------------------
#     # Step 7: Create final DataFrame
#     # -----------------------------------------------------------------------

#     df_final = pd.DataFrame.from_records(
#         records,
#         columns=[
#             "Attendance Date",
#             "Employee",
#             "Employee Name",
#             "Status",
#             "In Time",
#             "Out Time",
#             "Working Hours",
#             "Over Time",
#             "Shift",
#             "Company",
#             "Branch",
#         ],
#     )

#     if df_final.empty:
#         raise ValueError(
#             "No attendance records could be parsed "
#             "from the merged Crystal file."
#         )

#     # -----------------------------------------------------------------------
#     # Step 8: Report unresolved employees
#     # -----------------------------------------------------------------------

#     if unresolved_safety_passes:

#         print(
#             "[clean_daily_inout_monthly_flag] "
#             f"WARNING: {len(unresolved_safety_passes)} "
#             "Safety Pass No(s) could not be mapped "
#             "to an Employee."
#         )

#         unresolved_list = sorted(
#             unresolved_safety_passes
#         )

#         print(
#             "[clean_daily_inout_monthly_flag] "
#             "Unresolved Safety Pass No:"
#         )

#         for safety_pass in unresolved_list[:100]:

#             print(
#                 f"   - {safety_pass}"
#             )

#         if len(unresolved_list) > 100:

#             print(
#                 "[clean_daily_inout_monthly_flag] "
#                 f"... and "
#                 f"{len(unresolved_list) - 100} more"
#             )

#     # -----------------------------------------------------------------------
#     # Step 9: Save cleaned Excel
#     # -----------------------------------------------------------------------

#     out_dir = os.path.dirname(
#         output_path
#     )

#     if out_dir and not os.path.exists(
#         out_dir
#     ):

#         os.makedirs(
#             out_dir,
#             exist_ok=True
#         )

#     df_final.to_excel(
#         output_path,
#         index=False
#     )

#     # -----------------------------------------------------------------------
#     # Step 10: Final logs
#     # -----------------------------------------------------------------------

#     print(
#         "[clean_daily_inout_monthly_flag] "
#         f"Saved cleaned file: {output_path}"
#     )

#     print(
#         "[clean_daily_inout_monthly_flag] "
#         f"Total records: {len(df_final)}"
#     )

#     print(
#         "[clean_daily_inout_monthly_flag] "
#         f"Records with Employee: "
#         f"{df_final['Employee'].astype(bool).sum()}"
#     )

#     print(
#         "[clean_daily_inout_monthly_flag] "
#         f"Records without Employee: "
#         f"{(~df_final['Employee'].astype(bool)).sum()}"
#     )

#     print(
#         "[clean_daily_inout_monthly_flag] Done ✅"
#     )

#     return df_final    
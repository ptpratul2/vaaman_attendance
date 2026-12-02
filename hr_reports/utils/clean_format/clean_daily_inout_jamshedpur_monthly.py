# clean_daily_inout_jamshedpur_monthly.py
"""
Cleaner for Jamshedpur MERGED MONTHLY punch report.

Input format:

    Date | Safety Pass No | Workman Name | Gatepass Dept. | Flag | Shift |
    Punch Time/HH:MM:SS | Reader Department | Reader Location

Important:
- Date is taken directly from the Excel "Date" column.
- Filename is NOT used for attendance date.
- Multiple IN/OUT punches per employee per day are supported.
- First IN and last OUT are used.
- Employee lookup:
    1. Employee.name = Safety Pass No
    2. Employee.attendance_device_id = Safety Pass No
- Output is ready for ERPNext Attendance Data Import.

Output:

    Attendance Date
    Employee
    Employee Name
    Status
    In Time
    Out Time
    Working Hours
    Over Time
    Shift
    Company
    Branch
"""

import os
from datetime import datetime, timedelta
from typing import Optional
from collections import defaultdict

import frappe
import pandas as pd


# ============================================================
# EMPLOYEE CACHE
# ============================================================

_employee_cache = {}


# ============================================================
# SHIFT
# ============================================================

def detect_shift(punch_time_str: str) -> str:
    """
    Detect shift from first IN punch.

    06:00 - 14:00 -> A
    14:00 - 22:00 -> B
    22:00 - 06:00 -> C
    Otherwise      -> G
    """

    if not punch_time_str:
        return "G"

    try:
        hour = int(str(punch_time_str).split(":")[0])

        if 6 <= hour < 14:
            return "A"

        elif 14 <= hour < 22:
            return "B"

        elif hour >= 22 or hour < 6:
            return "C"

        return "G"

    except Exception:
        return "G"


# ============================================================
# DATE + TIME
# ============================================================

def parse_time_to_datetime(
    date_str: str,
    time_str
) -> Optional[datetime]:
    """
    Combine Date column + Punch Time into datetime.
    """

    if not date_str or time_str is None or pd.isna(time_str):
        return None

    try:
        date_obj = pd.to_datetime(date_str).date()

        time_text = str(time_str).strip()

        if not time_text:
            return None

        parts = time_text.split(":")

        hour = int(parts[0])
        minute = int(parts[1]) if len(parts) > 1 else 0
        second = int(float(parts[2])) if len(parts) > 2 else 0

        return datetime.combine(
            date_obj,
            datetime.min.time().replace(
                hour=hour,
                minute=minute,
                second=second
            )
        )

    except Exception as e:
        print(
            "[clean_daily_inout_jamshedpur_monthly] "
            f"Error parsing datetime: {e} | "
            f"date={date_str} | time={time_str}"
        )
        return None


def format_datetime_output(
    dt_obj: Optional[datetime]
) -> str:

    if not dt_obj:
        return ""

    return dt_obj.strftime(
        "%Y-%m-%d %I:%M:%S %p"
    )


# ============================================================
# WORKING HOURS
# ============================================================

def calculate_working_hours(
    intime_dt: datetime,
    outtime_dt: datetime
) -> Optional[float]:

    if not intime_dt or not outtime_dt:
        return None

    try:

        # Night shift:
        # OUT may technically belong to next day
        if outtime_dt < intime_dt:
            outtime_dt += timedelta(days=1)

        diff = outtime_dt - intime_dt

        hours = diff.total_seconds() / 3600

        return round(hours, 2)

    except Exception as e:

        print(
            "[clean_daily_inout_jamshedpur_monthly] "
            f"Error calculating hours: {e}"
        )

        return None


# ============================================================
# ATTENDANCE STATUS
# ============================================================

def determine_status(total_hours: float) -> str:

    if total_hours >= 7.0:
        return "Present"

    elif total_hours >= 4.5:
        return "Half Day"

    else:
        return "Absent"


# ============================================================
# OVERTIME
# ============================================================

def calculate_overtime(working_hours: float) -> str:

    if not working_hours or working_hours <= 0:
        return ""

    # Existing logic:
    # Shift considered as 9 hours
    overtime = round(working_hours - 9, 2)

    # Only show OT if >= 1 hour
    if overtime >= 1:
        return str(overtime)

    return ""


# ============================================================
# EMPLOYEE LOOKUP
# ============================================================

def get_employee_code(safety_pass: str) -> str:
    """
    Resolve Safety Pass No to ERPNext Employee.

    Jamshedpur data can contain:

        Safety Pass No = V41823

    while ERPNext may have:

        Employee.name = V41823
        attendance_device_id = RW0524193890

    Therefore:

        1. Try Employee.name
        2. Try attendance_device_id
        3. Try trimmed Employee.name
        4. Try trimmed attendance_device_id
        5. Try case-insensitive match
    """

    if safety_pass is None:
        return ""

    safety_pass = str(safety_pass).strip()

    if not safety_pass:
        return ""

    # Cache
    if safety_pass in _employee_cache:
        return _employee_cache[safety_pass]

    employee_id = None

    try:

        # ----------------------------------------------------
        # 1. MOST IMPORTANT FOR JAMSHEDPUR
        # Safety Pass No itself is Employee ID
        # Example: V41823 -> Employee V41823
        # ----------------------------------------------------

        employee_id = frappe.db.get_value(
            "Employee",
            {"name": safety_pass},
            "name"
        )

        if employee_id:
            print(
                f"[Employee Lookup] "
                f"{safety_pass} -> {employee_id} "
                f"(matched Employee.name)"
            )

        # ----------------------------------------------------
        # 2. Fallback: attendance_device_id
        # ----------------------------------------------------

        if not employee_id:

            employee_id = frappe.db.get_value(
                "Employee",
                {"attendance_device_id": safety_pass},
                "name"
            )

            if employee_id:
                print(
                    f"[Employee Lookup] "
                    f"{safety_pass} -> {employee_id} "
                    f"(matched attendance_device_id)"
                )

        # ----------------------------------------------------
        # 3. TRIM Employee.name
        # ----------------------------------------------------

        if not employee_id:

            result = frappe.db.sql(
                """
                SELECT name
                FROM `tabEmployee`
                WHERE TRIM(name) = %s
                LIMIT 1
                """,
                (safety_pass,),
                as_dict=False
            )

            employee_id = (
                result[0][0]
                if result
                else None
            )

            if employee_id:
                print(
                    f"[Employee Lookup] "
                    f"{safety_pass} -> {employee_id} "
                    f"(matched trimmed name)"
                )

        # ----------------------------------------------------
        # 4. TRIM attendance_device_id
        # ----------------------------------------------------

        if not employee_id:

            result = frappe.db.sql(
                """
                SELECT name
                FROM `tabEmployee`
                WHERE TRIM(attendance_device_id) = %s
                LIMIT 1
                """,
                (safety_pass,),
                as_dict=False
            )

            employee_id = (
                result[0][0]
                if result
                else None
            )

            if employee_id:
                print(
                    f"[Employee Lookup] "
                    f"{safety_pass} -> {employee_id} "
                    f"(matched trimmed device ID)"
                )

        # ----------------------------------------------------
        # 5. CASE-INSENSITIVE NAME
        # ----------------------------------------------------

        if not employee_id:

            result = frappe.db.sql(
                """
                SELECT name
                FROM `tabEmployee`
                WHERE LOWER(TRIM(name)) = LOWER(%s)
                LIMIT 1
                """,
                (safety_pass,),
                as_dict=False
            )

            employee_id = (
                result[0][0]
                if result
                else None
            )

            if employee_id:
                print(
                    f"[Employee Lookup] "
                    f"{safety_pass} -> {employee_id} "
                    f"(case-insensitive name)"
                )

        # ----------------------------------------------------
        # 6. CASE-INSENSITIVE DEVICE ID
        # ----------------------------------------------------

        if not employee_id:

            result = frappe.db.sql(
                """
                SELECT name
                FROM `tabEmployee`
                WHERE LOWER(TRIM(attendance_device_id)) = LOWER(%s)
                LIMIT 1
                """,
                (safety_pass,),
                as_dict=False
            )

            employee_id = (
                result[0][0]
                if result
                else None
            )

            if employee_id:
                print(
                    f"[Employee Lookup] "
                    f"{safety_pass} -> {employee_id} "
                    f"(case-insensitive device ID)"
                )

        # ----------------------------------------------------
        # FINAL RESULT
        # ----------------------------------------------------

        employee_id = employee_id or ""

        if not employee_id:

            print(
                f"[Employee Lookup WARNING] "
                f"Employee NOT FOUND for Safety Pass: "
                f"{safety_pass}"
            )

    except Exception as e:

        print(
            f"[Employee Lookup ERROR] "
            f"Safety Pass={safety_pass} | "
            f"Error={str(e)}"
        )

        employee_id = ""

    _employee_cache[safety_pass] = employee_id

    return employee_id


# ============================================================
# MAIN CLEANER
# ============================================================

def clean_daily_inout_jamshedpur_monthly(
    input_path: str,
    output_path: str,
    company: str = None,
    branch: str = None
) -> pd.DataFrame:

    print("=" * 80)
    print(
        "[clean_daily_inout_jamshedpur_monthly] "
        "JAMSHEDPUR MERGED MONTHLY CLEANER"
    )
    print("=" * 80)

    print(f"Input   : {input_path}")
    print(f"Output  : {output_path}")
    print(f"Company : {company}")
    print(f"Branch  : {branch}")

    # --------------------------------------------------------
    # FILE CHECK
    # --------------------------------------------------------

    if not os.path.exists(input_path):
        raise FileNotFoundError(
            f"Input file not found: {input_path}"
        )

    # --------------------------------------------------------
    # READ EXCEL
    # --------------------------------------------------------

    df = pd.read_excel(
        input_path,
        dtype=object
    )

    df.columns = [
        str(c).strip()
        for c in df.columns
    ]

    print(
        f"[clean_daily_inout_jamshedpur_monthly] "
        f"Raw rows: {len(df)}"
    )

    print(
        "[clean_daily_inout_jamshedpur_monthly] "
        f"Columns: {df.columns.tolist()}"
    )

    # --------------------------------------------------------
    # REQUIRED COLUMNS
    # --------------------------------------------------------

    required_cols = [
        "Date",
        "Safety Pass No",
        "Workman Name",
        "Flag",
        "Punch Time/HH:MM:SS"
    ]

    missing = [
        col
        for col in required_cols
        if col not in df.columns
    ]

    if missing:

        raise ValueError(
            "Missing required columns: "
            f"{missing}. "
            f"Expected columns: {required_cols}"
        )

    # --------------------------------------------------------
    # BASIC SOURCE DEBUG
    # --------------------------------------------------------

    print("\n===== SOURCE DEBUG =====")

    print(
        "Date range:",
        df["Date"].min(),
        "to",
        df["Date"].max()
    )

    print(
        "Unique Dates:",
        df["Date"].nunique()
    )

    print(
        "Unique Safety Pass:",
        df["Safety Pass No"].nunique()
    )

    print(
        "Flag distribution:"
    )

    print(
        df["Flag"]
        .astype(str)
        .str.strip()
        .str.upper()
        .value_counts(dropna=False)
        .to_string()
    )

    # --------------------------------------------------------
    # GROUP BY EMPLOYEE + DATE
    # --------------------------------------------------------

    grouped = defaultdict(
        lambda: {
            "in": [],
            "out": [],
            "name": "",
            "department": ""
        }
    )

    skipped_rows = 0

    # --------------------------------------------------------
    # PROCESS RAW PUNCHES
    # --------------------------------------------------------

    for idx, row in df.iterrows():

        date_val = row.get("Date")

        safety_pass = row.get(
            "Safety Pass No"
        )

        emp_name = row.get(
            "Workman Name"
        )

        flag = str(
            row.get("Flag") or ""
        ).strip().upper()

        time_val = row.get(
            "Punch Time/HH:MM:SS"
        )

        department = str(
            row.get("Gatepass Dept.") or ""
        ).strip()

        # ----------------------------------------------------
        # Skip invalid rows
        # ----------------------------------------------------

        if (
            pd.isna(date_val)
            or pd.isna(safety_pass)
        ):

            skipped_rows += 1
            continue

        # ----------------------------------------------------
        # DATE COMES FROM EXCEL DATE COLUMN
        # NOT FROM FILENAME
        # ----------------------------------------------------

        try:

            date_str = pd.to_datetime(
                date_val
            ).strftime("%Y-%m-%d")

        except Exception as e:

            print(
                f"[Date Error] Row {idx + 2}: "
                f"{date_val} | {e}"
            )

            skipped_rows += 1
            continue

        safety_pass = str(
            safety_pass
        ).strip()

        emp_name = (
            str(emp_name).strip()
            if pd.notna(emp_name)
            else ""
        )

        # ----------------------------------------------------
        # IMPORTANT:
        # Employee + Date
        # ----------------------------------------------------

        key = (
            safety_pass,
            date_str
        )

        grouped[key]["name"] = emp_name
        grouped[key]["department"] = department

        # ----------------------------------------------------
        # PARSE PUNCH TIME
        # ----------------------------------------------------

        punch_dt = parse_time_to_datetime(
            date_str,
            time_val
        )

        if not punch_dt:
            continue

        # ----------------------------------------------------
        # IN / OUT
        # ----------------------------------------------------

        if flag == "IN":

            grouped[key]["in"].append(
                punch_dt
            )

        elif flag == "OUT":

            grouped[key]["out"].append(
                punch_dt
            )

        else:

            # Do not change attendance logic.
            # Just log unknown flags.
            if flag:

                print(
                    f"[Unknown Flag] "
                    f"Row {idx + 2}: "
                    f"Safety Pass={safety_pass}, "
                    f"Date={date_str}, "
                    f"Flag={flag}"
                )

        if (idx + 1) % 5000 == 0:

            print(
                "[clean_daily_inout_jamshedpur_monthly] "
                f"Processed {idx + 1} rows..."
            )

    # --------------------------------------------------------
    # GROUP SUMMARY
    # --------------------------------------------------------

    print("\n===== GROUP SUMMARY =====")

    print(
        "Employee-Date combinations:",
        len(grouped)
    )

    print(
        "Skipped raw rows:",
        skipped_rows
    )

    # --------------------------------------------------------
    # CREATE FINAL RECORDS
    # --------------------------------------------------------

    records = []

    employees_found = 0
    employees_not_found = 0

    no_in_count = 0
    no_out_count = 0
    no_both_count = 0

    multiple_punch_count = 0

    # --------------------------------------------------------
    # PROCESS EACH EMPLOYEE + DATE
    # --------------------------------------------------------

    for (
        safety_pass,
        date_str
    ), data in grouped.items():

        in_times = sorted(
            data["in"]
        )

        out_times = sorted(
            data["out"]
        )

        emp_name = data["name"]

        # ----------------------------------------------------
        # Employee lookup
        # ----------------------------------------------------

        emp_code = get_employee_code(
            safety_pass
        )

        if emp_code:
            employees_found += 1
        else:
            employees_not_found += 1

        # ----------------------------------------------------
        # FIRST IN / LAST OUT
        # ----------------------------------------------------

        first_in = (
            in_times[0]
            if in_times
            else None
        )

        last_out = (
            out_times[-1]
            if out_times
            else None
        )

        # ----------------------------------------------------
        # ATTENDANCE STATUS
        # ----------------------------------------------------

        if not first_in and not last_out:

            status = "Absent"
            working_hours = ""

            no_both_count += 1

        elif not first_in:

            status = "Absent"
            working_hours = ""

            no_in_count += 1

        elif not last_out:

            status = "Absent"
            working_hours = ""

            no_out_count += 1

        else:

            hrs = calculate_working_hours(
                first_in,
                last_out
            )

            if hrs is not None:

                working_hours = hrs

                status = determine_status(
                    hrs
                )

            else:

                working_hours = ""
                status = "Absent"

        # ----------------------------------------------------
        # SHIFT
        # ----------------------------------------------------

        if first_in:

            shift_code = detect_shift(
                first_in.strftime("%H:%M:%S")
            )

        else:

            shift_code = ""

        # ----------------------------------------------------
        # OVERTIME
        # ----------------------------------------------------

        if (
            isinstance(working_hours, (int, float))
            and working_hours > 0
        ):

            overtime = calculate_overtime(
                working_hours
            )

        else:

            overtime = ""

        # ----------------------------------------------------
        # MULTIPLE PUNCH DEBUG
        # ----------------------------------------------------

        if (
            len(in_times) > 1
            or len(out_times) > 1
        ):

            multiple_punch_count += 1

        # ----------------------------------------------------
        # FINAL RECORD
        # ----------------------------------------------------

        records.append({

            "Attendance Date": date_str,

            "Employee": emp_code,

            "Employee Name": emp_name,

            "Status": status,

            "In Time": format_datetime_output(
                first_in
            ),

            "Out Time": format_datetime_output(
                last_out
            ),

            "Working Hours": working_hours,

            "Over Time": overtime,

            "Shift": shift_code,

            "Company": company or "",

            "Branch": branch or ""
        })

    # --------------------------------------------------------
    # FINAL DATAFRAME
    # --------------------------------------------------------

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
            "Branch"
        ]
    )

    # --------------------------------------------------------
    # FINAL DEBUG
    # --------------------------------------------------------

    print("\n" + "=" * 80)
    print("FINAL CLEANING SUMMARY")
    print("=" * 80)

    print(
        "Total attendance records:",
        len(df_final)
    )

    print(
        "Employees found:",
        employees_found
    )

    print(
        "Employees NOT found:",
        employees_not_found
    )

    print(
        "Multiple punch employee-days:",
        multiple_punch_count
    )

    print(
        "Missing IN:",
        no_in_count
    )

    print(
        "Missing OUT:",
        no_out_count
    )

    print(
        "Missing both IN/OUT:",
        no_both_count
    )

    if not df_final.empty:

        print(
            "\nStatus distribution:"
        )

        print(
            df_final["Status"]
            .value_counts()
            .to_string()
        )

        print(
            "\nDate distribution:"
        )

        print(
            df_final["Attendance Date"]
            .value_counts()
            .sort_index()
            .to_string()
        )

    # --------------------------------------------------------
    # EMPTY CHECK
    # --------------------------------------------------------

    if df_final.empty:

        raise ValueError(
            "No attendance records could "
            "be created from the merged file."
        )

    # --------------------------------------------------------
    # UNRESOLVED EMPLOYEE DEBUG
    # --------------------------------------------------------

    unresolved = df_final[
        df_final["Employee"].fillna("") == ""
    ]

    if not unresolved.empty:

        print(
            "\n===== UNRESOLVED EMPLOYEES ====="
        )

        print(
            "Total unresolved:",
            len(unresolved)
        )

        print(
            unresolved[
                [
                    "Attendance Date",
                    "Employee",
                    "Employee Name"
                ]
            ]
            .head(50)
            .to_string(index=False)
        )

    # --------------------------------------------------------
    # SAVE
    # --------------------------------------------------------

    out_dir = os.path.dirname(
        output_path
    )

    if (
        out_dir
        and not os.path.exists(out_dir)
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
        "\n[clean_daily_inout_jamshedpur_monthly] "
        f"Saved cleaned file: {output_path}"
    )

    print(
        "[clean_daily_inout_jamshedpur_monthly] "
        f"Total records: {len(df_final)}"
    )

    print(
        "[clean_daily_inout_jamshedpur_monthly] "
        "Done ✅"
    )

    return df_final
    
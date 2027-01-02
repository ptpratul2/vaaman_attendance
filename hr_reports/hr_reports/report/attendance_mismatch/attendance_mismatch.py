
# Copyright (c) 2026, ms and contributors
# For license information, please see license.txt

import calendar

import frappe
import pandas as pd


# ---------------------------------------------------------------------------
# Normalize values
# ---------------------------------------------------------------------------

def _norm(value):
    if value is None:
        return ""

    try:
        if pd.isna(value):
            return ""
    except Exception:
        pass

    return str(value).strip().lower()


# ---------------------------------------------------------------------------
# Existing equivalence rules
# + Global leave status rules
# ---------------------------------------------------------------------------

def is_equivalent(
    hr_status,
    sys_status,
    sys_leave_type
):
    hr = _norm(hr_status)
    sys_ = _norm(sys_status)
    leave_type = _norm(sys_leave_type)

    status_mapping = {

        # Present
        "p": "present",
        "pr": "present",
        "present": "present",

        # Absent
        "a": "absent",
        "ab": "absent",
        "absent": "absent",

        # Half Day
        "hlf": "half day",
        "hd": "half day",
        "half day": "half day",

        # Weekly Off
        "wo": "weekly off",
        "w/o": "weekly off",
        "r": "weekly off",
        "weekly off": "weekly off",

        # Weekly Off Paid
        "wop": "weekly off paid",
        "w/op": "weekly off paid",
        "weekly off paid": "weekly off paid",

        # Leave
        "l": "on leave",
        "leave": "on leave",
        "on leave": "on leave",

        # On Duty
        "od": "on duty",
        "on duty": "on duty",

        # Comp Off
        "co": "on leave",
        "c-off": "on leave",
        "c off": "on leave",
        "comp off": "on leave",
    }

    expected_system_status = status_mapping.get(hr)

    # -----------------------------------------------------------------------
    # GLOBAL LEAVE CODE RULES
    #
    # PL / L -> On Leave + Paid Leave (Casual Leave, Sick Leave, Privilege Leave)
    # CL     -> On Leave + Casual Leave
    # SL     -> On Leave + Sick Leave
    # FL     -> On Leave + Festival Leave
    # CO     -> On Leave + Compensatory Off
    # C-OFF  -> On Leave + Compensatory Off
    #
    # These rules are GLOBAL and have no branch/site condition.
    # -----------------------------------------------------------------------

    paid_leave_types = {
        "casual leave",
        "sick leave",
        "privilege leave",
    }

    leave_code_mapping = {
        "cl": "casual leave",
        "sl": "sick leave",
        "fl": "festival leave",
        "co": "compensatory off",
        "c-off": "compensatory off",
        "c off": "compensatory off",
    }
    # ML = Medical Leave -> Special Leave (SPL)
    if hr == "ml":
        return (
            sys_ == "on leave"
            and leave_type in (
                "special leave",
                "spl",
            )
        )
    if hr in leave_code_mapping:
        return(
            sys_ == "on leave"
            and leave_type == leave_code_mapping[hr]
        )

    # -----------------------------------------------------------------------
    # PL / L / Leave / On Leave
    #
    # Matched only against Casual Leave, Sick Leave, or Privilege Leave.
    # -----------------------------------------------------------------------

    if hr in (
        "pl",
        "l",
        "el",
        "leave",
        "on leave",
    ):
        return (
            sys_ == "on leave"
            and leave_type in paid_leave_types
        )

    # -----------------------------------------------------------------------
    # Specific Leave Codes
    # -----------------------------------------------------------------------

    if hr in leave_code_mapping:
        return (
            sys_ == "on leave"
            and leave_type == leave_code_mapping[hr]
        )

    # -----------------------------------------------------------------------
    # Known short code
    # -----------------------------------------------------------------------

    if expected_system_status:

        if sys_ == expected_system_status:
            return True

        # OD -> Present
        if (
            hr == "od"
            and sys_ == "present"
        ):
            return True

        # WOP / W/OP / Weekly Off Paid -> Present
        if (
            hr in ("wop", "w/op", "weekly off paid")
            and sys_ == "present"
        ):
            return True

        # CO / C-OFF -> On Leave + Compensatory Off
        if (
            hr in (
                "co",
                "c-off",
                "c off",
                "comp off"
            )
            and sys_ == "on leave"
            and leave_type == "compensatory off"
        ):
            return True

        return False

    # -----------------------------------------------------------------------
    # Existing full-text equivalence rules
    # -----------------------------------------------------------------------

    if hr == sys_:
        return True

    if (
        hr == "on duty"
        and sys_ == "present"
    ):
        return True

    if (
        hr == "half day"
        and sys_ == "half day"
    ):
        return True

    if (
        hr in (
            "comp off",
            "c-off",
            "c off"
        )
        and sys_ == "on leave"
        and leave_type == "compensatory off"
    ):
        return True

    if (
        hr == "leave"
        and sys_ == "on leave"
    ):
        return True

    if (
        hr == "weekly off paid"
        and sys_ == "present"
    ):
        return True

    return False


# ---------------------------------------------------------------------------
# PH / PPH / NH / GP Match Logic
# ---------------------------------------------------------------------------

def is_match(
    hr_status,
    sys_status,
    sys_leave_type,
    is_holiday_date,
    system_record_missing
):
    hr = _norm(hr_status)
    sys_ = _norm(sys_status)

    # -----------------------------------------------------------------------
    # PH = PUBLIC HOLIDAY / NH = NATIONAL HOLIDAY
    # Holiday List + ERP Attendance must be blank (no Present/Absent/etc.)
    # -----------------------------------------------------------------------

    if hr in (
        "ph",
        "public holiday",
        "holiday",
        "nh",
        "national holiday",
    ):
        return (
            bool(is_holiday_date)
            and bool(system_record_missing)
        )

    # -----------------------------------------------------------------------
    # PPH / PHP = PRESENT ON PUBLIC HOLIDAY
    # Check ERP Attendance first (Present = Match).
    # If ERP Attendance is blank, return False so BUILD CELL checks
    # Holiday List (|H if holiday, |NF otherwise).
    # -----------------------------------------------------------------------

    if hr in (
        "pph",
        "php",
        "present on public holiday",
        "present on holiday"
    ):
        if system_record_missing:
            return False

        return sys_ == "present"

    # -----------------------------------------------------------------------
    # GP = GATE PASS
    #
    # Final Sheet GP + ERP Present = MATCH
    # Final Sheet GP + ERP Blank   = NOT FOUND
    # Final Sheet GP + Other ERP Status = MISMATCH
    #
    # Only GP logic is added here.
    # No other status logic is changed.
    # -----------------------------------------------------------------------

    if hr in (
        "gp",
        "gate pass",
        "gatepass"
    ):

        if system_record_missing:
            return False

        return sys_ == "present"

    # -----------------------------------------------------------------------
    # NEW:
    # ABSENT + ERP BLANK + HOLIDAY = MATCH
    #
    # Only Absent is affected here.
    # No other status is changed.
    # -----------------------------------------------------------------------

    if (
        hr in (
            "ab",
            "a",
            "absent"
        )
        and system_record_missing
        and is_holiday_date
    ):
        return True

    # -----------------------------------------------------------------------
    # Normal status
    # -----------------------------------------------------------------------

    if system_record_missing:
        return False

    return is_equivalent(
        hr_status,
        sys_status,
        sys_leave_type
    )


# ---------------------------------------------------------------------------
# Legend
# ---------------------------------------------------------------------------

LEGEND_HTML = """
<div style="
    padding:10px 14px;
    margin:10px 0;
    background:#f8f8f8;
    border:1px solid #e0e0e0;
    border-radius:4px;
    font-size:13px;
">

Status: Final Sheet Status | System Attendance Status

<br>

P = Present,
AB = Absent,
HD = Half Day,
L = Leave,
WO = Weekly Off,
R = Weekly Off,
WOP = Weekly Off Paid,

<br>

C-OFF = Compensatory Off,
CL = Casual Leave,
SL = Sick Leave,
FL = Festival Leave,
PL = Paid Leave,

<br>

PH = Public Holiday,
NH = National Holiday,
PPH = Present on Public Holiday,
OD = On Duty,
CO = Comp Off,

<br>

H = Holiday in Holiday List when ERP Attendance is empty,
NF = Not Found,
M = Match (green),
rest all mismatch (red).

</div>
"""


# ---------------------------------------------------------------------------
# Status rules of the Attendance Mismatch report for HZL Debari O&M only.
#
# Final sheet code -> matches when ERP Attendance is
#     H    -> Holiday, or blank on a Holiday List date
#     P/H  -> Present on a Holiday List date
#     TU   -> Present
#     LWP  -> On Leave + Leave Without Pay
#     OH   -> On Leave + Special Leave
#     COFF -> On Leave + Compensatory Off
#
# Every On Leave attendance must also have a Leave Application.
# All other codes follow the common rules of the report.
# ---------------------------------------------------------------------------

DEBARI_BRANCH = "HZL Debari O&M"

# Codes shown and matched as a code the report already knows.
DEBARI_CODE_ALIASES = {
    "H": "PH",
    "P/H": "PPH",
    "COFF": "C-OFF",
}

DEBARI_LEAVE_TYPES = {
    "LWP": "leave without pay",
    "OH": "special leave",
}

DEBARI_PRESENT_CODES = ("TU", "GP")
DEBARI_LEAVE_CODES = ("LWP", "OH")


def _debari_text(value):
    """Return a value as stripped text, with None and NaN as ''."""

    if value is None or value != value:
        return ""

    return str(value).strip()


def is_debari_om(branch):
    return _debari_text(branch).lower() == DEBARI_BRANCH.lower()


def get_debari_code(hr_status):
    """Translate a Debari sheet code to the code used by the report."""

    return DEBARI_CODE_ALIASES.get(_debari_text(hr_status).upper(), hr_status)


def get_debari_match(
    matched, hr_status, sys_status, sys_leave_type, leave_application
):
    """
    Apply the Debari rules on top of the report's own result.

    Returns (matched, leave_application_missing).
    """

    code = _debari_text(hr_status).upper()
    status = _debari_text(sys_status).lower()
    leave_type = _debari_text(sys_leave_type).lower()

    if code == "PH" and status == "holiday":
        matched = True

    elif code == "TU":
        matched = status == "present"

    elif code in DEBARI_LEAVE_TYPES:
        matched = status == "on leave" and leave_type == DEBARI_LEAVE_TYPES[code]

    if matched and status == "on leave" and not _debari_text(leave_application):
        return False, True

    return matched, False


def add_debari_totals(columns, data, hr_df):
    """Add each employee's monthly OT and NS days from the cleaned file."""

    for label, fieldname, source in (
        ("Total OT", "total_ot", "Overtime"),
        ("Total NS Days", "total_ns_days", "NS Days"),
    ):

        # Files cleaned before these columns existed do not have them.
        if source not in hr_df.columns:
            continue

        totals = (
            pd.to_numeric(hr_df[source], errors="coerce")
            .groupby(hr_df["Employee"])
            .sum()
        )

        columns.append({
            "label": label,
            "fieldname": fieldname,
            "fieldtype": "Float",
            "width": 115
        })

        for row in data:
            row[fieldname] = float(totals.get(row["employee"], 0))


def get_debari_erp_totals(employees, year, month):
    """
    Return the month's ERP totals as ({employee: OT}, {employee: NS days}).

    OT      -> submitted OverTime Import rows
    NS days -> Present attendances with Night Shift ticked
    """

    month_range = [
        "between",
        [
            f"{year}-{month:02d}-01",
            f"{year}-{month:02d}-{calendar.monthrange(year, month)[1]}",
        ]
    ]

    # An import row may hold only the Attendance Device ID.
    employee_by_device = {
        row.attendance_device_id: row.name
        for row in frappe.get_all(
            "Employee",
            filters={"name": ["in", employees]},
            fields=["name", "attendance_device_id"],
        )
        if row.attendance_device_id
    }

    ot_totals = {}

    for row in frappe.get_all(
        "Overtime Import Item",
        filters={
            "parenttype": "OverTime Import",
            "docstatus": 1,
            "attendance_date": month_range,
        },
        fields=[
            "employee",
            "attendance_device_id_biometricrf_tag_id as device_id",
            "over_time",
        ],
    ):
        employee = row.employee or employee_by_device.get(row.device_id)
        ot_totals[employee] = (
            ot_totals.get(employee, 0) + (row.over_time or 0)
        )

    ns_totals = {}

    for employee in frappe.get_all(
        "Attendance",
        filters={
            "employee": ["in", employees],
            "attendance_date": month_range,
            "status": "Present",
            "custom_night_shift": 1,
            "docstatus": ["!=", 2],
        },
        pluck="employee",
    ):
        ns_totals[employee] = ns_totals.get(employee, 0) + 1

    return ot_totals, ns_totals


def add_debari_erp_totals(data, year, month):
    """Add the ERP totals the JS compares with Total OT and Total NS Days."""

    ot_totals, ns_totals = get_debari_erp_totals(
        [row["employee"] for row in data],
        int(year),
        int(month)
    )

    for row in data:
        row["erp_total_ot"] = round(ot_totals.get(row["employee"], 0), 2)
        row["erp_total_ns_days"] = ns_totals.get(row["employee"], 0)


# ---------------------------------------------------------------------------
# Execute
# ---------------------------------------------------------------------------

def execute(filters=None):

    filters = filters or {}

    company = filters.get("company")
    branch = filters.get("branch")
    month = filters.get("attendance_month")
    year = filters.get("attendance_year")

    # Existing System Attendance Status filter
    status_filter_raw = filters.get("status")

    status_filter = _norm(
        status_filter_raw
    )

    if status_filter in (
        "",
        "all"
    ):
        status_filter = ""

    # ============================================================
    # NEW FILTERS
    # ============================================================

    staff_worker_filter = filters.get(
        "custom_staffworker"
    )

    employee_filter = filters.get(
        "employee"
    )

    # ============================================================
    # Validation
    # ============================================================

    if not company or not month or not year:

        frappe.msgprint(
            "Please set Company, Month and Year filters."
        )

        return (
            get_columns(31),
            [],
            LEGEND_HTML
        )

    month = int(month)
    year = int(year)

    days_in_month = calendar.monthrange(
        year,
        month
    )[1]

    columns = get_columns(
        days_in_month
    )

    # ============================================================
    # Step 1:
    # Latest cleaned Manual Attendance Upload
    # ============================================================

    upload_filters = {
        "company": company,
        "attendance_month": str(month),
        "attendance_year": year,
        "status": "Cleaned",
        "docstatus": 1,
    }

    if branch:
        upload_filters[
            "branch"
        ] = branch

    upload_name = frappe.db.get_value(
        "Manual Attendance Upload",
        upload_filters,
        "name",
        order_by="creation desc"
    )

    if not upload_name:

        frappe.msgprint(
            "No cleaned Manual Attendance Upload found "
            "for these filters. "
            "Please upload & submit one first "
            "for this Company/Branch/Month/Year."
        )

        return (
            columns,
            [],
            LEGEND_HTML
        )

    upload_doc = frappe.get_doc(
        "Manual Attendance Upload",
        upload_name
    )

    if not upload_doc.cleaned_file:

        frappe.msgprint(
            "Selected upload has no cleaned file attached."
        )

        return (
            columns,
            [],
            LEGEND_HTML
        )

    # ============================================================
    # Step 2:
    # Load cleaned HR Excel
    # ============================================================

    file_doc = frappe.get_doc(
        "File",
        {
            "file_url":
                upload_doc.cleaned_file
        }
    )

    local_path = file_doc.get_full_path()

    hr_df = pd.read_excel(
        local_path,
        dtype=object
    )

    # ============================================================
    # Required columns
    # ============================================================

    required_columns = [
        "Employee",
        "Employee Name",
        "Attendance Date",
        "Status"
    ]

    missing_columns = [
        c
        for c in required_columns
        if c not in hr_df.columns
    ]

    if missing_columns:

        frappe.throw(
            "The cleaned file is missing required columns: "
            + ", ".join(missing_columns)
        )

    # ============================================================
    # Check Raw Status column
    # ============================================================

    has_raw_status = (
        "Raw Status" in hr_df.columns
    )

    # ============================================================
    # Remove empty employees
    # ============================================================

    hr_df = hr_df[
        hr_df["Employee"].notna()
        & (
            hr_df["Employee"]
            .astype(str)
            .str.strip()
            != ""
        )
    ]

    # Normalize Employee ID by stripping any surrounding quotes and whitespace
    hr_df["Employee"] = (
        hr_df["Employee"]
        .astype(str)
        .str.strip()
        .str.strip('"')
    )

    if hr_df.empty:

        frappe.msgprint(
            "No resolvable Employee rows found in the cleaned file."
        )

        return (
            columns,
            [],
            LEGEND_HTML
        )

    # ============================================================
    # Normalize Attendance Date
    # ============================================================

    hr_df["Attendance Date"] = (
        pd.to_datetime(
            hr_df["Attendance Date"],
            errors="coerce"
        )
        .dt
        .strftime("%Y-%m-%d")
    )

    hr_df = hr_df[
        hr_df["Attendance Date"].notna()
    ]

    if hr_df.empty:

        frappe.msgprint(
            "No valid Attendance Date found in the cleaned file."
        )

        return (
            columns,
            [],
            LEGEND_HTML
        )

    # ============================================================
    # EMPLOYEE MASTER -> STAFF / WORKER MAPPING
    # ============================================================

    hr_employee_codes = (
        hr_df["Employee"]
        .dropna()
        .astype(str)
        .str.strip()
        .unique()
        .tolist()
    )

    employee_meta = frappe.get_meta("Employee")
    staff_worker_fieldname = "custom_staffworker"

    if not employee_meta.has_field(staff_worker_fieldname):

        staff_worker_fieldname = None

        for df in employee_meta.fields:

            if _norm(df.label) in (
                "staff/worker",
                "staff / worker",
                "staff-worker",
                "staff worker"
            ):

                staff_worker_fieldname = df.fieldname
                break

    employee_staffworker_map = {}
    employee_master_found = set()
    employee_master_details = {}

    batch_size = 500

    if staff_worker_fieldname:

        for start in range(
            0,
            len(hr_employee_codes),
            batch_size
        ):

            batch_codes = hr_employee_codes[
                start:start + batch_size
            ]

            expanded_batch_codes = set()
            for c in batch_codes:
                clean_c = str(c).strip().strip('"')
                if clean_c:
                    expanded_batch_codes.add(clean_c)
                    expanded_batch_codes.add(f'"{clean_c}"')

            employee_rows = frappe.get_all(
                "Employee",
                filters={
                    "name": [
                        "in",
                        list(expanded_batch_codes)
                    ]
                },
                fields=[
                    "name",
                    "employee_name",
                    "company",
                    "branch",
                    staff_worker_fieldname
                ]
            )

            for employee_row in employee_rows:

                employee_code = str(
                    employee_row.get("name") or ""
                ).strip()

                if not employee_code:
                    continue

                clean_employee_code = employee_code.strip('"')

                employee_master_found.add(
                    employee_code
                )
                employee_master_found.add(
                    clean_employee_code
                )

                raw_staff_worker = employee_row.get(
                    staff_worker_fieldname
                )

                raw_staff_worker = str(
                    raw_staff_worker or ""
                ).strip()

                sw_norm = _norm(
                    raw_staff_worker
                )

                if sw_norm in (
                    "staff",
                    "staff-ot",
                    "staff ot",
                    "staff / staff-ot",
                    "staff/staff-ot"
                ):

                    staff_worker_value = "Staff"

                elif sw_norm == "worker":

                    staff_worker_value = "Worker"

                elif sw_norm:

                    staff_worker_value = raw_staff_worker

                else:

                    staff_worker_value = "Not Mapped"

                employee_staffworker_map[
                    employee_code
                ] = staff_worker_value
                employee_staffworker_map[
                    clean_employee_code
                ] = staff_worker_value

                details_obj = {
                    "employee_name": str(
                        employee_row.get(
                            "employee_name"
                        ) or ""
                    ).strip(),

                    "company": str(
                        employee_row.get(
                            "company"
                        ) or ""
                    ).strip(),

                    "branch": str(
                        employee_row.get(
                            "branch"
                        ) or ""
                    ).strip(),

                    "staff_worker":
                        staff_worker_value,
                }
                employee_master_details[
                    employee_code
                ] = details_obj
                employee_master_details[
                    clean_employee_code
                ] = details_obj

    def get_staff_worker(employee_code):

        code = str(
            employee_code or ""
        ).strip().strip('"')

        if not code:
            return "Not Mapped"

        if code not in employee_master_found:
            return "Not Mapped"

        return employee_staffworker_map.get(
            code
        ) or "Not Mapped"

    # Add the new report column for EVERY Excel row.
    hr_df["Staff/Worker"] = hr_df[
        "Employee"
    ].apply(
        get_staff_worker
    )

    # ============================================================
    # DEBUG: STAFF / WORKER MAPPING
    # ============================================================

    staff_worker_norm = (
        hr_df["Staff/Worker"]
        .astype(str)
        .str.strip()
        .str.lower()
    )

    sample_mapping = []

    for code in hr_employee_codes[:20]:

        details = employee_master_details.get(
            code,
            {}
        )

        sample_mapping.append({
            "excel_employee_code": code,

            "employee_master_code":
                code
                if code in employee_master_found
                else None,

            "employee_master_name":
                details.get(
                    "employee_name",
                    ""
                ),

            "staff_worker":
                details.get(
                    "staff_worker",
                    "Not Mapped"
                ),

            "employee_branch":
                details.get(
                    "branch",
                    ""
                ),
        })

    frappe.log_error(
        message=(
            f"Company: {company}\n"
            f"Branch: {branch}\n"
            f"Staff/Worker fieldname: {staff_worker_fieldname}\n"
            f"Unique HR Employee Codes: {len(hr_employee_codes)}\n"
            f"Employee Master Matches: {len(employee_master_found)}\n"
            f"Staff Rows: {(staff_worker_norm == 'staff').sum()}\n"
            f"Worker Rows: {(staff_worker_norm == 'worker').sum()}\n"
            f"Not Mapped Rows: {(staff_worker_norm == 'not mapped').sum()}\n"
            f"Other Values: "
            f"{len(hr_df) - ((staff_worker_norm == 'staff').sum() + (staff_worker_norm == 'worker').sum() + (staff_worker_norm == 'not mapped').sum())}\n\n"
            f"Sample Mapping:\n{sample_mapping}"
        ),
        title="ATTENDANCE MISMATCH - STAFF WORKER MAPPING"
    )

    # ============================================================
    # FILTER 1: Employee
    # ============================================================

    if employee_filter:

        employee_filter_value = (
            str(employee_filter)
            .strip()
        )

        hr_df = hr_df[
            hr_df["Employee"]
            .astype(str)
            .str.strip()
            ==
            employee_filter_value
        ]

    # ============================================================
    # FILTER 2: Staff / Worker
    # ============================================================

    if staff_worker_filter:

        selected_sw = (
            str(staff_worker_filter)
            .strip()
            .lower()
        )

        if selected_sw in (
            "staff",
            "staff-ot",
            "staff ot",
            "staff / staff-ot",
            "staff/staff-ot"
        ):

            selected_sw = "staff"

        elif selected_sw == "worker":

            selected_sw = "worker"

        hr_df = hr_df[
            hr_df["Staff/Worker"]
            .astype(str)
            .str.strip()
            .str.lower()
            ==
            selected_sw
        ]

    # ============================================================
    # If Employee / Staff-Worker filter gives no result
    # ============================================================

    if hr_df.empty:

        frappe.msgprint(
            "No attendance records found for the selected "
            "Employee / Staff/Worker filter."
        )

        return (
            columns,
            [],
            LEGEND_HTML
        )
    # FILTER 3: BRANCH
    # ============================================================
    if branch:
        selected_branch = str(branch).strip()
        hr_df["_employee_branch"] = (
            hr_df["Employee"]
            .astype(str)
            .str.strip()
            .str.strip('"')
            .map(
                lambda emp: (
                    employee_master_details.get(emp, {})
                    .get("branch", "")
                )
            )
        )
        hr_df = hr_df[
            hr_df["_employee_branch"]
            .astype(str)
            .str.strip()
            == selected_branch
        ]

    # ============================================================
    # Existing date range logic
    # ============================================================

    date_from = hr_df[
        "Attendance Date"
    ].min()

    date_to = hr_df[
        "Attendance Date"
    ].max()

    employee_list = (
        hr_df["Employee"]
        .dropna()
        .astype(str)
        .str.strip()
        .str.strip('"')
        .unique()
        .tolist()
    )

    expanded_employee_list = set()
    for emp in employee_list:
        clean_emp = str(emp).strip().strip('"')
        if clean_emp:
            expanded_employee_list.add(clean_emp)
            expanded_employee_list.add(f'"{clean_emp}"')

    # ============================================================
    # Step 3:
    # System Attendance
    # ============================================================

    system_records = frappe.get_all(
        "Attendance",
        filters={

            "employee": [
                "in",
                list(expanded_employee_list)
            ],

            "attendance_date": [
                "between",
                [
                    date_from,
                    date_to
                ]
            ],

            "docstatus": [
                "!=",
                2
            ],
        },

        fields=[
            "employee",
            "attendance_date",
            "leave_application",
            "status",
            "leave_type"
        ],
    )

    if system_records:

        system_df = pd.DataFrame(
            [
                dict(r)
                for r in system_records
            ]
        )

    else:

        system_df = pd.DataFrame(
            columns=[
                "employee",
                "attendance_date",
                "status",
                "leave_type"
            ]
        )

    if not system_df.empty:

        system_df["employee"] = (
            system_df["employee"]
            .astype(str)
            .str.strip()
            .str.strip('"')
        )

        system_df["attendance_date"] = (
            pd.to_datetime(
                system_df["attendance_date"],
                errors="coerce"
            )
            .dt
            .strftime("%Y-%m-%d")
        )

    # ============================================================
    # Step 3b:
    # HOLIDAY LIST
    #
    # IMPORTANT NH FIX
    #
    # Existing logic:
    #   Tata Steel Jamshedpur 2026
    #
    # Actual Holiday List:
    #   Jamshedpur 2026
    #
    # So exact branch-name matching cannot be used alone.
    #
    # We first try the old exact matching logic.
    # If not found, we search Holiday Lists for the same year
    # and match the location words from the Branch.
    #
    # Nothing else in attendance logic is changed.
    # ============================================================

    holiday_list_name = None
    holiday_list_candidates = []

    if branch:

        branch_value = str(
            branch
        ).strip()

        branch_norm = _norm(
            branch_value
        )

        # --------------------------------------------------------
        # 1. Existing exact Holiday List name logic
        # --------------------------------------------------------

        exact_holiday_list_name = (
            f"{branch_value} {year}"
        )

        if frappe.db.exists(
            "Holiday List",
            exact_holiday_list_name
        ):

            holiday_list_name = (
                exact_holiday_list_name
            )

        # --------------------------------------------------------
        # 2. Existing LIKE logic
        # --------------------------------------------------------

        if not holiday_list_name:

            holiday_list_name = frappe.db.get_value(
                "Holiday List",
                {
                    "name": [
                        "like",
                        f"%{branch_value}%{year}%"
                    ]
                },
                "name"
            )

        # --------------------------------------------------------
        # 3. NEW NH FALLBACK
        #
        # Branch:
        # Tata Steel Jamshedpur
        #
        # Candidate:
        # Jamshedpur 2026
        #
        # Match using meaningful branch words.
        # --------------------------------------------------------

        if not holiday_list_name:

            holiday_list_candidates = frappe.get_all(
                "Holiday List",
                filters={
                    "from_date": [
                        "<=",
                        f"{year}-12-31"
                    ],
                    "to_date": [
                        ">=",
                        f"{year}-01-01"
                    ],
                },
                fields=[
                    "name",
                    "from_date",
                    "to_date"
                ],
                order_by="name asc"
            )

            # ----------------------------------------------------
            # Prepare branch words
            # ----------------------------------------------------

            branch_words = [
                word
                for word in branch_norm.replace(
                    "-", " "
                ).replace(
                    "/", " "
                ).split()
                if word
            ]

            # Generic words which should not be used as location
            # matching keys.
            ignored_branch_words = {
                "tata",
                "steel",
                "vaaman",
                "engineers",
                "india",
                "limited",
                "ltd",
                "site",
                "branch",
                "plant",
                "unit",
                "office",
                "factory",
                "the"
            }

            meaningful_branch_words = [
                word
                for word in branch_words
                if word not in ignored_branch_words
                and len(word) >= 3
            ]

            best_candidate = None
            best_score = 0

            # ----------------------------------------------------
            # Score Holiday Lists
            # ----------------------------------------------------

            for candidate in holiday_list_candidates:

                candidate_name = str(
                    candidate.get("name") or ""
                ).strip()

                candidate_norm = _norm(
                    candidate_name
                )

                # Year must be present in the Holiday List name
                if str(year) not in candidate_norm:
                    continue

                score = 0

                # Exact meaningful branch-word match
                for word in meaningful_branch_words:

                    if word in candidate_norm:
                        score += 10

                # Direct branch-name partial match
                if branch_norm and branch_norm in candidate_norm:
                    score += 50

                # Exact location style:
                # "Jamshedpur 2026"
                #
                # If the last meaningful branch word appears in
                # Holiday List name, give it additional weight.
                if meaningful_branch_words:

                    last_location_word = (
                        meaningful_branch_words[-1]
                    )

                    if last_location_word in candidate_norm:
                        score += 20

                if score > best_score:

                    best_score = score
                    best_candidate = candidate_name

            if best_candidate and best_score > 0:

                holiday_list_name = (
                    best_candidate
                )

    # ============================================================
    # HOLIDAY LIST DEBUG
    # ============================================================

    frappe.log_error(
        message=(
            f"Company: {company}\n"
            f"Branch: {branch}\n"
            f"Year: {year}\n"
            f"Selected Holiday List: "
            f"{holiday_list_name}\n"
            f"Holiday List Candidates: "
            f"{[x.get('name') for x in holiday_list_candidates]}\n"
            f"Holiday Count: 0\n"
            f"Holiday Dates: []"
        ),
        title="SITE HOLIDAY LIST DEBUG - SELECTION"
    )

    # ============================================================
    # Holiday dates
    # ============================================================

    site_holiday_dates = set()

    holiday_rows = []

    if holiday_list_name:

        holiday_rows = frappe.get_all(
            "Holiday",
            filters={
                "parent": holiday_list_name,
                "parenttype": "Holiday List",
            },
            fields=[
                "holiday_date",
                "description",
            ],
        )

        for holiday_row in holiday_rows:

            holiday_date = (
                holiday_row.get(
                    "holiday_date"
                )
            )

            if not holiday_date:
                continue

            try:

                normalized_date = pd.to_datetime(
                    holiday_date,
                    errors="coerce"
                )

                if pd.notna(
                    normalized_date
                ):

                    site_holiday_dates.add(
                        normalized_date.strftime(
                            "%Y-%m-%d"
                        )
                    )

            except Exception:
                continue

    # ============================================================
    # HOLIDAY LIST DEBUG
    # ============================================================

    frappe.log_error(
        message=(
            f"Company: {company}\n"
            f"Branch: {branch}\n"
            f"Year: {year}\n"
            f"Selected Holiday List: "
            f"{holiday_list_name}\n"
            f"Holiday Count: "
            f"{len(site_holiday_dates)}\n"
            f"Holiday Dates: "
            f"{sorted(site_holiday_dates)}\n"
            f"15 July 2026 Present: "
            f"{'2026-07-15' in site_holiday_dates}\n"
            f"16 July 2026 Present: "
            f"{'2026-07-16' in site_holiday_dates}"
        ),
        title="SITE HOLIDAY LIST DEBUG"
    )

    # ============================================================
    # Step 4:
    # Merge HR vs System
    # ============================================================

    merged = hr_df.merge(
        system_df,
        how="left",
        left_on=[
            "Employee",
            "Attendance Date"
        ],
        right_on=[
            "employee",
            "attendance_date"
        ]
    )

    # ============================================================
    # DEBUG COUNTER
    # AB + ERP BLANK + HOLIDAY = M
    # ============================================================

    absent_holiday_match_count = 0
    absent_holiday_match_details = []

    # ============================================================
    # NH DEBUG COUNTER
    # ============================================================

    nh_holiday_match_count = 0
    nh_holiday_match_details = []

    nh_holiday_mismatch_count = 0
    nh_holiday_mismatch_details = []

    # ============================================================
    # Step 5:
    # Build mismatch grid
    # ============================================================

    # HZL Debari O&M has its own status rules (see get_debari_match)
    is_debari = is_debari_om(upload_doc.branch)

    grid = {}

    for _, row in merged.iterrows():

        raw_hr_status = (
            row.get("Raw Status")
            if has_raw_status
            else None
        )

        if (
            raw_hr_status is not None
            and str(raw_hr_status).strip()
            and str(raw_hr_status).strip().lower()
            != "nan"
        ):

            hr_status = raw_hr_status

        else:

            hr_status = row.get(
                "Status"
            )

        if is_debari:
            hr_status = get_debari_code(hr_status)

        sys_status = row.get(
            "status"
        )

        sys_leave_type = row.get(
            "leave_type"
        )

        emp_code = str(
            row.get("Employee") or ""
        ).strip().strip('"')

        gp_no = row.get(
            "GP NO"
        )

        emp_name = row.get(
            "Employee Name"
        )

        att_date = row.get(
            "Attendance Date"
        )

        sys_norm = _norm(
            sys_status
        )

        system_record_missing = (
            sys_norm == ""
        )

        # ========================================================
        # Holiday check
        # ========================================================

        att_date_norm = pd.to_datetime(
            att_date,
            errors="coerce"
        )

        if pd.isna(
            att_date_norm
        ):

            is_holiday_date = False
            normalized_attendance_date = ""

        else:

            normalized_attendance_date = (
                att_date_norm
                .strftime("%Y-%m-%d")
            )

            is_holiday_date = (
                normalized_attendance_date
                in site_holiday_dates
            )

        # ========================================================
        # MATCH
        # ========================================================

        matched = is_match(
            hr_status,
            sys_status,
            sys_leave_type,
            is_holiday_date,
            system_record_missing
        )

        leave_application_missing = False

        if is_debari:
            matched, leave_application_missing = get_debari_match(
                matched,
                hr_status,
                sys_status,
                sys_leave_type,
                row.get("leave_application")
            )

        # ========================================================
        # DEBUG:
        # AB + ERP Blank + Holiday = M
        # ========================================================

        hr_norm_for_debug = _norm(
            hr_status
        )

        if (
            matched
            and hr_norm_for_debug in (
                "ab",
                "a",
                "absent"
            )
            and system_record_missing
            and is_holiday_date
        ):

            absent_holiday_match_count += 1

            absent_holiday_match_details.append({
                "employee": str(emp_code or ""),
                "employee_name": str(emp_name or ""),
                "date": str(att_date or ""),
                "final_status": str(hr_status or ""),
                "erp_status": "BLANK",
                "result": "M"
            })

        # ========================================================
        # NEW NH DEBUG
        # ========================================================

        if hr_norm_for_debug in (
            "nh",
            "national holiday"
        ):

            if matched and is_holiday_date:

                nh_holiday_match_count += 1

                nh_holiday_match_details.append({
                    "employee": str(emp_code or ""),
                    "employee_name": str(emp_name or ""),
                    "attendance_date": str(att_date or ""),
                    "normalized_date": normalized_attendance_date,
                    "final_sheet_status": str(hr_status or ""),
                    "selected_holiday_list": str(
                        holiday_list_name or ""
                    ),
                    "is_holiday_date": is_holiday_date,
                    "erp_status": str(
                        sys_status or ""
                    ),
                    "erp_leave_type": str(
                        sys_leave_type or ""
                    ),
                    "system_record_missing":
                        system_record_missing,
                    "matched": matched,
                    "result": "M"
                })

            else:

                nh_holiday_mismatch_count += 1

                nh_holiday_mismatch_details.append({
                    "employee": str(emp_code or ""),
                    "employee_name": str(emp_name or ""),
                    "attendance_date": str(att_date or ""),
                    "normalized_date": normalized_attendance_date,
                    "final_sheet_status": str(hr_status or ""),
                    "selected_holiday_list": str(
                        holiday_list_name or ""
                    ),
                    "is_holiday_date": is_holiday_date,
                    "erp_status": str(
                        sys_status or ""
                    ),
                    "erp_leave_type": str(
                        sys_leave_type or ""
                    ),
                    "system_record_missing":
                        system_record_missing,
                    "matched": matched,
                    "result": "MISMATCH"
                })

        # ========================================================
        # Status filter
        # ========================================================

        if status_filter:

            if matched:
                continue

            if status_filter == "holiday":

                hr_filter_norm = _norm(
                    hr_status
                )

                if hr_filter_norm not in (
                    "ph",
                    "public holiday",
                    "holiday",
                    "nh",
                    "national holiday"
                ):
                    continue

                if is_holiday_date:
                    continue

            elif status_filter == "nf":

                if not system_record_missing:
                    continue

            else:

                if system_record_missing:
                    continue

                if sys_norm != status_filter:
                    continue

        # ========================================================
        # BUILD CELL
        # ========================================================

        if matched:

            cell_remark = "M"

        else:

            hr_norm = _norm(
                hr_status
            )

            # ----------------------------------------------------
            # PH / NH MISMATCH
            # ----------------------------------------------------

            if hr_norm in (
                "ph",
                "public holiday",
                "holiday",
                "nh",
                "national holiday",
            ):

                holiday_prefix = (
                    "NH"
                    if hr_norm in ("nh", "national holiday")
                    else "PH"
                )
                if system_record_missing:
                    if is_holiday_date:
                        cell_remark = f"{holiday_prefix}|H"
                    else:
                        cell_remark = f"{holiday_prefix}|NF"
                else:
                    cell_remark = (
                        f"{holiday_prefix}|"
                        f"{short_status(sys_status)}"
                    )

            # ----------------------------------------------------
            # PPH / PHP MISMATCH
            # ----------------------------------------------------

            elif hr_norm in (
                "pph",
                "php",
                "present on public holiday",
                "present on holiday"
            ):

                pph_prefix = (
                    "PHP"
                    if hr_norm == "php"
                    else "PPH"
                )

                if system_record_missing:

                    if is_holiday_date:
                        cell_remark = f"{pph_prefix}|H"
                    else:
                        cell_remark = f"{pph_prefix}|NF"

                else:

                    cell_remark = (
                        f"{pph_prefix}|"
                        f"{short_status(sys_status)}"
                    )

            # ----------------------------------------------------
            # GP MISMATCH
            # ----------------------------------------------------

            elif hr_norm in (
                "gp",
                "gate pass",
                "gatepass"
            ):

                if system_record_missing:

                    cell_remark = "GP|NF"

                else:

                    cell_remark = (
                        f"GP|"
                        f"{short_status(sys_status)}"
                    )

            # ----------------------------------------------------
            # NORMAL MISMATCH
            # ----------------------------------------------------

            elif system_record_missing:

                # ------------------------------------------------
                # ABSENT
                # ------------------------------------------------
                # NEW LOGIC:
                #
                # Final Sheet = AB
                # ERP Attendance = Blank
                # Holiday List = Yes
                #
                # Result = M
                #
                # This case is already handled by is_match().
                # ------------------------------------------------

                if hr_norm in (
                    "ab",
                    "a",
                    "absent"
                ):

                    if is_holiday_date:

                        # This should normally not be reached
                        # because is_match() returns True above.
                        cell_remark = "M"

                    else:

                        cell_remark = "AB|NF"

                elif is_holiday_date:

                    cell_remark = (
                        f"{short_status(hr_status)}|H"
                    )

                else:

                    cell_remark = (
                        f"{short_status(hr_status)}|NF"
                    )

            else:

                # ERP Attendance exists.
                # Existing matching/mismatch logic remains unchanged.

                cell_remark = (
                    f"{short_status(hr_status)}|"
                    f"{short_status(sys_status)}"
                )

        if leave_application_missing:
            cell_remark = f"{short_status(hr_status)}|L"

        # ========================================================
        # Day number
        # ========================================================

        try:

            day_no = int(
                str(att_date).split("-")[2]
            )

        except Exception:
            continue

        key = emp_code

        if key not in grid:

            grid[key] = {
                "gp_no": gp_no,
                "employee": emp_code,
                "employee_name": emp_name,
                "staff_worker": get_staff_worker(emp_code),
                "days": {},
            }

        grid[key]["days"][
            day_no
        ] = cell_remark

    # ============================================================
    # DEBUG:
    # AB + ERP BLANK + HOLIDAY MATCH SUMMARY
    # ============================================================

    frappe.log_error(
        message=(
            f"Company: {company}\n"
            f"Branch: {branch}\n"
            f"Month: {month}\n"
            f"Year: {year}\n\n"
            f"AB + ERP BLANK + HOLIDAY = M Count: "
            f"{absent_holiday_match_count}\n\n"
            f"Details:\n"
            f"{absent_holiday_match_details}"
        ),
        title="ABSENT HOLIDAY MATCH DEBUG"
    )

    # ============================================================
    # DEBUG:
    # NH + HOLIDAY LIST = M SUMMARY
    # ============================================================

    frappe.log_error(
        message=(
            f"Company: {company}\n"
            f"Branch: {branch}\n"
            f"Month: {month}\n"
            f"Year: {year}\n"
            f"Selected Holiday List: "
            f"{holiday_list_name}\n\n"
            f"NH + Holiday List = M Count: "
            f"{nh_holiday_match_count}\n\n"
            f"NH Holiday Match Details:\n"
            f"{nh_holiday_match_details}\n\n"
            f"NH Holiday Mismatch Count: "
            f"{nh_holiday_mismatch_count}\n\n"
            f"NH Holiday Mismatch Details:\n"
            f"{nh_holiday_mismatch_details}"
        ),
        title="NH HOLIDAY MATCH DEBUG"
    )

    # ============================================================
    # Step 6:
    # Flatten report
    # ============================================================

    data = []

    for emp_code, info in grid.items():

        total_absent = 0
        total_present = 0
        total_half_day = 0
        total_weekly_off = 0
        total_leave = 0
        total_wfh = 0
        total_holiday = 0
        total_nf = 0
        total_overall_count = 0

        # def count_mismatch_cell(cell_value):

        #     nonlocal total_overall_count
        #     nonlocal total_absent
        #     nonlocal total_present
        #     nonlocal total_half_day
        #     nonlocal total_weekly_off
        #     nonlocal total_leave
        #     nonlocal total_wfh
        #     nonlocal total_holiday
        #     nonlocal total_nf

        #     cell = str(
        #         cell_value or ""
        #     ).strip().upper()

        #     if not cell or cell == "M":
        #         return

        #     total_overall_count += 1

        #     # PH / NH mismatch
        #     if cell in (
        #         "PH|H",
        #         "NH|H",
        #         "AB|H",
        #         "A|H",
        #         "P|H",
        #         "HD|H",
        #         "L|H",
        #         "WO|H",
        #         "WOP|H",
        #         "OD|H",
        #         "CO|H",
        #         "CL|H",
        #         "SL|H",
        #         "FL|H",
        #         "PL|H"
        #     ):

        #         total_holiday += 1
        #         return

        #     if "|" not in cell:
        #         return

        #     system_short = cell.split(
        #         "|",
        #         1
        #     )[1].strip()

        #     # ----------------------------------------------------
        #     # ABSENT
        #     # AB is now supported
        #     # ----------------------------------------------------

        #     if system_short in (
        #         "A",
        #         "AB"
        #     ):

        #         total_absent += 1

        #     elif system_short == "P":

        #         total_present += 1

        #     elif system_short == "HD":

        #         total_half_day += 1

        #     elif system_short in (
        #         "WO",
        #         "WOP"
        #     ):

        #         total_weekly_off += 1

        #     elif system_short == "L":

        #         total_leave += 1

        #     elif system_short == "WFH":

        #         total_wfh += 1

        #     elif system_short == "NF":

        #         total_nf += 1

        def count_mismatch_cell(cell_value):
    
                nonlocal total_overall_count
                nonlocal total_absent
                nonlocal total_present
                nonlocal total_half_day
                nonlocal total_weekly_off
                nonlocal total_leave
                nonlocal total_wfh
                nonlocal total_holiday
                nonlocal total_nf
    
                cell = str(cell_value or "").strip().upper()
    
                # Match ya empty ho toh count nahi karna
                if not cell or cell == "M":
                    return
    
                total_overall_count += 1
    
                if "|" not in cell:
                    return
    
                # Pipe ke LEFT side se Manual Attendance status nikaalein
                manual_short = cell.split("|", 1)[0].strip()
    
                # ----------------------------------------------------
                # 1. TOTAL ABSENT (Manual mein AB/A tha par mismatch hua)
                # ----------------------------------------------------
                if manual_short in ("A", "AB", "ABSENT"):
                    total_absent += 1
    
                # ----------------------------------------------------
                # 2. TOTAL PRESENT (Manual mein P/OD/PPH/PHP tha par mismatch hua)
                # ----------------------------------------------------
                elif manual_short in ("P", "PR", "PRESENT", "OD", "PPH", "PHP"):
                    total_present += 1
    
                # ----------------------------------------------------
                # 3. TOTAL HALF DAY
                # ----------------------------------------------------
                elif manual_short in ("HD", "HLF", "HALF DAY"):
                    total_half_day += 0.5
    
                # ----------------------------------------------------
                # 4. TOTAL WEEKLY OFF
                # ----------------------------------------------------
                elif manual_short in ("WO", "W/O", "WOP", "W/OP", "R", "WEEKLY OFF"):
                    total_weekly_off += 1
    
                # ----------------------------------------------------
                # 5. TOTAL LEAVE (Leave aur Jamshedpur leave codes: CL, SL, PL, FL, CO)
                # ----------------------------------------------------
                elif manual_short in ("L", "LEAVE", "CL", "SL", "FL", "PL", "CO", "C-OFF" , "ML", "EL"):
                    total_leave += 1
    
                # ----------------------------------------------------
                # 6. TOTAL WFH
                # ----------------------------------------------------
                elif manual_short in ("WFH", "WORK FROM HOME"):
                    total_wfh += 1
    
                # ----------------------------------------------------
                # 7. TOTAL HOLIDAY (PH / NH)
                # ----------------------------------------------------
                elif manual_short in ("PH", "NH", "HOLIDAY"):
                    total_holiday += 1
    
                # ----------------------------------------------------
                # 8. TOTAL NF (Agar Manual mein hi NF mark ho)
                # ----------------------------------------------------
                elif manual_short == "NF":
                    total_nf += 1

                # ----------------------------------------------------
                # 9. HZL Debari O&M codes
                # ----------------------------------------------------
                elif is_debari and manual_short in DEBARI_PRESENT_CODES:
                    total_present += 1

                elif is_debari and manual_short in DEBARI_LEAVE_CODES:
                    total_leave += 1




        for day in range(
            1,
            days_in_month + 1
        ):

            cell_value = info["days"].get(
                day,
                ""
            )

            count_mismatch_cell(
                cell_value
            )

        row_data = {

            "gp_no":
                info["gp_no"],

            "employee":
                info["employee"],

            "employee_name":
                info["employee_name"],

            "staff_worker":
                info["staff_worker"],

            "total_absent":
                total_absent,

            "total_present":
                total_present,

            "total_half_day":
                total_half_day,

            "total_weekly_off":
                total_weekly_off,

            "total_leave":
                total_leave,

            "total_wfh":
                total_wfh,

            "total_holiday":
                total_holiday,

            "total_nf":
                total_nf,

            "total_overall_count":
                total_overall_count,
        }

        for day in range(
            1,
            days_in_month + 1
        ):

            row_data[
                f"day_{day}"
            ] = info["days"].get(
                day,
                ""
            )

        data.append(
            row_data
        )

    # ============================================================
    # Sort
    # ============================================================

    data.sort(
        key=lambda r: (
            r.get("employee") or ""
        )
    )

    if is_debari:

        # Make room for remarks such as C-OFF|L-NOAPP
        for column in columns:
            if column["fieldname"].startswith("day_"):
                column["width"] = 120

        add_debari_totals(columns, data, hr_df)

        if data:
            add_debari_erp_totals(data, year, month)

    return (
        columns,
        data,
        LEGEND_HTML
    )


# ---------------------------------------------------------------------------
# Short Status
# ---------------------------------------------------------------------------

def short_status(status):

    if not status:
        return "-"

    try:

        if pd.isna(status):
            return "-"

    except Exception:
        pass

    s = str(
        status
    ).strip().lower()

    mapping = {

        # Normal
        "present": "P",

        # --------------------------------------------------------
        # ABSENT
        # Keep AB as AB in Final Sheet output
        # --------------------------------------------------------
        "absent": "AB",
        "a": "AB",
        "ab": "AB",

        "half day": "HD",
        "on leave": "L",
        "leave": "L",
        "work from home": "WFH",
        "weekly off": "WO",
        "w/o": "WO",
        "weekly off paid": "WOP",
        "w/op": "WOP",

        # Jamshedpur final-sheet codes
        "r": "R",
        "c-off": "C-OFF",
        "c off": "C-OFF",
        "cl": "CL",
        "sl": "SL",
        "fl": "FL",
        "pl": "PL",
        "nh": "NH",
        "national holiday": "NH",

        # Public Holiday
        "ph": "PH",
        "public holiday": "PH",
        "holiday": "PH",

        # Present on Public Holiday
        "pph": "PPH",
        "php": "PHP",
        "present on public holiday": "PPH",
        "present on holiday": "PPH",

        # Other
        "on duty": "OD",
        "comp off": "CO",
    }

    return mapping.get(
        s,
        str(status).strip()[:3].upper()
    )


# ---------------------------------------------------------------------------
# Columns
# ---------------------------------------------------------------------------

def get_columns(
    days_in_month=31
):

    columns = [

        {
            "label": "GP No",
            "fieldname": "gp_no",
            "fieldtype": "Data",
            "width": 110
        },

        {
            "label": "Employee Code",
            "fieldname": "employee",
            "fieldtype": "Link",
            "options": "Employee",
            "width": 110
        },

        {
            "label": "Employee Name",
            "fieldname": "employee_name",
            "fieldtype": "Data",
            "width": 160
        },

        {
            "label": "Staff/Worker",
            "fieldname": "staff_worker",
            "fieldtype": "Data",
            "width": 110
        },

    ]

    # ============================================================
    # DATE COLUMNS
    # ============================================================

    for day in range(
        1,
        days_in_month + 1
    ):

        columns.append({

            "label": str(day),

            "fieldname":
                f"day_{day}",

            "fieldtype": "Data",

            "width": 60
        })

    # ============================================================
    # TOTAL COLUMNS
    # ============================================================

    columns.extend([

        {
            "label": "Total Absent",
            "fieldname": "total_absent",
            "fieldtype": "Int",
            "width": 105
        },

        {
            "label": "Total Present",
            "fieldname": "total_present",
            "fieldtype": "Int",
            "width": 105
        },

        {
            "label": "Total Half Day",
            "fieldname": "total_half_day",
            "fieldtype": "Float",
            "width": 110
        },

        {
            "label": "Total Weekly Off",
            "fieldname": "total_weekly_off",
            "fieldtype": "Int",
            "width": 115
        },

        {
            "label": "Total Leave",
            "fieldname": "total_leave",
            "fieldtype": "Int",
            "width": 105
        },

        {
            "label": "Total WFH",
            "fieldname": "total_wfh",
            "fieldtype": "Int",
            "width": 95
        },

        {
            "label": "Total Holiday",
            "fieldname": "total_holiday",
            "fieldtype": "Int",
            "width": 110
        },

        {
            "label": "Total NF",
            "fieldname": "total_nf",
            "fieldtype": "Int",
            "width": 90
        },

        {
            "label": "Total Overall Count",
            "fieldname": "total_overall_count",
            "fieldtype": "Int",
            "width": 125
        },

    ])

    return columns
    
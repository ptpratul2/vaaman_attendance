# # bulk_update_attendance_device_id.py
# """
# ONE-TIME utility (run from `bench console`) to re-populate
# Employee.attendance_device_id for Tata Angul employees, using the
# "Total" sheet of the Final Attendance Sheet (which has clean, deduplicated
# GP NO + NAME pairs for the whole site).

# SAFETY:
# - Only UPDATES the attendance_device_id field. Nothing else is touched.
# - Employees whose NAME is ambiguous (same name appears for 2+ different
#   GP NOs in the source sheet) are SKIPPED and listed separately for
#   manual review — they are never auto-matched.
# - Employees whose NAME does not match any Employee record are also
#   listed separately (could be new joiners not yet in ERPNext, or a
#   spelling mismatch).
# - Dry-run by default: prints what WOULD happen. Pass apply=True to
#   actually write changes.

# USAGE (from bench console):
#     from hr_reports.utils.bulk_update_attendance_device_id import run
#     run(
#         excel_path="/home/jainik/frappe-bench/sites/jainik.localhost/private/files/7_Final_Attendance_Sheet_July-2026.xlsx",
#         sheet_name="Total",
#         branch="Tata Angul",
#         apply=False,   # first run with False to preview, then True to apply
#     )
# """

# import frappe
# import pandas as pd


# def run(excel_path: str, sheet_name: str = "Total", branch: str = None, apply: bool = False):
#     df = pd.read_excel(excel_path, sheet_name=sheet_name, header=0, dtype=object)
#     df.columns = [str(c).strip() for c in df.columns]

#     if "GP NO" not in df.columns or "NAME" not in df.columns:
#         frappe.throw(f"Expected 'GP NO' and 'NAME' columns, found: {df.columns.tolist()}")

#     sub = df[["GP NO", "NAME"]].dropna(subset=["GP NO", "NAME"]).copy()
#     sub["GP NO"] = sub["GP NO"].astype(str).str.strip()
#     sub["NAME_clean"] = sub["NAME"].astype(str).str.strip().str.upper()

#     # ------------------------------------------------------------
#     # Step 1: Identify ambiguous names in the SOURCE sheet (skip these)
#     # ------------------------------------------------------------
#     name_counts = sub["NAME_clean"].value_counts()
#     ambiguous_names = set(name_counts[name_counts > 1].index)

#     clean_rows = sub[~sub["NAME_clean"].isin(ambiguous_names)]
#     skipped_ambiguous = sub[sub["NAME_clean"].isin(ambiguous_names)]

#     print(f"Total rows in sheet: {len(sub)}")
#     print(f"Ambiguous (duplicate name) rows skipped: {len(skipped_ambiguous)}")
#     print(f"Rows eligible for matching: {len(clean_rows)}")
#     print()

#     # ------------------------------------------------------------
#     # Step 2: Match each eligible row to an Employee by name (+ branch)
#     # ------------------------------------------------------------
#     emp_filters = {}
#     if branch:
#         emp_filters["branch"] = branch

#     matched = []
#     not_found = []
#     already_set = []
#     emp_name_ambiguous = []

#     # Pre-load all employees for this branch once (avoids N queries)
#     all_emps = frappe.get_all(
#         "Employee",
#         filters=emp_filters,
#         fields=["name", "employee_name", "attendance_device_id"],
#     )
#     for e in all_emps:
#         e["employee_name_clean"] = (e.employee_name or "").strip().upper()

#     for _, row in clean_rows.iterrows():
#         gp_no = row["GP NO"]
#         name_clean = row["NAME_clean"]

#         # NOTE: Employee master only has FIRST name (Last Name column was
#         # not imported), so the sheet's full name (e.g. "KRISHNA CHANDRA
#         # BISWAL") won't exactly equal employee_name (e.g. "KRISHNA
#         # CHANDRA"). Match via "sheet name starts with employee_name"
#         # instead of exact equality.
#         matches = [
#             e for e in all_emps
#             if e["employee_name_clean"]
#             and name_clean.startswith(e["employee_name_clean"])
#         ]

#         if len(matches) == 0:
#             not_found.append((gp_no, row["NAME"]))
#         elif len(matches) > 1:
#             emp_name_ambiguous.append((gp_no, row["NAME"], [m.name for m in matches]))
#         else:
#             emp = matches[0]
#             if emp.attendance_device_id and emp.attendance_device_id.strip() == gp_no:
#                 already_set.append((emp.name, gp_no))
#             else:
#                 matched.append((emp.name, gp_no, row["NAME"]))

#     # ------------------------------------------------------------
#     # Step 3: Report summary
#     # ------------------------------------------------------------
#     print(f"Matched (will update): {len(matched)}")
#     print(f"Already correctly set: {len(already_set)}")
#     print(f"Not found in Employee master: {len(not_found)}")
#     print(f"Ambiguous in Employee master (multiple employees same name): {len(emp_name_ambiguous)}")
#     print()

#     if not_found:
#         print("--- NOT FOUND (first 20) ---")
#         for gp_no, name in not_found[:20]:
#             print(f"  {gp_no} | {name}")
#         print()

#     if emp_name_ambiguous:
#         print("--- AMBIGUOUS IN EMPLOYEE MASTER (first 20) ---")
#         for gp_no, name, emp_names in emp_name_ambiguous[:20]:
#             print(f"  {gp_no} | {name} -> candidates: {emp_names}")
#         print()

#     if skipped_ambiguous.shape[0]:
#         print("--- SKIPPED (ambiguous in source sheet) ---")
#         for _, row in skipped_ambiguous.iterrows():
#             print(f"  {row['GP NO']} | {row['NAME']}")
#         print()

#     # ------------------------------------------------------------
#     # Step 4: Apply (only if apply=True)
#     # ------------------------------------------------------------
#     if not apply:
#         print("=" * 60)
#         print("DRY RUN ONLY. No changes made. Re-run with apply=True to write.")
#         print("=" * 60)
#         return {
#             "matched": len(matched),
#             "already_set": len(already_set),
#             "not_found": len(not_found),
#             "ambiguous_in_employee_master": len(emp_name_ambiguous),
#             "skipped_ambiguous_in_sheet": len(skipped_ambiguous),
#         }

#     updated_count = 0
#     for emp_name, gp_no, source_name in matched:
#         frappe.db.set_value("Employee", emp_name, "attendance_device_id", gp_no)
#         updated_count += 1

#     frappe.db.commit()
#     print(f"✅ Updated attendance_device_id for {updated_count} employees.")

#     return {
#         "updated": updated_count,
#         "already_set": len(already_set),
#         "not_found": len(not_found),
#         "ambiguous_in_employee_master": len(emp_name_ambiguous),
#         "skipped_ambiguous_in_sheet": len(skipped_ambiguous),
#     }






"""
ONE-TIME utility to populate Employee.attendance_device_id
for Tata Angul employees using the "Total" sheet of the
Final Attendance Sheet.

SOURCE:
    Total sheet
        GP NO
        NAME

TARGET:
    Employee
        attendance_device_id

MATCHING:
    Final Attendance Sheet NAME
            ↓
    ERPNext Employee.employee_name
            ↓
    Employee.attendance_device_id = GP NO

SAFETY:
- Dry-run by default.
- Nothing is written unless apply=True.
- Duplicate/ambiguous source names are skipped.
- Multiple Employee matches are skipped.
- If the GP NO is already assigned to another Employee,
  it is NOT overwritten.
- Existing correct attendance_device_id values are not rewritten.
- Only attendance_device_id is updated.

USAGE FROM BENCH CONSOLE:

from hr_reports.utils.bulk_update_attendance_device_id import run

run(
    excel_path="/home/jainik/frappe-bench/sites/jainik.localhost/private/files/7_Final_Attendance_Sheet_July-2026.xlsx",
    sheet_name="Total",
    branch="Tata Angul",
    apply=False,
)

After checking the dry-run result:

run(
    excel_path="/home/jainik/frappe-bench/sites/jainik.localhost/private/files/7_Final_Attendance_Sheet_July-2026.xlsx",
    sheet_name="Total",
    branch="Tata Angul",
    apply=True,
)
"""

import re

import frappe
import pandas as pd


# ---------------------------------------------------------------------------
# Helper: normalize names
# ---------------------------------------------------------------------------

def normalize_name(value):
    """
    Normalize a name for safer comparison.

    Example:
        "KRISHNA CHANDRA BISWAL"
        "Krishna Chandra  Biswal"
        "KRISHNA-CHANDRA BISWAL"

    become comparable normalized strings.
    """

    if value is None or pd.isna(value):
        return ""

    value = str(value).strip().upper()

    # Replace punctuation with spaces
    value = re.sub(r"[^A-Z0-9]+", " ", value)

    # Remove repeated spaces
    value = re.sub(r"\s+", " ", value).strip()

    return value


# ---------------------------------------------------------------------------
# Main utility
# ---------------------------------------------------------------------------

def run(
    excel_path: str,
    sheet_name: str = "Total",
    branch: str = None,
    apply: bool = False,
):
    """
    Populate Employee.attendance_device_id from GP NO in the
    Final Attendance Sheet.

    Returns a summary dictionary.
    """

    print("=" * 80)
    print("Bulk Update Employee Attendance Device ID")
    print("=" * 80)

    print(f"Excel File : {excel_path}")
    print(f"Sheet      : {sheet_name}")
    print(f"Branch     : {branch}")
    print(f"Apply      : {apply}")
    print()

    # -----------------------------------------------------------------------
    # Step 1: Read source Excel
    # -----------------------------------------------------------------------

    try:
        df = pd.read_excel(
            excel_path,
            sheet_name=sheet_name,
            header=0,
            dtype=object,
        )
    except Exception as e:
        frappe.throw(
            f"Could not read Excel file/sheet: {str(e)}"
        )

    df.columns = [
        str(column).strip()
        for column in df.columns
    ]

    print(
        f"Source columns: {df.columns.tolist()}"
    )

    # -----------------------------------------------------------------------
    # Step 2: Validate required columns
    # -----------------------------------------------------------------------

    required_columns = [
        "GP NO",
        "NAME",
    ]

    missing_columns = [
        column
        for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        frappe.throw(
            "Required columns are missing: "
            f"{missing_columns}. "
            f"Found columns: {df.columns.tolist()}"
        )

    # -----------------------------------------------------------------------
    # Step 3: Clean source data
    # -----------------------------------------------------------------------

    source = df[
        ["GP NO", "NAME"]
    ].copy()

    source = source.dropna(
        subset=["GP NO", "NAME"]
    )

    source["GP NO"] = (
        source["GP NO"]
        .astype(str)
        .str.strip()
    )

    source["NAME_CLEAN"] = (
        source["NAME"]
        .apply(normalize_name)
    )

    # Remove empty values
    source = source[
        (source["GP NO"] != "")
        & (source["NAME_CLEAN"] != "")
    ].copy()

    print(
        f"Valid source rows: {len(source)}"
    )

    # -----------------------------------------------------------------------
    # Step 4: Check duplicate GP NO in source
    # -----------------------------------------------------------------------

    gp_counts = source["GP NO"].value_counts()

    duplicate_gp_nos = set(
        gp_counts[gp_counts > 1].index
    )

    duplicate_gp_rows = source[
        source["GP NO"].isin(duplicate_gp_nos)
    ].copy()

    source_without_duplicate_gp = source[
        ~source["GP NO"].isin(duplicate_gp_nos)
    ].copy()

    if duplicate_gp_nos:

        print(
            f"Duplicate GP NO rows skipped: "
            f"{len(duplicate_gp_rows)}"
        )

        print(
            "--- DUPLICATE GP NO (first 20) ---"
        )

        for gp_no in sorted(duplicate_gp_nos)[:20]:

            rows = duplicate_gp_rows[
                duplicate_gp_rows["GP NO"] == gp_no
            ]

            names = rows["NAME"].tolist()

            print(
                f"  {gp_no} -> {names}"
            )

        print()

    # -----------------------------------------------------------------------
    # Step 5: Check duplicate names in source
    # -----------------------------------------------------------------------

    name_counts = (
        source_without_duplicate_gp[
            "NAME_CLEAN"
        ]
        .value_counts()
    )

    ambiguous_source_names = set(
        name_counts[
            name_counts > 1
        ].index
    )

    clean_rows = source_without_duplicate_gp[
        ~source_without_duplicate_gp[
            "NAME_CLEAN"
        ].isin(
            ambiguous_source_names
        )
    ].copy()

    skipped_ambiguous_source = (
        source_without_duplicate_gp[
            source_without_duplicate_gp[
                "NAME_CLEAN"
            ].isin(
                ambiguous_source_names
            )
        ]
        .copy()
    )

    print(
        f"Duplicate/ambiguous source-name rows skipped: "
        f"{len(skipped_ambiguous_source)}"
    )

    print(
        f"Rows eligible for Employee matching: "
        f"{len(clean_rows)}"
    )

    print()

    # -----------------------------------------------------------------------
    # Step 6: Load Employee records
    # -----------------------------------------------------------------------

    emp_filters = {}

    if branch:
        emp_filters["branch"] = branch

    all_employees = frappe.get_all(
        "Employee",
        filters=emp_filters,
        fields=[
            "name",
            "employee_name",
            "attendance_device_id",
            "branch",
        ],
    )

    print(
        f"Employee records loaded: "
        f"{len(all_employees)}"
    )

    # Normalize Employee names
    for employee in all_employees:

        employee["employee_name_clean"] = (
            normalize_name(
                employee.get("employee_name")
            )
        )

        employee["device_id_clean"] = (
            str(
                employee.get(
                    "attendance_device_id"
                ) or ""
            )
            .strip()
        )

    # -----------------------------------------------------------------------
    # Step 7: Build GP NO -> already assigned Employee map
    # -----------------------------------------------------------------------

    existing_device_map = {}

    duplicate_device_ids = {}

    for employee in all_employees:

        device_id = (
            employee["device_id_clean"]
        )

        if not device_id:
            continue

        if device_id not in existing_device_map:

            existing_device_map[
                device_id
            ] = employee["name"]

        else:

            duplicate_device_ids.setdefault(
                device_id,
                []
            ).append(
                employee["name"]
            )

    # -----------------------------------------------------------------------
    # Result containers
    # -----------------------------------------------------------------------

    matched = []

    already_set = []

    not_found = []

    emp_name_ambiguous = []

    gp_already_used_by_other_employee = []

    # -----------------------------------------------------------------------
    # Step 8: Match source row to Employee
    # -----------------------------------------------------------------------

    for _, row in clean_rows.iterrows():

        gp_no = str(
            row["GP NO"]
        ).strip()

        source_name = str(
            row["NAME"]
        ).strip()

        source_name_clean = row[
            "NAME_CLEAN"
        ]

        # ---------------------------------------------------------------
        # First: exact normalized Employee name match
        # ---------------------------------------------------------------

        exact_matches = [
            employee
            for employee in all_employees
            if employee["employee_name_clean"]
            == source_name_clean
        ]

        # ---------------------------------------------------------------
        # If exact match is not found,
        # use the older prefix logic as fallback
        # ---------------------------------------------------------------

        if not exact_matches:

            prefix_matches = [
                employee
                for employee in all_employees
                if (
                    employee["employee_name_clean"]
                    and (
                        source_name_clean.startswith(
                            employee[
                                "employee_name_clean"
                            ]
                        )
                        or
                        employee[
                            "employee_name_clean"
                        ].startswith(
                            source_name_clean
                        )
                    )
                )
            ]

            matches = prefix_matches

        else:

            matches = exact_matches

        # ---------------------------------------------------------------
        # No Employee found
        # ---------------------------------------------------------------

        if len(matches) == 0:

            not_found.append(
                (
                    gp_no,
                    source_name
                )
            )

            continue

        # ---------------------------------------------------------------
        # Multiple Employees matched
        # ---------------------------------------------------------------

        if len(matches) > 1:

            emp_name_ambiguous.append(
                (
                    gp_no,
                    source_name,
                    [
                        employee["name"]
                        for employee in matches
                    ],
                )
            )

            continue

        # ---------------------------------------------------------------
        # Exactly one Employee matched
        # ---------------------------------------------------------------

        employee = matches[0]

        employee_name = employee[
            "name"
        ]

        current_device_id = (
            employee[
                "device_id_clean"
            ]
        )

        # ---------------------------------------------------------------
        # Already correctly set
        # ---------------------------------------------------------------

        if current_device_id == gp_no:

            already_set.append(
                (
                    employee_name,
                    gp_no,
                )
            )

            continue

        # ---------------------------------------------------------------
        # Check whether this GP NO already belongs to another Employee
        # ---------------------------------------------------------------

        existing_employee = (
            existing_device_map.get(
                gp_no
            )
        )

        if (
            existing_employee
            and existing_employee != employee_name
        ):

            gp_already_used_by_other_employee.append(
                (
                    gp_no,
                    source_name,
                    employee_name,
                    existing_employee,
                )
            )

            continue

        # ---------------------------------------------------------------
        # Safe to update
        # ---------------------------------------------------------------

        matched.append(
            (
                employee_name,
                gp_no,
                source_name,
                current_device_id,
            )
        )

    # -----------------------------------------------------------------------
    # Step 9: Print summary
    # -----------------------------------------------------------------------

    print("=" * 80)
    print("MATCHING SUMMARY")
    print("=" * 80)

    print(
        f"Source rows                         : {len(source)}"
    )

    print(
        f"Duplicate GP rows skipped           : {len(duplicate_gp_rows)}"
    )

    print(
        f"Ambiguous source-name rows skipped  : "
        f"{len(skipped_ambiguous_source)}"
    )

    print(
        f"Matched - will update               : {len(matched)}"
    )

    print(
        f"Already correctly set               : {len(already_set)}"
    )

    print(
        f"Not found in Employee master        : {len(not_found)}"
    )

    print(
        f"Ambiguous Employee matches          : "
        f"{len(emp_name_ambiguous)}"
    )

    print(
        f"GP NO already used by another emp   : "
        f"{len(gp_already_used_by_other_employee)}"
    )

    print()

    # -----------------------------------------------------------------------
    # Step 10: Print not-found employees
    # -----------------------------------------------------------------------

    if not_found:

        print(
            "--- NOT FOUND IN EMPLOYEE MASTER "
            "(first 20) ---"
        )

        for gp_no, source_name in not_found[:20]:

            print(
                f"  GP NO: {gp_no} | "
                f"NAME: {source_name}"
            )

        print()

    # -----------------------------------------------------------------------
    # Step 11: Print ambiguous Employee matches
    # -----------------------------------------------------------------------

    if emp_name_ambiguous:

        print(
            "--- AMBIGUOUS EMPLOYEE MATCHES "
            "(first 20) ---"
        )

        for (
            gp_no,
            source_name,
            employee_names,
        ) in emp_name_ambiguous[:20]:

            print(
                f"  GP NO: {gp_no} | "
                f"NAME: {source_name} | "
                f"CANDIDATES: {employee_names}"
            )

        print()

    # -----------------------------------------------------------------------
    # Step 12: Print GP already assigned elsewhere
    # -----------------------------------------------------------------------

    if gp_already_used_by_other_employee:

        print(
            "--- GP NO ALREADY ASSIGNED TO "
            "ANOTHER EMPLOYEE (first 20) ---"
        )

        for (
            gp_no,
            source_name,
            matched_employee,
            existing_employee,
        ) in gp_already_used_by_other_employee[:20]:

            print(
                f"  GP NO: {gp_no} | "
                f"SOURCE NAME: {source_name} | "
                f"MATCHED EMPLOYEE: {matched_employee} | "
                f"ALREADY ASSIGNED TO: {existing_employee}"
            )

        print()

    # -----------------------------------------------------------------------
    # Step 13: Print skipped ambiguous source names
    # -----------------------------------------------------------------------

    if not skipped_ambiguous_source.empty:

        print(
            "--- SKIPPED: DUPLICATE NAME IN "
            "SOURCE (first 20) ---"
        )

        for _, row in skipped_ambiguous_source.head(20).iterrows():

            print(
                f"  GP NO: {row['GP NO']} | "
                f"NAME: {row['NAME']}"
            )

        print()

    # -----------------------------------------------------------------------
    # Step 14: DRY RUN
    # -----------------------------------------------------------------------

    if not apply:

        print("=" * 80)
        print(
            "DRY RUN ONLY - NO DATABASE CHANGES MADE"
        )
        print(
            "Review the result and run again with apply=True "
            "to update Employee.attendance_device_id."
        )
        print("=" * 80)

        return {
            "matched": len(matched),
            "already_set": len(already_set),
            "not_found": len(not_found),
            "ambiguous_in_employee_master": len(
                emp_name_ambiguous
            ),
            "skipped_ambiguous_in_sheet": len(
                skipped_ambiguous_source
            ),
            "duplicate_gp_rows": len(
                duplicate_gp_rows
            ),
            "gp_already_used_by_other_employee": len(
                gp_already_used_by_other_employee
            ),
        }

    # -----------------------------------------------------------------------
    # Step 15: Apply updates
    # -----------------------------------------------------------------------

    updated_count = 0

    for (
        employee_name,
        gp_no,
        source_name,
        current_device_id,
    ) in matched:

        frappe.db.set_value(
            "Employee",
            employee_name,
            "attendance_device_id",
            gp_no
        )

        updated_count += 1

    frappe.db.commit()

    print("=" * 80)
    print(
        f"✅ Updated attendance_device_id "
        f"for {updated_count} employees."
    )
    print("=" * 80)

    return {
        "updated": updated_count,
        "already_set": len(already_set),
        "not_found": len(not_found),
        "ambiguous_in_employee_master": len(
            emp_name_ambiguous
        ),
        "skipped_ambiguous_in_sheet": len(
            skipped_ambiguous_source
        ),
        "duplicate_gp_rows": len(
            duplicate_gp_rows
        ),
        "gp_already_used_by_other_employee": len(
            gp_already_used_by_other_employee
        ),
    }





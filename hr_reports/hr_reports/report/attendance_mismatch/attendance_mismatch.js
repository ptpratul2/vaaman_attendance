// // Copyright (c) 2026, ms and contributors
// // For license information, please see license.txt

// frappe.query_reports["Attendance Mismatch"] = {

//     filters: [

//         {
//             fieldname: "company",
//             label: "Company",
//             fieldtype: "Link",
//             options: "Company",
//             reqd: 1,
//         },

//         {
//             fieldname: "branch",
//             label: "Branch",
//             fieldtype: "Link",
//             options: "Branch",
//         },

//         {
//             fieldname: "attendance_month",
//             label: "Month",
//             fieldtype: "Select",
//             options: "1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n11\n12",
//             reqd: 1,
//         },

//         {
//             fieldname: "attendance_year",
//             label: "Year",
//             fieldtype: "Int",
//             reqd: 1,
//         },

//         {
//             fieldname: "status",
//             label: "System Attendance Status",
//             fieldtype: "Select",
//             options: [
//                 "",
//                 "Present",
//                 "Absent",
//                 "Half Day",
//                 "On Leave",
//                 "Work From Home",
//                 "Weekly Off",
//                 "Holiday",
//                 "NF",
//             ].join("\n"),
//             default: "",
//             on_change: function () {
//                 force_rebuild();
//             },
//         },

//     ],

//     onload: function (report) {
//         start_legend_watcher(report);
//     },

//     formatter: function (
//         value,
//         row,
//         column,
//         data,
//         default_formatter
//     ) {

//         value = default_formatter(
//             value,
//             row,
//             column,
//             data
//         );

//         // -----------------------------------------------------------
//         // Day-wise attendance cells
//         // -----------------------------------------------------------
//         if (
//             column.fieldname &&
//             column.fieldname.startsWith("day_")
//         ) {

//             const raw = (
//                 (data && data[column.fieldname]) || ""
//             ).toString().trim();

//             // -------------------------------------------------------
//             // Match
//             // -------------------------------------------------------
//             if (raw === "M") {

//                 value = `
//                     <span style="
//                         display:inline-block;
//                         padding:2px 8px;
//                         background:#d1fae5;
//                         color:#166534;
//                         font-weight:700;
//                         border-radius:4px;
//                     ">
//                         ${raw}
//                     </span>
//                 `;

//             }

//             // -------------------------------------------------------
//             // Mismatch
//             // -------------------------------------------------------
//             else if (
//                 raw.includes("|") ||
//                 raw.includes("/")
//             ) {

//                 value = `
//                     <span style="
//                         display:inline-block;
//                         padding:2px 8px;
//                         background:#fee2e2;
//                         color:#991b1b;
//                         font-weight:700;
//                         border-radius:4px;
//                     ">
//                         ${raw}
//                     </span>
//                 `;
//             }
//         }

//         return value;
//     },
// };


// // =============================================================================
// // Force rebuild whenever Status filter changes
// // =============================================================================

// function force_rebuild() {

//     const report = frappe.query_report;

//     if (!report || !report.page) {
//         return;
//     }

//     setTimeout(() => {

//         if (
//             report.page.btn_primary &&
//             report.page.btn_primary.length
//         ) {

//             report.page.btn_primary.trigger("click");

//             return;
//         }

//         $(report.page.wrapper)
//             .find(".btn, button")
//             .each(function () {

//                 const txt = $(this)
//                     .text()
//                     .trim();

//                 if (
//                     txt === "Generate New Report" ||
//                     txt === "Rebuild"
//                 ) {

//                     $(this).trigger("click");
//                 }
//             });

//     }, 300);
// }


// // =============================================================================
// // Legend
// // =============================================================================

// function get_legend_html() {

//     return `
//         <div
//             id="attendance-mismatch-legend"
//             style="
//                 padding:10px 14px;
//                 margin:10px 0;
//                 background:#f8f8f8;
//                 border:1px solid #e0e0e0;
//                 border-radius:4px;
//                 font-size:13px;
//             "
//         >

//             Status:
//             Final Sheet Status |
//             System Attendance Status

//             <br>

//             (e.g., P|A = Present in Final Sheet
//             but marked Absent in ERP)

//             <br>

//             <b>Jamshedpur Attendance Mapping:</b>

//             <br>

//             P = Present,
//             A = Absent,
//             HD = Half Day,
//             R = Weekly Off,
//             CL = Casual Leave,
//             SL = Sick Leave,
//             FL = Festival Leave,
//             PL = Privilege Leave,
//             C-OFF = Compensatory Off,
//             NH = National Holiday

//             <br>

//             R | WO = Match,
//             C-OFF | COM = Match,
//             CL | CL = Match,
//             SL | SL = Match,
//             FL | FL = Match,
//             PL | PL = Match,
//             NH | H = Match when Holiday exists

//             <br>

//             WOP = Weekly Off Paid,
//             PH = Paid Holiday,
//             PPH = Present on Public Holiday,
//             OD = On Duty,
//             CO = Comp Off,
//             NF = Not Found,
//             M = Match (green),
//             rest all mismatch (red).

//         </div>
//     `;
// }


// function insert_legend(report) {

//     if (
//         $("#attendance-mismatch-legend").length
//     ) {

//         return true;
//     }

//     if (
//         !report ||
//         !report.page
//     ) {

//         return false;
//     }

//     const $wrapper = $(
//         report.page.wrapper
//     );

//     const anchors = [
//         ".page-form",
//         ".report-filter-wrapper",
//         ".page-head",
//         ".page-content"
//     ];

//     for (
//         const selector of anchors
//     ) {

//         const $anchor = $wrapper
//             .find(selector)
//             .first();

//         if ($anchor.length) {

//             $anchor.after(
//                 get_legend_html()
//             );

//             return true;
//         }
//     }

//     if ($wrapper.length) {

//         $wrapper.prepend(
//             get_legend_html()
//         );

//         return true;
//     }

//     return false;
// }


// function start_legend_watcher(report) {

//     insert_legend(report);

//     let attempts = 0;

//     const max_attempts = 30;

//     const interval = setInterval(
//         () => {

//             attempts += 1;

//             insert_legend(report);

//             if (
//                 attempts >= max_attempts
//             ) {

//                 clearInterval(interval);
//             }

//         },
//         500
//     );
// }









    
frappe.query_reports["Attendance Mismatch"] = {

    filters: [

        // ============================================================
        // COMPANY
        // ============================================================
        {
            fieldname: "company",
            label: "Company",
            fieldtype: "Link",
            options: "Company",
            reqd: 1,

            on_change: function () {

                // Company change hone par dependent filters clear
                frappe.query_report.set_filter_value(
                    "branch",
                    ""
                );

                frappe.query_report.set_filter_value(
                    "custom_staffworker",
                    ""
                );

                frappe.query_report.set_filter_value(
                    "employee",
                    ""
                );

                force_rebuild();
            }
        },


        // ============================================================
        // BRANCH
        // ============================================================
        {
            fieldname: "branch",
            label: "Branch",
            fieldtype: "Link",
            options: "Branch",

            // ----------------------------------------------------------
            // FIX: Branch doctype has no "company" column in this setup
            // (confirmed by "Unknown column 'tabBranch.company'" error).
            // Do NOT filter Branch by company here - just list all
            // Branches. Company-scoping already happens later via the
            // Manual Attendance Upload lookup (company + branch + month
            // + year) inside execute().
            // ----------------------------------------------------------
            get_query: function () {
                return {
                    filters: {}
                };
            },

            on_change: function () {

                // Branch change hone par employee clear
                frappe.query_report.set_filter_value(
                    "employee",
                    ""
                );

                force_rebuild();
            }
        },


        // ============================================================
        // MONTH
        // ============================================================
        {
            fieldname: "attendance_month",
            label: "Month",
            fieldtype: "Select",
            options: "1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n11\n12",
            reqd: 1,

            on_change: function () {
                force_rebuild();
            }
        },


        // ============================================================
        // YEAR
        // ============================================================
        {
            fieldname: "attendance_year",
            label: "Year",
            fieldtype: "Int",
            reqd: 1,

            on_change: function () {
                force_rebuild();
            }
        },


        // ============================================================
        // SYSTEM ATTENDANCE STATUS
        // ============================================================
        {
            fieldname: "status",
            label: "System Attendance Status",
            fieldtype: "Select",

            options: [
                "",
                "Present",
                "Absent",
                "Half Day",
                "On Leave",
                "Work From Home",
                "Weekly Off",
                "Holiday",
                "NF"
            ].join("\n"),

            default: "",

            on_change: function () {
                force_rebuild();
            }
        },


        // ============================================================
        // STAFF / WORKER
        // ============================================================
        {
            fieldname: "custom_staffworker",
            label: "Staff/Worker",
            fieldtype: "Select",

            // Blank = All
            options: "\nStaff\nWorker",

            default: "",

            on_change: function () {

                // Staff/Worker change hua
                // to Employee filter reset karna hai
                frappe.query_report.set_filter_value(
                    "employee",
                    ""
                );

                force_rebuild();
            }
        },


        // ============================================================
        // EMPLOYEE
        // ============================================================
        {
            fieldname: "employee",
            label: "Employee",
            fieldtype: "Link",
            options: "Employee",
            default: "",

            // --------------------------------------------------------
            // Dynamic Employee dropdown
            //
            // Employee list will be filtered according to:
            // Company
            // Branch
            // Staff/Worker
            // --------------------------------------------------------
            get_query: function () {

                const company =
                    frappe.query_report.get_filter_value(
                        "company"
                    );

                const branch =
                    frappe.query_report.get_filter_value(
                        "branch"
                    );

                const staff_worker =
                    frappe.query_report.get_filter_value(
                        "custom_staffworker"
                    );

                let filters = {};

                // ----------------------------------------------------
                // COMPANY FILTER
                // ----------------------------------------------------
                if (company) {
                    filters.company = company;
                }

                // ----------------------------------------------------
                // BRANCH FILTER
                // ----------------------------------------------------
                if (branch) {
                    filters.branch = branch;
                }

                // ----------------------------------------------------
                // STAFF / WORKER FILTER
                // ----------------------------------------------------
                if (staff_worker) {

                    filters.custom_staffworker =
                        staff_worker;
                }

                return {
                    filters: filters
                };
            },

            on_change: function () {
                force_rebuild();
            }
        }

    ],


    // ================================================================
    // ONLOAD
    // ================================================================
    onload: function (report) {

        start_legend_watcher(report);

        // ------------------------------------------------------------
        // Report load hone ke baad
        // Employee filter ko refresh karne ke liye
        // ------------------------------------------------------------
        setTimeout(function () {

            try {

                const employee_filter =
                    frappe.query_report.get_filter(
                        "employee"
                    );

                if (employee_filter) {
                    employee_filter.refresh();
                }

            } catch (e) {
                console.warn(
                    "Employee filter refresh error:",
                    e
                );
            }

        }, 500);
    },


    // ================================================================
    // FORMATTER
    // ================================================================
    formatter: function (
        value,
        row,
        column,
        data,
        default_formatter
    ) {

        value = default_formatter(
            value,
            row,
            column,
            data
        );


        // ------------------------------------------------------------
        // STAFF / WORKER COLUMN
        // ------------------------------------------------------------
        //
        // Python report se value aayegi:
        //
        // Staff
        // Worker
        // Not Mapped
        //
        // JS sirf display karega.
        // Actual mapping Python me hogi.
        // ------------------------------------------------------------

        if (
            column.fieldname === "custom_staffworker" ||
            column.fieldname === "staff_worker" ||
            column.fieldname === "staffworker"
        ) {

            const raw = (
                (data && (
                    data.custom_staffworker ||
                    data.staff_worker ||
                    data.staffworker
                )) || ""
            ).toString().trim();


            // --------------------------------------------------------
            // STAFF
            // --------------------------------------------------------
            if (raw === "Staff") {

                value = `
                    <span style="
                        display:inline-block;
                        padding:2px 8px;
                        background:#dbeafe;
                        color:#1e40af;
                        font-weight:700;
                        border-radius:4px;
                    ">
                        Staff
                    </span>
                `;
            }


            // --------------------------------------------------------
            // WORKER
            // --------------------------------------------------------
            else if (raw === "Worker") {

                value = `
                    <span style="
                        display:inline-block;
                        padding:2px 8px;
                        background:#fef3c7;
                        color:#92400e;
                        font-weight:700;
                        border-radius:4px;
                    ">
                        Worker
                    </span>
                `;
            }


            // --------------------------------------------------------
            // NOT MAPPED
            // --------------------------------------------------------
            else if (raw === "Not Mapped") {

                value = `
                    <span style="
                        display:inline-block;
                        padding:2px 8px;
                        background:#fee2e2;
                        color:#991b1b;
                        font-weight:700;
                        border-radius:4px;
                    ">
                        Not Mapped
                    </span>
                `;
            }
        }


        // ------------------------------------------------------------
        // DAY-WISE ATTENDANCE CELLS
        // ------------------------------------------------------------
        if (
            column.fieldname &&
            column.fieldname.startsWith("day_")
        ) {

            const raw = (
                (data && data[column.fieldname]) || ""
            ).toString().trim();


            // --------------------------------------------------------
            // MATCH
            // --------------------------------------------------------
            if (raw === "M") {

                value = `
                    <span style="
                        display:inline-block;
                        padding:2px 8px;
                        background:#d1fae5;
                        color:#166534;
                        font-weight:700;
                        border-radius:4px;
                    ">
                        ${raw}
                    </span>
                `;
            }


            // --------------------------------------------------------
            // MISMATCH
            // --------------------------------------------------------
            else if (
                raw.includes("|") ||
                raw.includes("/")
            ) {

                value = `
                    <span style="
                        display:inline-block;
                        padding:2px 8px;
                        background:#fee2e2;
                        color:#991b1b;
                        font-weight:700;
                        border-radius:4px;
                    ">
                        ${raw}
                    </span>
                `;
            }
        }



        // ------------------------------------------------------------
        // TOTAL OT / TOTAL NS DAYS (HZL Debari O&M)
        //
        // Final Sheet total = ERP total -> shown as usual
        // Otherwise -> Final Sheet | ERP in red
        // ------------------------------------------------------------
        if (
            column.fieldname === "total_ot" ||
            column.fieldname === "total_ns_days"
        ) {

            const erp_total =
                data && data["erp_" + column.fieldname];

            const sheet_total =
                (data && data[column.fieldname]) || 0;

            if (
                erp_total !== undefined &&
                erp_total !== null &&
                Math.abs(sheet_total - erp_total) > 0.01
            ) {

                value = `
                    <span style="
                        display:inline-block;
                        padding:2px 8px;
                        background:#fee2e2;
                        color:#991b1b;
                        font-weight:700;
                        border-radius:4px;
                    ">
                        ${Number(sheet_total.toFixed(2))}|${Number(erp_total.toFixed(2))}
                    </span>
                `;
            }
        }


        return value;
    }
};


// ====================================================================
// FORCE REBUILD
// ====================================================================

function force_rebuild() {

    const report = frappe.query_report;

    if (!report || !report.page) {
        return;
    }


    setTimeout(() => {

        // ------------------------------------------------------------
        // Primary button
        // ------------------------------------------------------------
        if (
            report.page.btn_primary &&
            report.page.btn_primary.length
        ) {

            report.page.btn_primary.trigger(
                "click"
            );

            return;
        }


        // ------------------------------------------------------------
        // Fallback
        // ------------------------------------------------------------
        $(report.page.wrapper)
            .find(".btn, button")
            .each(function () {

                const txt = $(this)
                    .text()
                    .trim();

                if (
                    txt === "Generate New Report" ||
                    txt === "Rebuild"
                ) {

                    $(this).trigger("click");
                }
            });

    }, 300);
}


// ====================================================================
// LEGEND
// ====================================================================

function get_legend_html() {

    return `
        <div
            id="attendance-mismatch-legend"
            style="
                padding:10px 14px;
                margin:10px 0;
                background:#f8f8f8;
                border:1px solid #e0e0e0;
                border-radius:4px;
                font-size:13px;
            "
        >

            <b>Status:</b>
            Final Sheet Status |
            System Attendance Status

            <br>

            (e.g., P|A = Present in Final Sheet
            but marked Absent in ERP)

            <br>

            <b>Jamshedpur Attendance Mapping:</b>

            <br>

            P = Present,
            A = Absent,
            HD = Half Day,
            R = Weekly Off,
            CL = Casual Leave,
            SL = Sick Leave,
            FL = Festival Leave,
            PL = Paid Leave,
            C-OFF = Compensatory Off,
            NH = National Holiday

            <br>

            R | WO = Match,
            C-OFF | COM = Match,
            CL | CL = Match,
            SL | SL = Match,
            FL | FL = Match,
            PL | PL = Match,
            NH | H = Match when Holiday exists

            <br>

            WOP = Weekly Off Paid,
            PH = Paid Holiday,
            PPH = Present on Public Holiday,
            OD = On Duty,
            CO = Comp Off,
            NF = Not Found,
            M = Match (green),
            rest all mismatch (red).

            <br>

            <b>Staff/Worker:</b>
            Employee Master
            <b>custom_staffworker</b> field.

        </div>
    `;
}


// ====================================================================
// INSERT LEGEND
// ====================================================================

function insert_legend(report) {

    if (
        $("#attendance-mismatch-legend").length
    ) {

        return true;
    }


    if (
        !report ||
        !report.page
    ) {

        return false;
    }


    const $wrapper = $(
        report.page.wrapper
    );


    const anchors = [
        ".page-form",
        ".report-filter-wrapper",
        ".page-head",
        ".page-content"
    ];


    for (
        const selector of anchors
    ) {

        const $anchor = $wrapper
            .find(selector)
            .first();


        if ($anchor.length) {

            $anchor.after(
                get_legend_html()
            );

            return true;
        }
    }


    if ($wrapper.length) {

        $wrapper.prepend(
            get_legend_html()
        );

        return true;
    }


    return false;
}


// ====================================================================
// LEGEND WATCHER
// ====================================================================

function start_legend_watcher(report) {

    insert_legend(report);


    let attempts = 0;

    const max_attempts = 30;


    const interval = setInterval(
        () => {

            attempts += 1;

            insert_legend(report);


            if (
                attempts >= max_attempts
            ) {

                clearInterval(interval);
            }

        },
        500
    );
}

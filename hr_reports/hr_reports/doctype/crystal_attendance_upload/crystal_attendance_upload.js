// Copyright (c) 2025, ms and contributors
// For license information, please see license.txt

// frappe.ui.form.on("Crystal Attendance Upload", {
// 	refresh(frm) {

// 	},
// });





// Copyright (c) 2026, ms and contributors
// For license information, please see license.txt

frappe.ui.form.on("Crystal Attendance Upload", {
    refresh(frm) {
        if (frm.is_new() || frm.doc.docstatus === 0) {
            frm.add_custom_button("Merge & Attach Daily Files", () => {
                const input = document.createElement("input");
                input.type = "file";
                input.multiple = true;
                input.accept = ".xlsx,.xls";

                input.onchange = async (e) => {
                    const files = Array.from(e.target.files);
                    if (!files.length) return;

                    frappe.show_alert(`Uploading ${files.length} files...`);

                    const uploadedUrls = [];
                    for (const file of files) {
                        const formData = new FormData();
                        formData.append("file", file);
                        formData.append("is_private", 1);
                        formData.append("folder", "Home/Attachments");

                        const res = await fetch("/api/method/upload_file", {
                            method: "POST",
                            headers: { "X-Frappe-CSRF-Token": frappe.csrf_token },
                            body: formData,
                        });
                        const data = await res.json();
                        uploadedUrls.push(data.message.file_url);
                    }

                    frappe.show_alert("Merging files...");

                    frappe.call({
                        method: "hr_reports.utils.merge_punch_files.merge_uploaded_files",
                        args: { file_urls: uploadedUrls },
                        callback: (r) => {
                            if (r.message) {
                                frm.set_value("crystal_format", r.message.file_url);
                                frappe.msgprint(
                                    `Merged ${r.message.files_merged} files -> ${r.message.total_rows} total rows. ` +
                                    (r.message.skipped.length
                                        ? `Skipped (no date in filename): ${r.message.skipped.join(", ")}`
                                        : "")
                                );
                                frm.refresh_field("crystal_format");
                            }
                        },
                    });
                };

                input.click();
            });
        }
    },
});

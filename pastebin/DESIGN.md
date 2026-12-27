# Pastebin interface

The editor is the primary action. Instance settings sit beside it on wide screens and below it on narrow screens. Results appear after publication. Opening a shared download or listing shows the recipient action without the publishing form.

Use the local system font for controls and monospace for keys, CIDs and byte counts. The warm canvas, white surfaces and blue actions are defined in `styles.css`; status messages use text as well as color. Keep long keys selectable and let tables scroll within their panel.

Use native radios, buttons, links and disclosures. Links navigate to independent content origins. A button performs an action such as fetching an anonymous S3 download or checking access. Keep keyboard focus visible, announce asynchronous status, and respect reduced motion. No external fonts, icons or scripts are needed.

## File publishing

Show the selection and per-file limit before Publish, then each file's status and the selected result's share actions. Keep filenames and results in selection order.

| State | Visible behavior and next action | Requests |
| --- | --- | --- |
| Empty | Choose or drop files. ZIP accepts one archive. | None |
| One file | Edit the suggested name or publish. | None until Publish |
| Several files | Show original names, sizes and any over-limit files. A new selection replaces the list. | None until Publish |
| Publishing | Lock the inputs and show progress. Successful files can be selected without waiting for the rest. | At most two files at once; each uses its own upload. |
| Complete or partial | Show the count and individual outcomes. Select a success for its CID, key and sharing controls. | No automatic access checks or retries. |
| Failed | Keep the selection, show errors without an active share, and allow correction and resubmission. | None until Publish |

Each submission replaces prior results. Switching the selected result resets access checks and share actions to that file. Selection and receipts live only in the current page; opening a recipient view hides them and returning to the editor restores them. Reloading does not resume uploads.

# Run your own reconciliation

Andrew built this tool to compare SAS datasets. Match the same record in two versions, then see which decisions, amounts or reasons changed. Start with the native SAS review kit or run the portable Python examples on your own files.

The starter ZIP contains the operator and sample. In the full campaign kit, open run-your-own.html for the illustrated walkthrough. [Download the starter kit](https://andrew-goad.github.io/enterprise-reconciliation-reporting/reconciliation-starter.zip) · [See the sample report](https://andrew-goad.github.io/enterprise-reconciliation-reporting/sample-report/report.html).

When transaction time distinguishes records, include the time in your business key. When you want to see which timestamps changed for an existing record, match on a stable ID and track the time as a value. For the portable operator, the [input guide](operator/OPERATOR.md) explains SAS and Excel precision and how an unsupported time is reported. In the native SAS report, time labels may display whole seconds. Inspect the numeric difference when auditing smaller intervals.

## Start with two SAS datasets

Andrew used the original reconciliation macro with SAS datasets. In SAS, a table has a library and member name, such as WORK.A. You can pass two existing tables directly to the macro.

[Download the native SAS review kit](native-sas-review.zip). Extract the ZIP and open START_NATIVE_REVIEW.md. In a fresh licensed SAS 9.4 session, submit src/enterprise_reconciliation_diagnostic.sas before running the example below. To qualify the proposed corrections, run tests/native_candidate_acceptance.sas as directed and retain the SAS log and output. Independent execution in licensed SAS is still pending.

Suppose a loan had a balance of 100 on the first snapshot. You receive an updated snapshot showing 125 for the same loan and customer. This example creates two native SAS tables in the temporary WORK library and asks the macro to compare them.

```sas
data work.A;
  input loan_id customer_id balance;
  datalines;
101 7 100
102 9 200
;
run;

data work.B;
  input loan_id customer_id balance;
  datalines;
101 7 125
102 9 200
;
run;

%DATASET_RECONCILIATION_REPORT(
  dA=work.A,
  dB=work.B,
  keys=loan_id customer_id,
  outlib=work,
  check_keys_unique=YES
);

proc print data=work.recon_final_report;
run;
```

The expected result is one VALUE_DIFF for balance on loan 101, customer 7, showing 100 and 125. Loan 102 keeps its balance. Check the SAS log and the report before accepting the result. If the macro reports duplicate keys, resolve the record identity and rerun.

For your own run, assign the two source libraries in the SAS session and point dA and dB at the actual library.member names. Choose one key or a space-separated composite key that identifies a row on both sides. Use a fresh writable output library for each run. A var_config dataset can specify exclusions and numeric tolerances. Check the raw values and normalization settings when explaining a difference.

Have SAS files and want to run locally in Python? The portable runner opens a .sas7bdat dataset or a single-member .xpt transport directly. You can compare it to another SAS file, a workbook, a local SQLite table or a delimited extract. Its SAS file reader is exercised separately from the SAS macro.

[Historical macro and parameters](https://github.com/andrew-goad/enterprise-reconciliation-reporting/blob/e12fbd473a934cbbd5097d68c8ecb314552d371c/historical/native-v1/enterprise_reconciliation_diagnostic.sas#L71-L115) · [Historical job aid](https://github.com/andrew-goad/enterprise-reconciliation-reporting/blob/a6f8c2dfeefe24b0489094b5e619fc48fdf7b272/docs/reconciliation_job_aid.sas#L14-L56) · [Historical two-key SAS fixture](https://github.com/andrew-goad/enterprise-reconciliation-reporting/blob/a6f8c2dfeefe24b0489094b5e619fc48fdf7b272/tests/reconciliation_uat_validation.sas#L22-L78)

## Set up the portable runner

Extract the starter ZIP to get the Python program, field map and examples. Choose the reader for each side. The standard Python sample runs without additional packages.

### Install or check Python

These Windows commands use Python 3.12. In PowerShell, check whether you already have it. If you see Python 3.12.x, continue to the extraction step.

Check Python

```powershell
py -3.12 --version
```

If the command is unavailable, install the Python install manager from python.org. Open a new PowerShell window, install the 3.12 runtime, then check the version again.

[Python for Windows](https://www.python.org/downloads/windows/) · [Windows installation guide](https://docs.python.org/3/using/windows.html)

Install Python with the Python install manager

```powershell
py install 3.12
py -3.12 --version
```

On macOS or Linux, check `python3 --version` for Python 3.10 or later and use `python3` in place of `py -3.12`. The examples use PowerShell. In another shell, enter each Python command on one line using forward slashes.

### Extract the starter

Open the folder containing your downloaded ZIP in File Explorer. Click the address bar, type `powershell` and press Enter. Run this block once. Use a new destination folder. If you already extracted the ZIP, open PowerShell in the extracted folder that contains `operator` and continue to the sample.

Extract and enter the folder

```powershell
Expand-Archive -LiteralPath ./reconciliation-starter.zip -DestinationPath ./reconciliation-lab -ErrorAction Stop
Set-Location -LiteralPath ./reconciliation-lab
```

## Choose input formats

Choose the format of each source independently. A stable key and a shared meaning for each mapped field let you compare a workbook with a database table or a tab-delimited extract with a comma-delimited one.

| Source | How to select the data | Reader |
| --- | --- | --- |
| Comma- or tab-delimited text | UTF-8 `.csv` or `.tsv`, including files with a byte-order mark. Use a header row. Quoted text may contain delimiters or newlines. | Standard Python |
| Excel workbook | Use an `.xlsx` worksheet with named columns in row one. Choose it with `--baseline-sheet` or `--challenger-sheet`. For a workbook with one worksheet, the name is optional. | Python + openpyxl |
| SQLite database | Use a local `.sqlite`, `.sqlite3` or `.db` file. Select an ordinary table with `--baseline-table` or `--challenger-table`. The table name is optional when there is a single eligible table. | Standard Python |
| SAS data set or transport file | Use a local `.sas7bdat` data set or single-member version 5 or 8 `.xpt` transport file. Optional `--baseline-member` and `--challenger-member` check the expected internal member name. | Python + pyreadstat |

The program recognizes these filename extensions. For an unfamiliar filename, specify the parser with `--baseline-format` or `--challenger-format`, then use the selector for that side. Run `py -3.12 operator/reconcile.py --help` to see the accepted values.

### Keep the record identity intact

Store an Excel key such as 00047 as text in the cell. A numeric 47 displayed with five digits loses that distinction. Plain integral Excel numeric keys of up to 15 digits in General or 0 format can match a text ID such as 47. Formatted numeric IDs, fractional keys and longer numeric IDs must be stored as text. SQLite accepts text keys and exact integers. Text keys retain spaces, case and leading zeros. Choose the same representation on both sides before matching.

Use a worksheet of stored values. Save calculated business values in a values-only copy before comparison. Tracked formula cells and Excel error cells are rejected. Date-only spreadsheet values use YYYY-MM-DD, date-times use an ISO date and time, and booleans use true or false. On the other side, represent the same information consistently.

SQLite input is a local database file, opened read-only. For a separate database server, use an approved table snapshot in a supported format, or the original SAS library workflow described below. Server connection strings and credentials are outside this local command.

### Working with SAS sources

In the original SAS program, the two inputs are tables already available to the session, named as library.member. A licensed SAS environment can stage a database result, workbook or extract as a data set with an explicit schema. The pinned historical macro has known defects. The proposed native correction in the review kit awaits licensed qualification. The local runner can read the supported SAS binary files directly through its optional reader.

Install the SAS binary reader if needed

```powershell
py -3.12 -m pip install pyreadstat==1.3.2
```

For a direct local comparison, pass your `.sas7bdat` or `.xpt` filename as either input. The reader uses stored values and codes. It renders recognized dates and times in ISO form and maps numeric missing values to the missing category. Identifiers whose leading zeroes matter should be stored as character fields. Map variables using their actual case, especially with version 5 transport files. Prepare a single-member transport for this reader. Format catalogs and multi-member transports require separate staging.

For a Version 8 transport with a declared population, the runner checks that its data area holds every declared observation and that the reader returns the same count. A discrepancy stops the comparison before a report is published. Obtain a complete export of the named member and rerun in a fresh output folder. The successful source receipt records the header count in `xport_declared_observations`. Version 5 and some older Version 8 writers omit the count. A legacy header filled with thirty zero digits gives no independent total. For those transports, reconcile the reported input total to the source system’s export total.

[Original SAS inputs and qualification scope](INPUT_SCOPE.md)

## Run the sample

Start with the included files to see how a changed decision differs from changed terms. The output folder must be new. For a second run, choose a new name such as `sample-results-02`.

Reconcile the sample CSVs

```powershell
py -3.12 operator/reconcile.py `
  --baseline operator/example/baseline.csv `
  --challenger operator/example/challenger.csv `
  --config operator/example/config.json `
  --output ./sample-results
```

The sample has six records on each side. Five keys match. Two of those five change decision, one keeps its decision but changes amount, and two keep all tracked values. One key appears only in the baseline and one only in the challenger.

In the report, look at Counteroffer to Counteroffer. A-003 kept the same decision while its offer fell from $20,000 to $16,000. Then look at Counteroffer to Review. A-001 had an $18,000 offer in the baseline and a blank amount after the move to review.

Open the sample report on Windows

```powershell
Invoke-Item ./sample-results/report.html
```

## Compare a workbook and a database

The workbook and database in the starter carry the same six synthetic records per side as the CSV example. Both containers include a second object. The command selects the Applications worksheet for the baseline and the decisions table for the challenger.

Install the Excel reader in the Python used for the run

```powershell
py -3.12 -m pip install openpyxl==3.1.5
```

Compare the Excel worksheet and SQLite table

```powershell
py -3.12 operator/reconcile.py `
  --baseline operator/example/baseline.xlsx `
  --baseline-sheet Applications `
  --challenger operator/example/challenger.sqlite `
  --challenger-table decisions `
  --config operator/example/config.json `
  --output ./mixed-results
```

Open mixed-results/report.html. The group totals reproduce the CSV sample. In particular, A-003 still has a counteroffer, and the amount falls from $20,000 to $16,000. Open mixed-results/summary.json to see the source format and selected worksheet or table used on each side. Each source has a fingerprint for replay. SQLite fingerprints the consistent database backup used for comparison, including committed changes in its write-ahead log. The workbook fingerprint covers its source file bytes.

For a tab-delimited baseline, replace the workbook path with operator/example/baseline.tsv and remove --baseline-sheet Applications. Keep the SQLite table selection. Choose a fresh output folder, such as ./tsv-results. This comparison uses standard Python.

### Try the SAS transport example

Once pyreadstat is installed, compare the included SAS transport member with the challenger CSV. The baseline is a genuine single-member version 8 transport. The member check verifies that you opened the intended table. The same field map applies to both sides.

Compare the SAS transport and CSV

```powershell
py -3.12 operator/reconcile.py `
  --baseline operator/example/baseline.xpt `
  --baseline-member DECISIONS `
  --challenger operator/example/challenger.csv `
  --config operator/example/config.json `
  --output ./sas-results
```

Open sas-results/report.html. All three examples compare the same six records per side. Their five matched records, two changed decisions and seven changed field values provide a simple cross-format check.

## Use your own files

Choose one table for each side of the comparison. Use one row per record and a stable key that identifies the same account, application or transaction in both versions. If there are several periods per account, include the period in a composite key.

### Choose what counts as a change

| Configuration role | How to choose it |
| --- | --- |
| Identity | Match on a stable key, or on several columns that are unique together. Keep identification codes such as 00047 as text in the source exports. |
| Decision | Choose the baseline and challenger columns that record each decision. The labels in those columns define the decision groups in your report. |
| Business fields | Include the outcomes you expect the rule to affect, such as an amount, term, status or explanation. Use exact numeric comparisons for quantities and text comparisons for categorical codes. |
| Execution metadata | Declare fields such as a run ID or execution timestamp outside the business comparison. A new execution can change those values on every row. |

Copy the example settings, then open your copy in a text editor. Use the column names from your selected tables and follow the example for columns whose names differ between the two files. Leave the supplied sample settings available for later checks.

Copy or reopen your settings

```powershell
if (!(Test-Path -LiteralPath ./my-config.json)) {
  Copy-Item operator/example/config.json ./my-config.json -ErrorAction Stop
}
notepad ./my-config.json
```

### Map your headers

This is the sample configuration. The challenger calls its decision column `new_decision`. Both versions use `application_id` for the key. Amounts are decimal numbers, reason is text, and `run_id` is excluded. Set `amount_field` or `reason_field` only when you have those measures.

Sample configuration

```json
{
  "keys": ["application_id"],
  "decision": {"name": "decision", "baseline": "decision", "challenger": "new_decision"},
  "fields": [
    {"name": "amount", "type": "decimal"},
    "reason"
  ],
  "amount_field": "amount",
  "reason_field": "reason",
  "exclude": ["run_id"]
}
```

Use a list in `keys`, for example `["account_id", "period"]` for a composite key. Each decision label and text field keeps its exact spelling, capitalization and spacing. Empty fields, blank spreadsheet cells and database NULL values count as missing. To treat a source convention as missing, add a setting such as `"null_values": ["NULL"]`. Numeric zero remains a value.

A decimal such as 15000.0 equals 15000.00. The optional `amount_field` uses whole cents in a common unit you select. Totals use only populated amounts on each side and report the number populated. The optional `reason_field` identifies the recorded reason pair. Omit either optional setting if it does not apply.

Headers outside your settings appear in the report as unconfigured. Review that list and add any business field you intended to track. Use `exclude` to distinguish a deliberate exclusion. Required keys, decisions and business fields must exist on both sides under the configured names.

For the delimited example, place your files in the extracted folder as `before.csv` and `after.csv`, or substitute the paths to your files in the command. Put paths containing spaces in quotes. Run only after saving your settings.

Reconcile your two files

```powershell
py -3.12 operator/reconcile.py `
  --baseline ./before.csv `
  --challenger ./after.csv `
  --config ./my-config.json `
  --output ./my-results
```

## Read the results

Begin with which records paired, then follow a decision group to a record and its field differences. If the group has changes, choose **Inspect a changed record**. For example, expand A-003 in the sample to see the $20,000 and $16,000 amounts side by side. Where a different record represents the leading reason pair, its details are available separately. A whitespace marker in an exact-text comparison helps identify the original character. Use the CSV when you need the literal value. The checked-in CDS exhibit remains a separate archive. Your own report is written to the output folder you chose.

| File | What to check |
| --- | --- |
| `report.html` | Open the local browser report first. Select a decision-group pairing and inspect changes to terms or reasons even when both decision labels agree. |
| `summary.json` | Check counts, source file checksums and the configuration used. The sample status is completed_with_unmatched because it has one record on each side without a partner. |
| `decision_groups.csv` | See the population and explanation for each decision pairing present among matched records. |
| `applications.csv` | Trace matched and one-sided records. Each group also links to its own file under groups/ containing every member. |
| `field_changes.csv` | Inspect changed values by key and field. Verify the difference against both original rows. |

### Interpreting the explanation

A reason code records how a system described its decision. To test why it changed, keep the same application inputs, read the old and new policy settings, and check the relevant boundary on each side. If several settings changed, record which checks passed and which other rules could have influenced the outcome. An ordinary comparison of two snapshots can establish the before-and-after values. A rule explanation also needs the matching policy and source inputs.

[Open the CG02 example](https://andrew-goad.github.io/enterprise-reconciliation-reporting/campaign.html#group=CG02) · [Inspect the CG06 routing check](https://andrew-goad.github.io/enterprise-reconciliation-reporting/campaign.html#group=CG06)

### How to test the explanation on your own data

1. Keep the original decision inputs and the rule version used on each side. Check whether the population or inputs changed at the same time as the rule.
2. Pick one decision group and one contributing record. Reproduce the old and new outcomes from the applicable policy before trying to explain their difference.
3. Change one setting at a time on the same inputs. If no single change reproduces the new result, test the relevant settings together and keep the successful combinations.
4. Repeat across all matched records. Count the supported explanations within each decision group and reconcile them to the portfolio. Mark unresolved records for review.

## If a run needs attention

| Symptom | What to do |
| --- | --- |
| Python or the requested version is missing | Install the Python 3.12 runtime or use the path to an existing Python 3.10+ interpreter. Open a new terminal and repeat the version check. |
| A file or field cannot be found | Run from the folder that contains `operator`. Check both paths and exact headers, including capitalization and any renamed columns. |
| A key is duplicated or blank | Resolve the source records or choose a composite key that identifies the intended grain. Keep the original files for comparison. |
| A number cannot be read | Use a plain decimal such as 15000.25 and check imported commas, currency symbols or fractions of a cent in the chosen amount field. |
| An output folder already exists | Choose a fresh output folder for each run. Retain the earlier report to compare revisions. |
| No records match | Check the key mapping and any formatting differences. A completed_without_matches report lists source coverage, with no matched decision groups. |
| A key appears only on one side | Check for a missing export row, key format differences, or a genuine addition/removal. Compare decisions for matched keys only. |
| The chosen worksheet or table is ambiguous | Supply the exact sheet name or table name for the side that has more than one. Quote names containing spaces in PowerShell. |
| An Excel key or formula was rejected | Use a text key and a source copy containing stored values. Confirm the stored values and the unique key on each side. |
| A reader is missing | Install the named optional package under the Python interpreter used to run the command. For Excel, use `py -3.12 -m pip install openpyxl==3.1.5`. |

The program reads the datasets you select on your computer. It writes the report and supporting tables to a new local folder. The report and CSVs contain the identifiers and business values you compared. Choose an output location appropriate for the data.

### Export the application and its policy explanation

To audit the archived CDS campaign, use the full kit and its pinned CDS checkout. From the extracted kit, choose an existing parent directory for fresh results. The optional explanation export keeps all 40 standard reconciliation columns and appends 11 shared source measurements, the replayed policy rule, its explanation and the scope of that evidence.

```powershell
py -3.12 export_applications.py ../cds-source --group CG02 --with-policy-explanation --output ../campaign-results/cg02-policy.csv
```

Use --application APP-00000011 alongside --group CG02 for one case. Add --changed-only to restrict the result to applications with at least one changed business output. Use --all-pairs in place of --group CG02 to export all twenty comparisons. The CDS policy replay uses the bundled strategy rules. For a reader’s own datasets, retain the relevant rule versions and source inputs to perform an equivalent check.

## Documentation and the archived campaign

To revisit the historical CDS study, use the full campaign kit. Its instructions identify the pinned source revision and give the commands to export the one-million-row comparison. The requirements, validation and change log describe the evidence behind the exhibit and the portable tool.

[Documentation](https://andrew-goad.github.io/enterprise-reconciliation-reporting/documentation.html) · [Full CDS replay procedures](https://andrew-goad.github.io/enterprise-reconciliation-reporting/START_HERE.md) · [Business requirements](https://andrew-goad.github.io/enterprise-reconciliation-reporting/BUSINESS_REQUIREMENTS.md) · [Validation](https://andrew-goad.github.io/enterprise-reconciliation-reporting/VALIDATION.md) · [Change log](https://andrew-goad.github.io/enterprise-reconciliation-reporting/CHANGELOG.md) · [Plain-text run procedures](https://andrew-goad.github.io/enterprise-reconciliation-reporting/RUN_PROCEDURES.md)


## Examine cases near a cutoff

In the complete campaign kit, open `campaign.html`, choose a strategy comparison and select **Borderline decisions** in the application explorer. The filter works offline. Follow a qualifying application to its recorded values and the named decision rule. The study guide explains the search population, precision, alternative decisions and commands for reproducing the results. The guide is in `CUTOFF_CASES.md` in the complete kit.

## Reproduce the CDS engine quality audit

Extract `CDS_Campaign_Reconciliation.zip`. Open PowerShell in the extracted top-level folder. Use Python 3.10 or newer and the pinned CDS checkout described in the full kit’s START_HERE.md ([online guide](https://andrew-goad.github.io/enterprise-reconciliation-reporting/START_HERE.md)) at revision `ebd2b8e57f26d5ecc879690c1f513e347ce013dc`. The example assumes that checkout is a sibling folder named `cds-source`. This particular test uses Python’s standard library and reads the archived inputs.

```powershell
python -B reproduction/audit/audit_cds_rounding.py ../cds-source --verify
```

The original product increments yielded zero feasible amounts among the 2,219 failed counteroffers. A $100 fallback yielded 65 within the original limits. Omit `--verify` to print the receipt, which includes the input hashes, affected-ID digest, simulated principal, modeled expected loss and a worked application. In a repository checkout, run the same command from `campaign/` and supply the path to your CDS checkout.

In the extracted full kit, open `campaign-insights.html#engine-quality` and `reproduction/audit/cds_rounding_quality.json`. Online, [read the decision-engine audit](https://andrew-goad.github.io/enterprise-reconciliation-reporting/campaign-insights.html#engine-quality) or [inspect its saved evidence](https://andrew-goad.github.io/enterprise-reconciliation-reporting/reproduction/audit/cds_rounding_quality.json).

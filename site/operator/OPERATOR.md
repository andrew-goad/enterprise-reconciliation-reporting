# Reconcile your own files

Andrew used this tool for SAS dataset reconciliation. Compare two snapshots at the same grain, such as one application in each policy run. This command runs locally with Python 3.10 or later and reads each input using the format selected for that side. The new report, all CSVs and the temporary database stay on the computer that runs the command. The separate CDS campaign replay uses the archived synthetic simulator data.

## Start with two SAS datasets

Andrew used the original reconciliation macro with SAS datasets. In SAS, a table has a library and member name, such as WORK.A. You can pass two existing tables directly to the macro.

[Download the native SAS review kit](../native-sas-review.zip). Extract the ZIP and open START_NATIVE_REVIEW.md. In a fresh licensed SAS 9.4 session, submit src/enterprise_reconciliation_diagnostic.sas before running the example below. To qualify the proposed corrections, run tests/native_candidate_acceptance.sas as directed and retain the SAS log and output. Independent execution in licensed SAS is still pending.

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

## Try the portable sample

From the extracted kit's main directory in PowerShell:

```powershell
py -3.12 operator/reconcile.py --baseline operator/example/baseline.csv --challenger operator/example/challenger.csv --config operator/example/config.json --output ../my-reconciliation
Start-Process ../my-reconciliation/report.html
```

Use `python3` on macOS or Linux in place of `py -3.12`. If Python is not yet installed, download [Python](https://www.python.org/downloads/) and check the installation with `py -3.12 --version` or `python3 --version`. No SAS installation, credentials, network connection or additional packages are required to run the example. A recent browser displays the report. If the results directory exists, choose another name. The parent directory must exist.

The example contains six records per side. Five match, two change decision, one keeps its category with a different amount and two retain every tracked value. The two remaining keys occur on just one side each. All five observed decision pairings have their own narrative and downloadable rows. Seven changed field cells belong to the three changed matched applications. The changed run ID contributes zero to these figures.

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

[Original SAS inputs and qualification scope](../INPUT_SCOPE.md)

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

### Compare records identified by a timestamp

If the account and timestamp together identify a transaction, put both fields in `keys`. Two distinct times then produce one record on each side. If a stable transaction ID identifies the record and the time can change, put the ID in `keys` and the timestamp in `fields`. The same pair then produces one matched record with a field change.

For example, a SAS transaction at `12:00:00.250000` and another at `12:00:00.750000` may both display as noon. The operator reads the underlying seconds for recognized SAS date, time and datetime formats. For an XPORT timestamp it also checks that the numeric reader retained the stored precision. An unsupported timestamp stops the run and identifies the affected field.

Excel numeric dates use the workbook’s calendar and the day fraction saved in the worksheet. A displayed time of noon can retain a fraction shorter than a millisecond. For example, the stored serial `45554.50000000116` becomes `2024-09-19T12:00:00.000100224`. A literal text value stays exactly as supplied. When two systems store different precisions, agree on the intended unit before preparing the inputs. If your source system defines the authoritative event time, export its ISO text directly on both sides. Retain both source files and record any agreed rounding in the run evidence.

To repeat the timestamp checks in the extracted kit, install the Excel and SAS readers above and run this command from the directory containing `operator`.

```powershell
py -3.12 -m unittest discover -s operator -p test_temporal_precision.py -v
```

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

When a group includes changed records, use **Inspect a changed record** to read both source values in the HTML. The report selects the first changed key in its normal key order. A group can contain several changed records. Open the linked group CSV to reconcile the entire amount. If another record represents the leading reason pair, you can also inspect that record. In an all-stable group, inspect the representative. For example, `Approve[trailing space]` identifies the last character of a decision label in an exact-text comparison. The downloadable data preserve the original characters.

## Prepare a second comparison

Choose two datasets with column names and one row per record. Their formats may differ. Retain the original input files and the configuration with each output. Use a new output folder per run. For an account-and-month comparison, add account and month as two key components. A change in either component produces an unmatched record unless an external, verified crosswalk resolves it.

Copy the supplied config.json and change the values to the headers in your own files. A string maps the same name on each side. A mapping with *name*, *baseline* and *challenger* fields supports different source headers. Field and decision names are case-sensitive. Each source column may appear in only one role.

| Setting | Meaning |
| --- | --- |
| keys | One or more nonblank uniquely identifying columns. Leading zeros, spaces and case are preserved. |
| decision | The categorical outcome to compare. Each input record must have a nonblank decision. The tool accepts your own labels. Map equivalent category values to one vocabulary before comparison if needed. |
| fields | Additional fields to test. Each string is compared as exact text. Set *type* to *decimal* for numerical equality across different spellings such as 15000.0 and 15000.00. |
| amount_field | Optional name of a declared decimal field denominated in the same unit on both sides and representable to whole cents. The report counts missing amounts separately, sums observed values and computes a change among records where both amounts exist. For finer-grained rates use an ordinary decimal field. |
| reason_field | Optional name of a declared text field. Each group reports the most frequent pair of recorded reasons. When several tie, the report gives the tie count and one example using a deterministic order. |
| exclude | Optional source metadata, such as execution ID and timestamp. Explicit exclusions and any other unconfigured input columns are listed in summary.json. Only declared output fields are compared. |
| null_values | Optional list of exact tokens which should count as missing. An empty cell always means missing. Text and keys retain case and spacing. A literal zero is distinct from missing. Decimal inputs accept digits, an optional sign and a decimal point. Use base-10 notation without grouping separators or currency symbols. |

To launch a personal run, substitute your own dataset paths, configuration and destination. For example:

```powershell
py -3.12 operator/reconcile.py --baseline "C:/analysis/prior.csv" --challenger "C:/analysis/current.csv" --config "C:/analysis/config.json" --output "C:/analysis/reconciliation-01"
```

## Read and reproduce the output

Start with **report.html**. The top of the report shows how many records matched and how many occurred on one side. Select a decision pairing to see its narrative, changed field counts, an actual contributing record and a link to all records in that pairing.

| File | Grain and purpose |
| --- | --- |
| summary.json | Run-level input and configuration hashes, per-side header coverage, match counts and status. |
| decision_groups.csv | One observed baseline/challenger decision pairing per row, including baseline-group denominator, field-stable count, top recorded reason, amount totals and an example key. No row means the pairing was unobserved. |
| applications.csv | One row for each key in either source. Matched rows carry change flags and the complete baseline and challenger tracked values. One-sided rows keep their source values without change flags. |
| field_changes.csv | One record per actual changed matched field, with both original values. |
| groups/group-*.csv | The underlying matched applications for one pairing, linked from the HTML. |

Within each pairing, missing values do not contribute to a side's amount total. A total is empty if no amount was recorded. A zero total backed by populated zeros is preserved. A change from an empty amount to zero is included in the count of newly populated amounts. The tool does not infer who gained an offer from an amount being populated, or independently certify the recorded reason. Those interpretations require domain-specific definitions and evidence.

If the key is missing or duplicated, a required column is absent, or source values cannot be read as configured, the command exits nonzero and reports the issue. The incomplete result is discarded. An unmatched record is visible in a completed report. With no matches, the report labels the comparison accordingly. Exit code zero denotes successful construction of the report. Match coverage, changes and application of any policy must be assessed separately. A fresh output name is required, and writes are staged before the result is installed.

### How to test the explanation on your own data

1. Keep the original decision inputs and the rule version used on each side. Check whether the population or inputs changed at the same time as the rule.
2. Pick one decision group and one contributing record. Reproduce the old and new outcomes from the applicable policy before trying to explain their difference.
3. Change one setting at a time on the same inputs. If no single change reproduces the new result, test the relevant settings together and keep the successful combinations.
4. Repeat across all matched records. Count the supported explanations within each decision group and reconcile them to the portfolio. Mark unresolved records for review.

Scratch space for the temporary SQLite database and output CSVs is needed on the output volume. Data for individual applications is indexed on disk. Memory use depends on the number of distinct decision and reason combinations, so choose a categorical decision and reason. The detailed member files repeat matched rows for direct access. Delimited input preserves source text. Typed spreadsheet, database and SAS readers use their documented value representations. Open numeric identifiers as text when importing to a spreadsheet.

### Export the application and its policy explanation

To audit the archived CDS campaign, use the full kit and its pinned CDS checkout. From the extracted kit, choose an existing parent directory for fresh results. The optional explanation export keeps all 40 standard reconciliation columns and appends 11 shared source measurements, the replayed policy rule, its explanation and the scope of that evidence.

```powershell
py -3.12 export_applications.py ../cds-source --group CG02 --with-policy-explanation --output ../campaign-results/cg02-policy.csv
```

Use --application APP-00000011 alongside --group CG02 for one case. Add --changed-only to restrict the result to applications with at least one changed business output. Use --all-pairs in place of --group CG02 to export all twenty comparisons. The CDS policy replay uses the bundled strategy rules. For a reader’s own datasets, retain the relevant rule versions and source inputs to perform an equivalent check.

The original Enterprise Reconciliation Reporting SAS macro and its separate qualification procedure are documented elsewhere in the kit. This Python operator is a standalone implementation.

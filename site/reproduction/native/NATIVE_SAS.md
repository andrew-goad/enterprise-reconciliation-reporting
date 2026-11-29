# Qualify the SAS program against the full campaign

The campaign explorer replays public, synthetic CDS decisions. The complete lookup preserves 1,950,000 decisions across 39 runs, including ten outcome/terms/reason fields and eleven source fields. The 20 registered policy pairs use 31 of those runs. The wider retained **sample** includes 49 columns and 13,583 rows. The original Windows full-export receipt records a 1,320,797,790-byte CSV with SHA-256 `a7cffc86ce37bfc8dfdbb66bab94f941296a5553aa7d0b363b1a91487a12815e`. That full CSV was intentionally kept outside the public Git repository. The upstream guide and read-only SQL explain how its owner can re-export those columns from the original database. Some archive columns are identifiers, input fields or redundant flags.

[Original campaign export guide](https://github.com/andrew-goad/credit_decisioning_strategy/blob/ebd2b8e57f26d5ecc879690c1f513e347ce013dc/publication/full_lookup/FULL_CAMPAIGN_EXPORT.md) · [Historical source selection](https://github.com/andrew-goad/credit_decisioning_strategy/blob/ebd2b8e57f26d5ecc879690c1f513e347ce013dc/publication/full_lookup/export_original_campaign.sql)

## Run a repaired native macro on the 20 policy comparisons

This optional adapter checks the public lookup's ten recorded policy outputs. The macro receives only **application_id plus those ten fields** after the appropriate run and source population are selected. The preparation record retains both execution identities and the source scenario for every pair. Thresholds are zero for this comparison of stored, like-for-like outputs. A missing approved amount for a manual review and a zero on decline encode different decisions.

Use Python 3.10 or newer, Git, and a licensed SAS 9.4 batch installation. The preparation stage uses only the Python standard library. The licensed SAS process runs the exact candidate file selected by the operator. The earlier macro audit identifies compilation, output-libref and missing-value defects in public revision `a6f8c2d`. The signed-off native qualification is still open.

From the extracted package's native adapter folder, in PowerShell:

```powershell
git clone https://github.com/andrew-goad/credit_decisioning_strategy.git cds-source
git -C cds-source checkout --detach ebd2b8e57f26d5ecc879690c1f513e347ce013dc
py -3.12 .\prepare_native.py .\cds-source .\prepared-full
$env:ERR_RUN_ROOT = (Resolve-Path .\prepared-full).Path
$env:ERR_MACRO_FILE = (Resolve-Path 'C:\Reconciliation\candidate\enterprise_reconciliation_diagnostic.sas').Path
Get-FileHash -Algorithm SHA256 $env:ERR_MACRO_FILE | Out-File (Join-Path $env:ERR_RUN_ROOT 'candidate-sha256.txt')
& sas.exe -sysin (Join-Path $env:ERR_RUN_ROOT 'qualify_campaign.sas') -log (Join-Path $env:ERR_RUN_ROOT 'native.log')
if ($LASTEXITCODE -ne 0) { throw 'Native SAS process failed. Inspect native.log.' }
$verified = @(Select-String -Path (Join-Path $env:ERR_RUN_ROOT 'native.log') -Pattern '^NOTE: CAMPAIGN PAIR VERIFIED (CG\d\d) ')
$expectedPairs = @((Get-Content (Join-Path $env:ERR_RUN_ROOT 'preparation.json') -Raw | ConvertFrom-Json).groups.PSObject.Properties.Name | Sort-Object)
$actualPairs = @($verified | ForEach-Object { $_.Matches[0].Groups[1].Value } | Sort-Object)
if ($verified.Count -ne $expectedPairs.Count -or (Compare-Object $expectedPairs $actualPairs)) { throw 'Missing or duplicate native pair acceptance messages.' }
```

Substitute the actual candidate source and SAS executable paths. Keep the generated directory and normal SAS WORK on volumes with enough free space for the full execution. For a bounded first run, create a separate output directory with `--group CG02`. The script accepts a repeated `--group` option and never overwrites an existing prep directory.

Preparation verifies the pinned manifest digest, every compressed shard, sequential complete application IDs, registered pairings, common source identity and exported field schema. It emits one typed CSV per selected run, one sparse expected change-bitmask file per pair, execution provenance, and a pair-specific output directory. The SAS program checks 50,000 consecutively keyed rows per side and submits the ten native columns to the supplied macro. It verifies each emitted before/after value against the corresponding input, rejects duplicate reported cells and compares the complete set of differing application-field pairs with the independent expected masks. The masks also cover the negative case in which no output fields changed. Before issuing a pair verification, the driver now requires the producer's final `SUCCESS`, a fresh nonblank return token and exactly one installed receipt. It matches the token, source tables, business key, both input counts, matched count and actual number of discrepancy rows. Reusing an earlier pair's token stops the batch. A verified log line includes the installed run ID. The native macro's own output datasets remain in each pair's results folder.

All twenty pair preparations were exercised in this review. A licensed native SAS runtime was unavailable. Reading the full database schema or validating source fields outside the public full lookup requires the appropriate exported data and a deliberately extended field contract.


## Check how a failed publication is handled

From this adapter's directory, point to the unmodified candidate macro and use a new output directory. The controls use synthetic 50,000-row files with one known changed cell. They leave all campaign data untouched.

```powershell
py -3.12 .\qualification_receipt_controls.py $env:ERR_MACRO_FILE .\receipt-controls --sas 'C:\Program Files\SASHome\SASFoundation\9.4\sas.exe'
if ($LASTEXITCODE -ne 0) { throw 'Inspect receipt-controls and its native logs.' }
```

The genuine producer must verify its pair. Seven altered producer copies test a rejected final status, a blank return token, a missing receipt, a mismatched token, an extra receipt row, incorrect counts and a token reused across two pairs. Each altered copy must halt at the expected check. Save the eight batch logs and `results.json`. Omitting `--sas` prepares the control inputs and modified copies only. Use a new output directory for licensed execution.

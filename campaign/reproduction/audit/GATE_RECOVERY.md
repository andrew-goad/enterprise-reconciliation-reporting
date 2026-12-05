# How the campaign's missing policy inputs were verified

The original lookup retains 11 application fields for each source scenario. Four additional fields determine whether some policy branches apply. The Python replay reconstructs utilization, 12-month delinquency count, the major derogatory flag and the bankruptcy flag from Module 1's deterministic SQL. It uses the archived score band for the actual scenario. Across the 19 scenarios, one application can have several different score bands.

The source is the CDS repository at revision `ebd2b8e57f26d5ecc879690c1f513e347ce013dc`. The source scripts verify the SQL, registry, samples and lookup identifiers by SHA-256. [CDS source revision](https://github.com/andrew-goad/credit_decisioning_strategy/tree/ebd2b8e57f26d5ecc879690c1f513e347ce013dc)

## Check the original records

The public checkout contains a 50,000-row full baseline and 500 original records for each of 19 scenarios. Every available record agreed on all four policy inputs. A separate owner-retained May 7 CSV supplied 100,000 observations across the baseline and rate-up scenarios. Together the three original files contained 108,500 distinct application/scenario keys. Each matched all 11 archived lookup fields. The May 7 file is optional for the public procedure.

Run from this directory, replacing the checkout and output locations with local paths. Choose a fresh output filename.

```powershell
python verify_gate_recovery.py --cds-root "C:/projects/credit_decisioning_strategy" --output original-input-check.json
```

## Check every scenario in PostgreSQL

Install PostgreSQL 16 with the server tools, including `postgres` and `initdb`. Python 3.10 or newer runs the checks without additional packages. Supply the directory containing those two programs. The procedure creates a temporary database cluster and runs the pinned seed expressions and borrower-profile SQL against every distinct application/score-band combination present in the original lookup. It completed on Linux with PostgreSQL 16.2.

```powershell
python verify_native_gate_fields.py --cds-root "C:/projects/credit_decisioning_strategy" --postgres-bin "C:/Program Files/PostgreSQL/16/bin" --output native-gate-check.json
```

All 106,129 distinct combinations agreed. They cover the four policy inputs on 950,000 original scenario observations, with 50,000 applications in each of 19 scenarios. [Original controls](gate_recovery_original_controls.json) · [Native SQL results](gate_recovery_native.json)

## Recreate the full inputs

The run registry identifies the 19 actual source scenario names. The SQL provides their baseline settings. The curated [numeric scenario fixture](scenario_settings.json) supplies the same score mixes, product mixes, exposure bounds and severity settings previously extracted by the pinned reconstruction parser. It contains 15 named mappings: 12 nonempty mappings with 60 numeric values, plus three empty mappings that retain SQL defaults. The three rate shifts and BASELINE_V2 still follow the existing code paths.

The fixture was compared exactly with the original parser output before replacing its full-conversation dependency. [Fixture scope and provenance](SCENARIO_SETTINGS.md) records that distinction. Historical planning included candidate values, so the native verifier must still reconcile every rebuilt scenario to the original export. The prior native results below are retained; this fixture extraction is not a new PostgreSQL run.

Allow about 1 GB of temporary disk space and specify an output directory that does not yet exist. Once its isolated database work completes, the generator leaves approximately 400 MB of plain CSVs. The verifier supplies the pass/fail check using the archived campaign values.

```powershell
python regenerate_module1_inputs.py --cds-root "C:/projects/credit_decisioning_strategy" --postgres-bin "C:/Program Files/PostgreSQL/16/bin" --output generated-cds-inputs
python verify_gate_recovery.py --cds-root "C:/projects/credit_decisioning_strategy" --generated generated-cds-inputs --output full-input-check.json
```

All 19 regenerated tables contained 50,000 distinct, ordered application IDs and 59 columns. The 11 original lookup fields and the four policy fields agreed on every application in every scenario. The verifier also checked each original business field available in the full reference records and each original archive sample. It excluded run timestamps and extraction labels from those comparisons. [Full-source reconciliation](gate_recovery_full_native.json)

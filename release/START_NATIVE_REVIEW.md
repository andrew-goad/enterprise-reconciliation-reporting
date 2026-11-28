# Review the native SAS candidate

The workflow compares two named SAS data sets through their assigned libraries. Start with synthetic inputs in a fresh SAS 9.4 session. Record the SAS release, maintenance level, host, submitted code, generated tables, SAS log and return code.

1. Extract this ZIP with subdirectories intact and open its root as the working directory. Read `NATIVE_SAS_CANDIDATE.md` for the changes, remaining limitations, and acceptance expectations.
2. Inspect `src/enterprise_reconciliation_diagnostic.sas` and `tests/native_candidate_acceptance.sas`. Follow the batch procedure documented in the candidate notes. Preserve the outputs before running another test.
3. Match each acceptance check to its recorded evidence. Verify the two-table example with library/member names, the intended matched key denominator and the actual before/after values. A source-level check can identify a defect before execution. Only a completed licensed run can qualify native execution.
4. After qualification, use the documented call with your own two SAS tables and a specified composite or single key. Confirm that the output-library selection, formatting and configured comparisons match your environment.

The `docs/` job aids and `tests/reconciliation_uat_validation.sas` are retained historical reference materials. The proposed qualification uses `tests/native_candidate_acceptance.sas`. The source-only receipt is `validation/native_candidate_source.json`.

The Python operator in the separate portable starter reads SAS transport and dataset files locally. Its test results establish the behavior of that reader. They are separate from native SAS acceptance.

# Release review scope

The release brings together Andrew Goad's original SAS reconciliation workflow, a portable operator for comparing two keyed datasets and a worked credit-strategy campaign. The v1.1.3 portable operator verifies the stored and decoded observation counts for Version 8 SAS transport files that declare their population. The portable report shows a changed record when a group contains changes, alongside a separate representative for its leading reason when appropriate. It makes significant whitespace visible during review. The v1.1.0 decision-quality exhibit and archived calculations carry forward.

## Choose a starting point

| If you want to… | Open after extraction |
| --- | --- |
| Explore why recorded decisions changed | `index.html`. CG02 opens first. Select a decision group and an application to inspect the measured policy change. |
| Compare your own inputs | `run-your-own.html`. The operator supports a different source format on each side. Start in a new directory. |
| Examine the native SAS candidate | `native-sas-review.zip`. Read its native acceptance instructions and run the tests in a licensed SAS session before relying on it. |
| Investigate an application close to a policy limit | The **Borderline decisions** filter in `campaign.html` and `CUTOFF_CASES.md`. Compare the archived policy with one change to its setting. |
| Read the full-campaign findings | `campaign-insights.html` and `Campaign_Insights.csv`. They reconcile all 20 matched strategy pairs against source decisions and offered amounts. |
| Audit the recorded study | `START_HERE.md`, `BUSINESS_REQUIREMENTS.md`, `VALIDATION.md`, `CHANGELOG.md` and the scripts under `reproduction/`. |

The portable operator is a Python implementation with independent input and outcome checks. Its SAS7BDAT and XPORT reader checks exercise the portable reader. The native SAS macro has a separate execution and qualification record. The historical Power BI handoff has a separately captured refresh limitation.

## Release identity

The historical public SAS source is pinned to commit `a6f8c2dfeefe24b0489094b5e619fc48fdf7b272`. The CDS source inputs are pinned to `ebd2b8e57f26d5ecc879690c1f513e347ce013dc`. The sealed private reference study has SHA-256 `8eb82bcd62c3adba59bb5df82c7dcaf8c3a0eb6f02aeb93ad73974af892d2efe`. Open the website to use the hosted explorer, or extract the full kit and open index.html to work offline.

The checksums alongside the release verify the downloadable files. The manifest inside each ZIP identifies its contents. The repository's `release/build_release.py` rebuilds the release assets from its source tree.

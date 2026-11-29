# Rebuild and check the release

Use a clean extraction of the candidate repository. Preserve text line endings and binary inputs exactly. A later Git checkout can be created with `git -c core.autocrlf=false clone` and the repository URL. The asset builder requires Python 3.10 or newer with its standard library. The independent audit records the exact Python and zlib runtime used to create the draft ZIPs. Exact compressed bytes may change with a different deflate implementation.

From the root of the candidate repository, choose a new output folder and run the following PowerShell commands.

```powershell
py -3.12 release/build_release.py --repo . --output ../review-release-assets
py -3.12 scripts/build_pages.py --campaign campaign --assets ../review-release-assets --output ../reconstructed-site
py -3.12 release/verify_release.py ../review-release-assets --repo . --site ../reconstructed-site --output ../release-identity.json
py -3.12 release/test_site_integrity.py --repo . --assets ../review-release-assets
py -3.12 release/test_engine_quality_gate.py --assets ../review-release-assets
Get-FileHash -Algorithm SHA256 ../review-release-assets/CDS_Campaign_Reconciliation.zip
```

The builder uses fixed ZIP metadata, deterministic member ordering, the candidate's native source, and its portable and campaign source trees. The checker reconciles every top-level digest and every nested member. It extracts the full campaign ZIP into an empty directory and checks the decision-quality exhibit against the evidence in that download. The checker comes from the candidate repository and must match the copy shipped inside the ZIP. The `decision_quality` receipt identifies both reader copies, the checker digest and the number of altered claims rejected by the exhibit checker. This step also runs when the assets folder is the only argument.

With both `--repo` and `--site`, the checker also assembles a fresh site and compares every relative filename and digest against both the staged and tracked sites. The receipt records the number of files and a SHA-256 digest of the sorted file manifest. The rewritten run guide uses explicit LF line endings on all platforms.

## Verify the approved v1.1.0 exhibit

The ordinary release command reads the raw bytes of both campaign exhibits directly from the complete ZIP and compares their SHA-256 values with the independently approved edition recorded in `release/verify_release.py`. This applies even when you supply only the assets folder. The passing receipt records the approved digests. A mismatch names the affected reading file and leaves any prior passing receipt intact.

| File inside the complete ZIP | Independently approved SHA-256 |
| --- | --- |
| `campaign-insights.html` | `12ea2869fe06227d75818d8a0987277e387fffca069eed014a239fe79fe1a035` |
| `CAMPAIGN_FINDINGS.md` | `1449bd4f85af06f59fa8e61565886c55417a76ee83fc7e83fd4ddacfbc6996c8` |

The build regenerates its ordinary checksum manifests. The editorial digests are maintained separately. Even a line-ending change creates a different edition. For an intended edit, review the rendered HTML and Markdown against the archived decisions, record approval for those exact bytes, then update the two reviewed digests and this table as appropriate. A routine rebuild must never replace the approved digests.

The two regression commands use temporary copies. The first tests changes to the membership and content of Pages. The second exercises resealed downloads with changed borrower claims or a substituted checker. Its CG06 cases reverse which policy declined the 2,219 applications and broaden the $100 fallback to offers that already sized successfully. It tests each change in HTML alone, Markdown alone and both. Every altered download must fail the ordinary release check and preserve the last good receipt.

Use `--sync-campaign` only when assembling a new reviewed candidate that changes the generated campaign manifests or nested ZIPs. Build into a new output directory. The Pages command above copies the downloads into the rebuilt site. To check the staged site already included in the repository, repeat the verification command with `--site site`. The outer campaign ZIP cannot contain itself. Its download from the extracted run guide points to the proposed hosted address, while all interactive campaign exhibits work from the extracted directory.

To exercise the SAS input gate, install `pyreadstat==1.3.2` under Python 3.12, then run `python operator/test_sas_inputs.py` from each extracted portable kit. The test uses the shipped six-account transport and temporary copies.

The v1.1.3 release notes identify the operator downloads. GitHub also offers an automatic source archive of the tagged repository. The campaign, starter and native review ZIPs each carry the project license.

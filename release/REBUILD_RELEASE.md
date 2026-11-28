# Rebuild and check the release

Use a clean extraction of the candidate repository. Preserve text line endings and binary inputs exactly. A later Git checkout can be created with `git -c core.autocrlf=false clone` and the repository URL. The asset builder requires Python 3.10 or newer with its standard library. The independent audit records the exact Python and zlib runtime used to create the draft ZIPs. Exact compressed bytes may change with a different deflate implementation.

From the root of the candidate repository, choose a new output folder and run the following PowerShell commands.

```powershell
py -3.12 release/build_release.py --repo . --output ../review-release-assets
py -3.12 scripts/build_pages.py --campaign campaign --assets ../review-release-assets --output ../reconstructed-site
py -3.12 release/verify_release.py ../review-release-assets --repo . --site ../reconstructed-site --output ../release-identity.json
py -3.12 release/test_site_integrity.py --repo . --assets ../review-release-assets
Get-FileHash -Algorithm SHA256 ../review-release-assets/CDS_Campaign_Reconciliation.zip
```

The builder uses fixed ZIP metadata, deterministic member ordering, the candidate's native source, and its portable and campaign source trees. The checker reconciles every top-level digest and every nested member, then compares the assets with the repository and Pages downloads. With both `--repo` and `--site`, it also assembles a fresh site and compares every relative filename and file digest against both the staged and tracked sites. The receipt records the number of files and a SHA-256 digest of the sorted file manifest. The rewritten run guide uses explicit LF line endings on all platforms. The last Python command exercises the verifier on disposable site copies with altered guide bytes, a missing guide and an extra page.

Use `--sync-campaign` only when assembling a new reviewed candidate that changes the generated campaign manifests or nested ZIPs. Build into a new output directory. The Pages command above copies the downloads into the rebuilt site. To check the staged site already included in the repository, repeat the verification command with `--site site`. The outer campaign ZIP cannot contain itself. Its download from the extracted run guide points to the proposed hosted address, while all interactive campaign exhibits work from the extracted directory.

GitHub release notes are staged separately. The release is proposed as v1.1.0 and requires the owner's independent audit and publication decision. A GitHub source-code ZIP would be a snapshot of the repository, distinct from these downloadable release assets.

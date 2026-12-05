# Curated Module 1 reconstruction settings

The optional reconstruction reads `scenario_settings.json` instead of opening a full working-conversation export. The fixture contains only the numeric settings required by the existing parser and source identity metadata. It does not contain conversation prose, messages or a transcript link.

## Exact scope

- **15 named mappings:** 12 nonempty mappings with **60 numeric string values**, and three empty mappings that preserve the SQL defaults.
- The settings cover score mixes, product mixes, exposure limits and loss-given-default severity.
- The existing three rate-shift overrides and the `BASELINE_V2` branch are unchanged in `regenerate_module1_inputs.py`.
- `EXPOSURE_BASELINE_REFERENCE` has five explicit values; the other three baseline family mappings are empty.
- Fixture SHA-256: `00c0eba4e02e4c861ca4bad693c2d6ae41eee289db3f5bb20dae72f2f1e9f557`.

## Provenance and limits

The values come from the retained CDS Module 1 scenario settings. Their source is identified by SHA-256 `7c28f4929769f1b2035c3c447b0ec9dbf69a5b9aa43064d4f68038503d413173`. Exact original file location, revision and parser are retained in the private edition-review evidence; the reader and reproduction command require only this curated fixture.

The curated fixture was extracted with that original parser. All 15 mappings, all 60 values and all three empty mappings were compared exactly before replacing the input reader. The private review retains the original file identity, parser and extraction result. Only the numeric fixture is part of the new proposed reader/run path.

This proves equivalence of the settings loaded by the program. It does **not** constitute a new PostgreSQL reconstruction or new native-engine qualification. The original [full-source verification result](gate_recovery_full_native.json) and [original-input controls](gate_recovery_original_controls.json) remain unchanged, with their recorded provenance.

## Reproduce

Use [GATE_RECOVERY.md](GATE_RECOVERY.md) for the complete commands and expected source reconciliation. The reconstruction checks the fixture, SQL and registry identities. Native execution requires the specified PostgreSQL 16 tools and an isolated writable output directory. It still has to reproduce all original scenario observations before a new native acceptance can be claimed.

For a quick source-level inspection without starting PostgreSQL, run from this directory:

```sh
python3 -c "from regenerate_module1_inputs import numeric_settings; s=numeric_settings(); print(len(s), sum(len(v) for v in s.values()))"
```

The expected output is `15 60`.

"""Exercise the Pages packaging gate on a prepared candidate and its sealed assets.

python -B release/test_site_integrity.py --repo . --assets ../review-release-assets
"""
import argparse
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch


def load(path):
    spec = spec_from_file_location(path.stem, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def run(repo, assets):
    builder = load(repo / "scripts/build_pages.py")
    verifier = load(repo / "release/verify_release.py")
    write_text = Path.write_text

    def windows_text(path, data, encoding=None, errors=None, newline=None):
        return write_text(path, data, encoding=encoding, errors=errors,
                          newline="\r\n" if newline is None else newline)

    passed = []
    with TemporaryDirectory() as tmp:
        site = Path(tmp) / "staged"
        with patch.object(Path, "write_text", windows_text):
            builder.assemble(repo / "campaign", assets, site)
        receipt = verifier.check_release(assets, repo, site)
        assert receipt["complete_site"]["files"] == len(verifier.site_inventory(site))
        passed.append("Windows text default emulated on Linux or host, entire tree unchanged")

        guide = site / "run-your-own.html"
        original = guide.read_bytes()
        extra = site / "unused-page.html"
        corruptions = [
            ("different guide bytes", guide, lambda: guide.write_bytes(original + b"\n")),
            ("missing guide", guide, guide.unlink),
            ("unexpected page", extra, lambda: extra.write_bytes(b"extra")),
        ]
        for description, target, corrupt in corruptions:
            corrupt()
            try:
                verifier.check_release(assets, repo, site)
            except ValueError as exc:
                assert "Pages tree differs" in str(exc) and target.name in str(exc), str(exc)
                passed.append(description + " rejected")
            else:
                raise AssertionError("Invalid Pages tree accepted: " + description)
            finally:
                if target == guide:
                    guide.write_bytes(original)
                else:
                    target.unlink()
        assert verifier.site_inventory(site) == verifier.site_inventory(repo / "site")
    return {"result": "pass", "checks": passed, "complete_site": receipt["complete_site"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(run(args.repo.resolve(), args.assets.resolve()), indent=2))

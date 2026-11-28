"""Read one real SAS data set or a one-member XPORT v5/v8 transport using optional pyreadstat."""
from contextlib import contextmanager
from datetime import date, datetime, time
from decimal import Decimal
import hashlib
import math
from pathlib import Path
import re
import tempfile

READ_ROWS = 20000
BLOCK = 80 * 8192
XPT_RECORD = b"HEADER RECORD*******"
XPT_MEMBER = (XPT_RECORD + b"MEMBER  HEADER RECORD!!!!!!!", XPT_RECORD + b"MEMBV8  HEADER RECORD!!!!!!!")


def _snapshot(source, snapshot):
    digest = hashlib.sha256()
    with source.open("rb") as original, snapshot.open("xb") as target:
        for block in iter(lambda: original.read(BLOCK), b""):
            digest.update(block)
            target.write(block)
    return digest.hexdigest()


def _transport_version(path):
    # Transport files have fixed 80-byte physical records. Check all member headers
    # before asking a single-table reader for rows, including concatenated libraries.
    count = 0
    with path.open("rb") as stream:
        signature = stream.read(80)
        stream.seek(0)
        versions = {b"LIBRARY ": 5, b"LIBV8   ": 8}
        if not signature.startswith(XPT_RECORD) or signature[20:28] not in versions:
            raise ValueError("Expected a classic SAS XPORT v5 or v8 LIBRARY header")
        for data in iter(lambda: stream.read(BLOCK), b""):
            if len(data) % 80:
                raise ValueError("Truncated XPORT file: physical records must be 80 bytes")
            pos = 0
            while (pos := data.find(XPT_RECORD, pos)) >= 0:
                if pos % 80 == 0 and data.startswith(XPT_MEMBER, pos):
                    count += 1
                pos += len(XPT_RECORD)
    if count != 1:
        raise ValueError(f"XPORT contains {count} member headers. Supply a transport containing exactly one table.")
    return versions[signature[20:28]]


def _render(value, key):
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, (date, datetime, time)):
        return value.isoformat()
    if isinstance(value, (int, float)):
        if not math.isfinite(value):
            raise ValueError("Non-finite SAS numeric value")
        if key and abs(value) >= 2**53:
            raise ValueError("A numeric SAS key reaches the exact-integer boundary. Supply the identifier as a character variable.")
        if isinstance(value, float) and value.is_integer():
            return str(int(value))
        return format(Decimal(str(value)), "f")
    raise ValueError(f"Unsupported SAS scalar type: {type(value).__name__}")


@contextmanager
def open_sas(path, fmt, selector, needed, keys):
    """Yield input names, (one-based observation, strings) rows, and source provenance."""
    try:
        import pyreadstat
        from pyreadstat._readstat_parser import PyreadstatError
    except ImportError as exc:
        raise ValueError("SAS files require pyreadstat. Install with: python -m pip install pyreadstat==1.3.2") from exc

    with tempfile.TemporaryDirectory(prefix="reconcile-sas-") as temp:
        copied = Path(temp) / ("snapshot." + fmt)
        checksum = _snapshot(path, copied)
        version = _transport_version(copied) if fmt == "xpt" else None
        read = pyreadstat.read_xport if fmt == "xpt" else pyreadstat.read_sas7bdat
        try:
            _, meta = read(str(copied), metadataonly=True, output_format="dict")
        except (pyreadstat.ReadstatError, PyreadstatError, UnicodeError, OverflowError) as exc:
            raise ValueError(f"Cannot read {fmt} metadata for {path.name}: {exc}") from exc
        header = meta.column_names
        member = (meta.table_name or "").strip()
        if selector is not None and (not member or selector.casefold() != member.casefold()):
            raise ValueError(f"SAS member {selector!r} does not match the stored member {member!r}")
        selected = [name for name in header if name in needed]
        for key in keys.intersection(header):
            key_format = (meta.original_variable_types.get(key) or "").strip().upper()
            is_numeric = meta.readstat_variable_types.get(key) != "string"
            if is_numeric and re.fullmatch(r"Z(?:[0-9]+(?:[.][0-9]*)?)?[.]?", key_format):
                raise ValueError(f"SAS numeric key {key!r} uses leading-zero display format {key_format}. Supply the intended identifier as a character variable.")
        info = {"format": fmt, "member": member, "sha256": checksum, "hash_scope": "whole source file",
                "reader": f"pyreadstat {pyreadstat.__version__}", "source_encoding": meta.file_encoding,
                "selected_sas_formats": {c: meta.original_variable_types.get(c) for c in selected}}
        if version is not None:
            info["xport_version"] = version

        def records():
            offset = 0
            chunk_size = READ_ROWS
            while selected:
                try:
                    columns, _ = read(str(copied), usecols=selected, row_offset=offset, row_limit=chunk_size,
                                      output_format="dict")
                except (pyreadstat.ReadstatError, PyreadstatError, UnicodeError, OverflowError) as exc:
                    raise ValueError(f"Cannot read {fmt} values for {path.name}: {exc}") from exc
                lengths = {len(columns[c]) for c in selected}
                if len(lengths) != 1:
                    raise ValueError("SAS reader returned inconsistent column lengths")
                length = lengths.pop()
                for i in range(length):
                    values = [_render(columns[c][i], c in keys) if c in needed else "" for c in header]
                    yield offset + i + 1, values
                offset += length
                if length < chunk_size:
                    break
            if meta.number_rows is not None and selected and offset != meta.number_rows:
                raise ValueError(f"SAS metadata declares {meta.number_rows} observations but {offset} were read")
        yield header, records(), info

"""Read one real SAS data set or a one-member XPORT v5/v8 transport using optional pyreadstat."""
from contextlib import contextmanager
from datetime import date, datetime, time
from decimal import Decimal
import hashlib
import math
from pathlib import Path
import re
import struct
import tempfile
from typing import NamedTuple

from temporal_values import SAS_EPOCH, temporal_text

READ_ROWS = 20000
BLOCK = 80 * 8192
XPT_RECORD = b"HEADER RECORD*******"
XPT_MEMBER = (XPT_RECORD + b"MEMBER  HEADER RECORD!!!!!!!", XPT_RECORD + b"MEMBV8  HEADER RECORD!!!!!!!")
XPT_OBS_V8 = XPT_RECORD + b"OBSV8   HEADER RECORD!!!!!!!"


class TransportLayout(NamedTuple):
    start: int
    width: int
    fields: dict
    declared_rows: int | None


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


def _v8_count(record):
    # OBSV8 stores the count in columns 49–63. Older writers also emit a
    # thirty-zero placeholder; a space-padded numeric zero is an explicit count.
    field = record[48:63].strip(b" ")
    if not field or record[48:78] == b"0" * 30:
        return None
    if not field.isdigit():
        raise ValueError("Invalid XPORT v8 observation count in the OBSV8 header")
    return int(field)


def _skip_transport_labels(stream, record):
    # A long label may itself contain header-looking text. Follow its stored
    # lengths to reach the actual OBSV8 record (SAS transport layout, Appendix 2).
    prefix = struct.Struct(">3H" if record[20:27] == b"LABELV8" else ">5H")
    for _ in range(int(record[48:53])):
        raw = stream.read(prefix.size)
        if len(raw) != prefix.size:
            raise ValueError("Truncated XPORT label descriptor")
        stream.seek(sum(prefix.unpack(raw)[1:]), 1)
    stream.seek((-stream.tell()) % 80, 1)


def _transport_layout(path, meta, *, counted_only=False):
    """Locate the observation area and its stored fields in a single-member transport."""
    with path.open("rb") as stream:
        descriptor_length = None
        descriptor_start = None
        for record in iter(lambda: stream.read(80), b""):
            if record.startswith(XPT_MEMBER):
                descriptor_length = int(record[74:78])
            elif record.startswith((XPT_RECORD + b"NAMESTR ", XPT_RECORD + b"NAMSTV8 ")):
                if descriptor_length not in (136, 140):
                    raise ValueError("Unsupported XPORT field descriptor length")
                descriptor_start = stream.tell()
                stream.seek(descriptor_length * len(meta.column_names), 1)
                stream.seek((-stream.tell()) % 80, 1)
            elif record.startswith((XPT_RECORD + b"LABELV8 ", XPT_RECORD + b"LABELV9 ")):
                _skip_transport_labels(stream, record)
            elif record.startswith((XPT_RECORD + b"OBS     HEADER RECORD!!!!!!!", XPT_OBS_V8)):
                if descriptor_start is None:
                    break
                declared = _v8_count(record) if record.startswith(XPT_OBS_V8) else None
                if counted_only and declared is None:
                    return None
                data_start = stream.tell()
                stream.seek(descriptor_start)
                offsets = {}
                width = 0
                for index, name in enumerate(meta.column_names, 1):
                    descriptor = stream.read(descriptor_length)
                    size = int.from_bytes(descriptor[4:6], "big")
                    pos = int.from_bytes(descriptor[84:88], "big")
                    ordinal = int.from_bytes(descriptor[6:8], "big")
                    if len(descriptor) != descriptor_length or size != meta.variable_storage_width[name] or ordinal != index:
                        raise ValueError(f"Cannot locate the stored XPORT value for field {name!r}")
                    offsets[name] = (pos, size)
                    width = max(width, pos + size)
                if width:
                    return TransportLayout(data_start, width, offsets, declared)
                break
    raise ValueError("Cannot identify the XPORT observation layout")


def _check_transport_extent(snapshot, source_name, layout):
    # XPORT observations are packed end-to-end. Only the final physical record
    # has blank padding. Losing an entire 80-byte block still leaves an aligned file.
    required = layout.declared_rows * layout.width
    available = snapshot.stat().st_size - layout.start
    context = f"XPORT v8 {source_name!r} declares {layout.declared_rows} observations of {layout.width} bytes"
    if available < required:
        raise ValueError(f"{context}, but only {available} data bytes remain "
                         f"(at most {available // layout.width} complete observations). Obtain a complete export.")
    padding = (-required) % 80
    if available != required + padding:
        raise ValueError(f"{context}, but extra physical records follow the declared data. Check the source export.")
    with snapshot.open("rb") as stream:
        stream.seek(layout.start + required)
        if stream.read(padding) != b" " * padding:
            raise ValueError(f"{context}, but non-padding bytes follow the declared data. Check the source export.")


def _verify_transport_temporals(path, layout, raw, start, count):
    # IBM-format transports can carry extra mantissa bits beyond the reader's binary64.
    # Detect that loss before accepting either a key or a tracked field.
    with path.open("rb") as stream:
        stream.seek(layout.start + start * layout.width)
        for i in range(count):
            row = stream.read(layout.width)
            if len(row) != layout.width:
                raise ValueError("Truncated XPORT observation")
            for name, column in raw.items():
                if column[i] is None:
                    continue
                pos, size = layout.fields[name]
                if not 2 <= size <= 8:
                    raise ValueError(f"Unsupported numeric storage width for XPORT field {name!r}")
                field = row[pos:pos + size]
                mantissa = int.from_bytes(field[1:].ljust(7, b"\x00"), "big")
                if field[0] & 128:
                    mantissa = -mantissa
                power = 4 * ((field[0] & 127) - 64) - 56
                numerator, denominator = column[i].as_integer_ratio()
                if (mantissa * denominator << max(0, power)) != (numerator << max(0, -power)):
                    raise ValueError(f"XPORT field {name!r}, observation {start+i+1}: stored timestamp exceeds reader precision. Supply verified ISO character text.")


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
        counted_layout = _transport_layout(copied, meta, counted_only=True) if version == 8 else None
        if counted_layout is not None:
            _check_transport_extent(copied, path.name, counted_layout)
            info["xport_declared_observations"] = counted_layout.declared_rows

        def records():
            offset = 0
            layout = counted_layout
            chunk_size = READ_ROWS
            while selected:
                try:
                    columns, _ = read(str(copied), usecols=selected, row_offset=offset, row_limit=chunk_size,
                                      output_format="dict")
                except (pyreadstat.ReadstatError, PyreadstatError, UnicodeError, OverflowError, ValueError) as exc:
                    # Diagnostics only on failure. Identify which selected value needs staging.
                    for c in selected:
                        try:
                            read(str(copied), usecols=[c], row_offset=offset, row_limit=chunk_size, output_format="dict")
                        except (pyreadstat.ReadstatError, PyreadstatError, UnicodeError, OverflowError, ValueError) as field_error:
                            raise ValueError(f"Cannot read SAS field {c!r} from {path.name}, block starting at observation {offset+1}: {field_error}. Supply verified character values.") from field_error
                    raise ValueError(f"Cannot read {fmt} values for {path.name}: {exc}") from exc
                lengths = {len(columns[c]) for c in selected}
                if len(lengths) != 1:
                    raise ValueError("SAS reader returned inconsistent column lengths")
                length = lengths.pop()
                # pyreadstat supplies format semantics but truncates even exact quarter seconds.
                # Read the aligned raw scalars for those columns from the same immutable snapshot.
                temporal = [c for c in selected if any(isinstance(v, (date, time)) for v in columns[c])]
                if temporal:
                    raw, _ = read(str(copied), usecols=temporal, row_offset=offset, row_limit=chunk_size,
                                  disable_datetime_conversion=True, output_format="dict")
                    if any(len(raw[c]) != length for c in temporal):
                        raise ValueError("SAS typed and raw timestamp observations do not align")
                    if fmt == "xpt":
                        if layout is None:
                            layout = _transport_layout(copied, meta)
                        _verify_transport_temporals(copied, layout, raw, offset, length)
                    for c in temporal:
                        for i, typed in enumerate(columns[c]):
                            if typed is None:
                                continue
                            kind = "datetime" if isinstance(typed, datetime) else "time" if isinstance(typed, time) else "date"
                            try:
                                columns[c][i] = temporal_text(raw[c][i], kind, SAS_EPOCH, "days" if kind == "date" else "seconds")
                            except (ValueError, OverflowError) as exc:
                                raise ValueError(f"SAS field {c!r}, observation {offset + i + 1}: {exc}. Supply a verified ISO value as character text.") from exc
                for i in range(length):
                    values = [_render(columns[c][i], c in keys) if c in needed else "" for c in header]
                    yield offset + i + 1, values
                offset += length
                if length < chunk_size:
                    break
            if counted_layout is not None and selected and offset != counted_layout.declared_rows:
                raise ValueError(f"XPORT v8 {path.name!r} declares {counted_layout.declared_rows} observations "
                                 f"but the reader returned {offset}. Check the source export.")
            if meta.number_rows is not None and selected and offset != meta.number_rows:
                raise ValueError(f"SAS metadata declares {meta.number_rows} observations but {offset} were read")
        yield header, records(), info

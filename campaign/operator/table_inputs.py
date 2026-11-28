"""Read supported local tables into the reconciliation operator's common field contract."""
from contextlib import closing, contextmanager
import csv
from datetime import date, time
from decimal import Decimal, InvalidOperation
import hashlib
import io
import math
from pathlib import Path
import sqlite3
from zipfile import BadZipFile
from xml.etree.ElementTree import ParseError

from temporal_values import iso_excel_text, raw_sheet_rows, temporal_text


EXTENSIONS = {
    ".csv": "csv", ".tsv": "tsv", ".xlsx": "xlsx",
    ".db": "sqlite", ".sqlite": "sqlite", ".sqlite3": "sqlite",
    ".sas7bdat": "sas7bdat", ".xpt": "xpt",
}
FORMATS = tuple(dict.fromkeys(EXTENSIONS.values()))


class InputError(ValueError):
    """The operator can remedy this issue by checking the files or contract."""


def select(choices, value, object_type):
    if value is None and len(choices) == 1:
        return choices[0]
    if value in choices:
        return value
    available = ", ".join(repr(x) for x in choices) or "(none)"
    if value is None:
        raise InputError(f"Select one {object_type} explicitly. Available: {available}")
    raise InputError(f"Unknown {object_type} {value!r}. Available: {available}")


def settings(path, side, fmt, sheet, table, member):
    fmt = fmt or EXTENSIONS.get(path.suffix.lower())
    if fmt not in FORMATS:
        raise InputError(f"{side}: unknown source format for {path.name}. Select --{side}-format or use a supported extension.")
    if not path.is_file():
        raise InputError(f"{side}: source file does not exist: {path}")
    for name, choice, supported in (("sheet",sheet,("xlsx",)), ("table",table,("sqlite",)), ("member",member,("sas7bdat","xpt"))):
        if choice is not None and fmt not in supported:
            raise InputError(f"{side}: --{side}-{name} does not apply to {fmt} input")
    return fmt


class DigestingReader(io.RawIOBase):
    """Hash the same bytes that the delimited parser reads."""
    def __init__(self, raw):
        self.raw = raw
        self.digest = hashlib.sha256()

    def readable(self):
        return True

    def readinto(self, buf):
        count = self.raw.readinto(buf)
        self.digest.update(memoryview(buf)[:count])
        return count


def copy_and_hash(source, target):
    digest = hashlib.sha256()
    while chunk := source.read(1024 * 1024):
        if target is not None:
            target.write(chunk)
        digest.update(chunk)
    return digest.hexdigest()


@contextmanager
def delimited(path, fmt):
    with path.open("rb") as raw:
        hashed = DigestingReader(raw)
        with io.TextIOWrapper(io.BufferedReader(hashed), encoding="utf-8-sig", newline="") as stream:
            records = csv.reader(stream, delimiter="," if fmt == "csv" else "\t",strict=True)
            header = next(records, [])
            rows = ((records.line_num, row) for row in records)
            meta = {"format":fmt, "encoding":"UTF-8", "hash_scope":"source_file_bytes"}
            yield header, rows, meta
            meta["sha256"] = hashed.digest.hexdigest()


def read_snapshot(path, fmt, scratch, cache):
    """Both sides referring to the same container use a single immutable run snapshot."""
    key = (path.resolve(),fmt)
    if key in cache:
        return cache[key]
    target = scratch / f"input-{len(cache)}.{fmt}"
    if fmt == "sqlite":
        uri = path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as original, closing(sqlite3.connect(target)) as snapshot:
            original.execute("PRAGMA query_only=ON")
            # SQLite's backup includes committed WAL pages that are absent from the main file.
            original.backup(snapshot)
        with target.open("rb") as stream:
            checksum = copy_and_hash(stream, None)
    else:
        with path.open("rb") as original, target.open("xb") as snapshot:
            checksum = copy_and_hash(original,snapshot)
    cache[key] = target,checksum
    return cache[key]


def number_text(value):
    if isinstance(value, float) and not math.isfinite(value):
        raise InputError(f"Non-finite numeric value: {value!r}")
    return format(Decimal(str(value)), "f")


def excel_value(cell, is_key):
    value = cell.value
    if value is None:
        return ""
    if cell.data_type in ("f", "e"):
        raise InputError(f"Formula or Excel error at {cell.coordinate}; supply verified values in this field.")
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        if is_key:
            raise InputError(f"Boolean key at {cell.coordinate}; supply the intended identifier as text.")
        return str(value).lower()
    if isinstance(value,(int,float)):
        if is_key:
            if (cell.number_format.lower() not in ("general","0") or not math.isfinite(value)
                    or value != int(value) or abs(value) >= 10**15):
                raise InputError(f"Ambiguous numeric Excel key at {cell.coordinate}; store the intended identifier as text to preserve digits and leading zeros.")
            return str(int(value))
        return number_text(value)
    raise InputError(f"Unsupported Excel value type {type(value).__name__} at {cell.coordinate}")


@contextmanager
def workbook(path, selector, needed, keys, scratch, cache):
    try:
        import openpyxl
        from openpyxl.styles.numbers import is_datetime
        from openpyxl.utils.exceptions import InvalidFileException
    except ImportError as error:
        raise InputError("Reading .xlsx requires openpyxl. Install it in the running Python environment with python -m pip install openpyxl.") from error
    snapshot,checksum = read_snapshot(path,"xlsx",scratch,cache)
    book=None
    try:
        book=openpyxl.load_workbook(snapshot,read_only=True,data_only=False,keep_links=False)
        title=select([s.title for s in book.worksheets],selector,"worksheet")
        ws=book[title]
        # Some writers understate the used range. Stream the real rows and reject values beyond the declared headers.
        ws.reset_dimensions()
        records=iter(ws.iter_rows())
        first=next(records,())
        header=[c.value for c in first]
        while header and header[-1] is None:
            header.pop()
        if not header or any(not isinstance(h,str) or not h.strip() for h in header):
            raise InputError("XLSX needs nonblank text headers on the first row")
        if any(c.data_type in ("f","e") for c in first[:len(header)]):
            raise InputError("XLSX requires literal text headers, not a formula or error")
        positions=[(i,h in keys) for i,h in enumerate(header) if h in needed]
        def rows(raw_rows):
            raw_number, raw_cells = 0, {}
            for n,cells in enumerate(records,2):
                if not any(c.value is not None for c in cells):
                    continue
                if any(c.value is not None for c in cells[len(header):]):
                    raise InputError(f"XLSX row {n} contains values past the last named header")
                result=[""]*len(header)
                for i,key in positions:
                    if i >= len(cells):
                        continue
                    cell = cells[i]
                    if not isinstance(cell.value, (date, time)):
                        try:
                            result[i] = excel_value(cell, key)
                        except InputError as error:
                            raise InputError(f"Excel sheet {title!r}, field {header[i]!r}: {error}") from error
                        continue
                    # openpyxl rounds numeric times to milliseconds. Read this cell's stored value.
                    while raw_number < n:
                        raw_number, raw_cells = next(raw_rows, (n, {}))
                    try:
                        storage_type, raw = raw_cells[i + 1]
                        if raw is None or raw_number != n:
                            raise ValueError("Missing stored timestamp")
                        if storage_type == "d":
                            result[i] = iso_excel_text(raw)
                        elif storage_type == "n":
                            kind = is_datetime(cell.number_format) or "datetime"
                            result[i] = temporal_text(raw, kind, book.epoch.date(), "days", excel=True)
                        else:
                            raise ValueError("Unrecognized storage type for a timestamp")
                    except (ValueError, KeyError, InvalidOperation, OverflowError) as error:
                        raise InputError(f"Excel sheet {title!r}, field {header[i]!r}, cell {cell.coordinate}: {error}. Supply a verified ISO timestamp as text.") from error
                yield n,result
        # Open the second stream lazily, only if a selected column contains an Excel temporal.
        with closing(raw_sheet_rows(snapshot, ws._worksheet_path, {i + 1 for i,_ in positions})) as raw:
            yield header, rows(raw), {"format":"xlsx","sheet":title,"sha256":checksum,"hash_scope":"source_file_bytes",
                                     "reader":"openpyxl "+openpyxl.__version__}
    except (BadZipFile, InvalidFileException, KeyError, ParseError) as error:
        raise InputError(f"Unable to read Excel workbook {path.name}: {error}") from error
    finally:
        if book is not None:
            book.close()


def sqlite_value(value,is_key):
    if value is None:
        return ""
    if isinstance(value,str):
        return value
    if isinstance(value,int):
        return str(value)
    if isinstance(value,float) and not is_key:
        return number_text(value)
    restriction = "SQLite keys must be stored as TEXT or INTEGER" if is_key else "BLOB values cannot be compared as text or decimals"
    raise InputError(restriction)


@contextmanager
def database(path, selector, needed, keys, scratch, cache):
    snapshot,checksum=read_snapshot(path,"sqlite",scratch,cache)
    with closing(sqlite3.connect(snapshot.resolve().as_uri()+"?mode=ro",uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        # Only physical tables, with no system, virtual or shadow tables and no arbitrary SQL.
        if sqlite3.sqlite_version_info >= (3,37,0):
            choices=[r[1] for r in db.execute("PRAGMA main.table_list") if r[2]=="table" and not r[1].lower().startswith("sqlite_")]
        else:
            choices=[name for name,sql in db.execute("SELECT name,sql FROM sqlite_master WHERE type='table'")
                     if not name.lower().startswith("sqlite_") and sql and sql.upper().startswith("CREATE TABLE")]
        title=select(sorted(choices),selector,"SQLite table")
        quoted='"'+title.replace('"','""')+'"'
        cursor=db.execute("SELECT * FROM "+quoted)
        header=[p[0] for p in cursor.description]
        positions=[(i,h in keys) for i,h in enumerate(header) if h in needed]
        def rows():
            for n,row in enumerate(cursor,1):
                result=[""]*len(header)
                for i,key in positions:
                    try:
                        result[i]=sqlite_value(row[i],key)
                    except InputError as error:
                        raise InputError(f"SQLite table {title!r}, row {n}, column {header[i]!r}: {error}") from error
                yield n,result
        yield header,rows(),{"format":"sqlite","table":title,"sha256":checksum,
                             "hash_scope":"consistent_sqlite_backup_bytes","reader":"sqlite3 "+sqlite3.sqlite_version}


def open_table(path, fmt, sheet, table, member, needed, keys, scratch, cache):
    if fmt in ("csv","tsv"):
        return delimited(path,fmt)
    if fmt=="xlsx":
        return workbook(path,sheet,needed,keys,scratch,cache)
    if fmt=="sqlite":
        return database(path,table,needed,keys,scratch,cache)
    from sas_inputs import open_sas
    return open_sas(path,fmt,member,needed,keys)

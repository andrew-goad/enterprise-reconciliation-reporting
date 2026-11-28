"""Render a stored temporal scalar without using a reader's rounded datetime."""
from datetime import date, timedelta
from decimal import Decimal, ROUND_FLOOR, localcontext
import re
from xml.etree.ElementTree import iterparse
from zipfile import ZipFile

DAY = 86400
SAS_EPOCH = date(1960, 1, 1)
WINDOWS_EPOCH = date(1899, 12, 30)
SHEET_NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"


def _clock(seconds):
    whole = int(seconds)
    hours, remainder = divmod(whole, 3600)
    minutes, second = divmod(remainder, 60)
    text = f"{hours:02}:{minutes:02}:{second:02}"
    fraction = seconds - whole
    if fraction:
        digits = format(fraction, "f").split(".")[1].rstrip("0")
        text += "." + digits.ljust(6, "0")
    return text


def temporal_text(value, kind, epoch, unit, excel=False):
    """Dates are integral days, times are within one day, datetimes use the source epoch."""
    number = Decimal(str(value))
    if not number.is_finite() or abs(number.adjusted()) > 325:
        raise ValueError("Temporal value is outside the supported numeric range")
    with localcontext() as ctx:
        ctx.prec = max(40, len(number.as_tuple().digits) + abs(number.adjusted()) + 20)
        seconds = number * DAY if unit == "days" else number
        day = int((seconds / DAY).to_integral_value(rounding=ROUND_FLOOR))
        remainder = seconds - day * DAY
        if kind == "time":
            if day:
                raise ValueError("Time-of-day field contains whole days")
            return _clock(remainder)
        if not excel and kind == "date" and remainder:
            raise ValueError("SAS date contains fractional days")
        if excel and epoch == WINDOWS_EPOCH and 0 <= day <= 60:
            if day == 60:
                raise ValueError("Excel's fictitious 1900-02-29 cannot be represented")
            day += 1
        calendar = (epoch + timedelta(days=day)).isoformat()
        if kind == "date" and not remainder:
            return calendar
        return calendar + "T" + _clock(remainder)


def iso_excel_text(raw):
    # OOXML ISO cells can store finer precision than the public reader's milliseconds.
    match = re.fullmatch(r"(\d{4}-\d\d-\d\d(?:T\d\d:\d\d:\d\d)?|\d\d:\d\d:\d\d)(?:\.(\d+))?", raw)
    if not match:
        raise ValueError("Unsupported literal ISO temporal value")
    value, fraction = match.groups()
    if fraction and ":" not in value:
        raise ValueError("Invalid fractional ISO date")
    significant = (fraction or "").rstrip("0")
    return value + ("." + significant.ljust(6, "0") if significant else "")


def raw_sheet_rows(snapshot, sheet_path, positions):
    """Yield raw temporal candidates a row at a time from the same immutable workbook."""
    from openpyxl.utils.cell import coordinate_to_tuple
    with ZipFile(snapshot) as archive, archive.open(sheet_path.lstrip("/")) as stream:
        row_number = 0
        sheet_data = None
        for event, node in iterparse(stream, events=("start", "end")):
            if event == "start":
                if node.tag == SHEET_NS + "sheetData":
                    sheet_data = node
                continue
            if node.tag != SHEET_NS + "row":
                continue
            row_number = int(node.get("r", row_number + 1))
            column = 0
            values = {}
            for cell in node.iterfind(SHEET_NS + "c"):
                column = coordinate_to_tuple(cell.get("r"))[1] if cell.get("r") else column + 1
                if column in positions:
                    values[column] = (cell.get("t", "n"), cell.findtext(SHEET_NS + "v"))
            yield row_number, values
            node.clear()
            if sheet_data is not None:
                sheet_data.clear()

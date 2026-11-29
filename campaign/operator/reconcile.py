"""Reconcile two local tables using a JSON comparison contract. Python 3.10+."""
import argparse
from collections import Counter, OrderedDict
from contextlib import ExitStack
import csv
from dataclasses import dataclass, field
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import tempfile

from own_report import visible_spacing, write_html


from table_inputs import FORMATS, InputError, open_table, settings as select_format


def expect(condition, message):
    if not condition:
        raise InputError(message)


def unique_object(items):
    result = {}
    for name, value in items:
        expect(name not in result, f"Duplicate JSON property: {name}")
        result[name] = value
    return result


@dataclass(frozen=True)
class Column:
    name: str
    baseline: str
    challenger: str
    type: str = "text"


def mapping(item, can_be_numeric=False):
    allowed = {"name", "baseline", "challenger"} | ({"type"} if can_be_numeric else set())
    if isinstance(item, str):
        item = {"name": item}
    expect(isinstance(item, dict) and set(item) <= allowed and "name" in item,
           f"Invalid column mapping. Expected a column name or a mapping with {sorted(allowed)}: {item!r}")
    name = item["name"]
    col = Column(name, item.get("baseline", name), item.get("challenger", name), item.get("type", "text"))
    expect(all(isinstance(v, str) and v.strip() for v in (col.name, col.baseline, col.challenger)),
           "Column names must be nonempty strings")
    expect(col.type in ("text", "decimal"), f"Unknown type for {name}: {col.type}")
    return col


def contract(path):
    contents = path.read_bytes()
    settings = json.loads(contents.decode("utf-8-sig"), object_pairs_hook=unique_object)
    allowed = {"keys", "decision", "fields", "amount_field", "reason_field", "exclude", "null_values"}
    expect(isinstance(settings, dict), "The configuration must be a JSON object")
    expect(set(settings) <= allowed, f"Unrecognized configuration keys: {sorted(set(settings)-allowed)}")
    expect(isinstance(settings.get("keys"), list) and settings["keys"], "Supply at least one key")
    expect("decision" in settings, "Supply one decision column")
    expect(isinstance(settings.get("fields", []), list), "fields must be a list")
    expect(isinstance(settings.get("exclude", []), list), "exclude must be a list")
    keys = [mapping(k) for k in settings["keys"]]
    fields = [mapping(settings["decision"])] + [mapping(v, True) for v in settings.get("fields", [])]
    excluded = [mapping(v) for v in settings.get("exclude", [])]
    declared = keys + fields + excluded
    for attr in ("name", "baseline", "challenger"):
        names = [getattr(c, attr) for c in declared]
        expect(len(set(names)) == len(names), f"A column is assigned twice in {attr} mappings")
    nulls = settings.get("null_values", [])
    expect(isinstance(nulls, list) and all(isinstance(v,str) for v in nulls), "null_values must be a list of strings")
    nulls = set(nulls) | {""}
    indexes = {}
    for role, col_type in (("amount_field", "decimal"), ("reason_field", "text")):
        if role in settings:
            name = settings[role]
            match = [i for i,c in enumerate(fields) if i and c.name == name and c.type == col_type]
            expect(len(match) == 1, f"{role} must name a configured {col_type} comparison field distinct from the decision")
            indexes[role] = match[0]
    return settings, keys, fields, excluded, nulls, indexes, hashlib.sha256(contents).hexdigest()


NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)\Z")


def typed(value, col, nulls):
    if value in nulls:
        return None
    if col.type == "text":
        return value
    expect(NUMBER.fullmatch(value), f"{col.name}: invalid decimal {value!r}. Use digits and a decimal point.")
    return Decimal(value)


def cents(value):
    if value is None:
        return None
    n, d = value.as_integer_ratio()
    quotient, remainder = divmod(n * 100, d)
    expect(remainder == 0, f"Amount field contains a fraction of a cent: {value}")
    return quotient


def money(value):
    magnitude = abs(value)
    return f"{'-' if value < 0 else ''}{magnitude // 100}.{magnitude % 100:02d}"


def compact(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def load_source(db, side, path, keys, fields, excluded, nulls, indexes, fmt, sheet, table, member, scratch, cache):
    db.execute(f"CREATE TABLE {side} (key TEXT PRIMARY KEY, vals TEXT NOT NULL, line INTEGER NOT NULL) WITHOUT ROWID")
    needed = [getattr(c, side) for c in [*keys,*fields]]
    with open_table(path,fmt,sheet,table,member,set(needed),set(needed[:len(keys)]),scratch,cache) as (header, records, meta):
        expect(header and all(isinstance(h,str) and h.strip() for h in header), f"{side}: {fmt.upper()} needs nonblank column headers")
        expect(len(header)==len(set(header)), f"{side}: duplicate {fmt.upper()} headers")
        cols = {h:i for i,h in enumerate(header)}
        missing = sorted(set(needed)-set(header))
        expect(not missing, f"{side}: required columns missing: {missing}")
        key_idx = [cols[name] for name in needed[:len(keys)]]
        field_idx = [cols[name] for name in needed[len(keys):]]
        n = 0
        for lineno, row in records:
            where = f"{side}, {fmt.upper()} row {lineno}"
            expect(len(row)==len(header), f"{where}: expected {len(header)} fields, found {len(row)}")
            key = [row[k] for k in key_idx]
            expect(all(v not in nulls and v.strip() for v in key), f"{where}: missing key component")
            values = [row[i] for i in field_idx]
            expect(values[0] not in nulls and values[0].strip(), f"{where}: missing decision for {key}")
            try:
                for i,(val,col) in enumerate(zip(values,fields)):
                    v = typed(val,col,nulls)
                    if i == indexes.get("amount_field"):
                        cents(v)
            except InputError as e:
                raise InputError(f"{where}, {key}: {e}") from e
            encoded_key = compact(key)
            try:
                db.execute(f"INSERT INTO {side} VALUES (?,?,?)", (encoded_key, compact(values), lineno))
            except sqlite3.IntegrityError as e:
                first = db.execute(f"SELECT line FROM {side} WHERE key=?", (encoded_key,)).fetchone()[0]
                raise InputError(f"{where}: duplicate key {key}, first seen on row {first}") from e
            n += 1
    exclude = [getattr(c,side) for c in excluded]
    return {"filename": path.name, "rows": n, **meta,
            "tracked_headers": needed, "excluded_headers_present": [x for x in exclude if x in header],
            "declared_exclusions_absent": [x for x in exclude if x not in header],
            "unconfigured_headers": [x for x in header if x not in needed and x not in exclude]}


@dataclass
class Group:
    number: int
    matched: int = 0
    changed: int = 0
    amounts_changed: int = 0
    filled: int = 0
    cleared: int = 0
    both_present: int = 0
    both_delta: int = 0
    present: list = field(default_factory=lambda:[0,0])
    totals: list = field(default_factory=lambda:[0,0])
    reason_counts: Counter = field(default_factory=Counter)
    samples: dict = field(default_factory=dict)
    first_changed_record: tuple | None = None
    field_counts: Counter = field(default_factory=Counter)


class MemberFiles:
    """Write all member rows with bounded open handles even for many decision pairs."""
    def __init__(self, folder, headers):
        self.folder, self.headers = folder, headers
        folder.mkdir()
        self.files = OrderedDict()

    def write(self, number, row):
        if number not in self.files:
            if len(self.files) == 12:
                self.files.popitem(last=False)[1][0].close()
            path = self.folder / f"group-{number:05d}.csv"
            fresh = not path.exists()
            stream = path.open("a", encoding="utf-8", newline="")
            writer = csv.writer(stream)
            self.files[number] = (stream,writer)
            if fresh:
                writer.writerow(self.headers)
        self.files.move_to_end(number)
        self.files[number][1].writerow(row)

    def close(self):
        for stream, _ in self.files.values():
            stream.close()


def output_csv(stack, path, headers):
    writer = csv.writer(stack.enter_context(path.open("w", encoding="utf-8", newline="")))
    writer.writerow(headers)
    return writer


def render_groups(groups, denominator, indexes, db, fields):
    results=[]
    for (a,b),g in sorted(groups.items()):
        top_count = max(g.reason_counts.values(), default=0)
        leaders = [k for k,v in g.reason_counts.items() if v == top_count]
        winner = min(leaders, key=compact) if leaders else None
        key = g.samples[winner]
        n = g.matched
        stable = n - g.changed
        def records(n):
            return f"{n:,} {'record' if n == 1 else 'records'}"
        labels = {"baseline": a, "challenger": b}
        parts = [f"{n:,} of {denominator[a]:,} matched records "
                 "starting at '{baseline}' finished at '{challenger}'.",
                 f"{g.changed:,} changed on at least one tracked output and {stable:,} kept all tracked values."]
        if winner:
            labels["old_reason"], labels["new_reason"] = ("(missing)" if v is None else v for v in winner)
            parts.append("A leading recorded reason pair was '{old_reason}' to '{new_reason}' "
                         f"on {g.reason_counts[winner]:,} of {n:,}."
                         + (f" {len(leaders):,} patterns shared the lead." if len(leaders)>1 else ""))
        has_amount = "amount_field" in indexes
        totals = [money(g.totals[i]) if has_amount and g.present[i] else "" for i in range(2)]
        if has_amount:
            parts.append(f"The tracked amount changed on {records(g.amounts_changed)}.")
            if g.filled or g.cleared:
                parts.append(f"{records(g.filled)} gained a recorded amount and {g.cleared:,} lost a recorded amount.")
            if g.both_present:
                movement = "rose" if g.both_delta>0 else "fell"
                delta_text = f"{movement} by {money(abs(g.both_delta))}" if g.both_delta else "stayed the same"
                parts.append(f"Across {records(g.both_present)} with an amount on both sides, the combined amount {delta_text}.")
        before, after = db.execute("SELECT b.vals,c.vals FROM baseline b JOIN challenger c ON b.key=c.key WHERE b.key=?", (key,)).fetchone()
        narrative = " ".join(parts)
        results.append({
            "baseline_decision":a, "challenger_decision":b,"matched":n,"baseline_decision_matched":denominator[a],
            "any_field_changed":g.changed,"all_fields_stable":stable,"amount_changed":g.amounts_changed if has_amount else "",
            "baseline_amount_present":g.present[0] if has_amount else "","challenger_amount_present":g.present[1] if has_amount else "",
            "baseline_amount_total":totals[0],"challenger_amount_total":totals[1],
            "reason_count":g.reason_counts[winner] if winner else "", "baseline_reason":winner[0] if winner else "",
            "challenger_reason":winner[1] if winner else "", "reason_tie_count":len(leaders) if winner else "",
            "example_key":key,"members_file":f"groups/group-{g.number:05d}.csv","narrative":narrative.format_map(labels),
            "reading_narrative":narrative.format_map({name: visible_spacing(v) for name, v in labels.items()}),
            "amount_populated":g.filled if has_amount else "", "amount_cleared":g.cleared if has_amount else "",
            "both_amounts_present":g.both_present if has_amount else "",
            "amount_delta_on_both_present":money(g.both_delta) if has_amount and g.both_present else "",
            "field_counts":{f.name:g.field_counts[f.name] for f in fields},
            "first_changed_record":g.first_changed_record,
            "example_baseline":json.loads(before),"example_challenger":json.loads(after)})
    return results


GROUP_HEADERS = ("baseline_decision challenger_decision matched baseline_decision_matched any_field_changed "
                 "all_fields_stable amount_changed baseline_amount_present challenger_amount_present baseline_amount_total "
                 "challenger_amount_total reason_count baseline_reason challenger_reason reason_tie_count example_key "
                 "members_file narrative amount_populated amount_cleared both_amounts_present amount_delta_on_both_present").split()


def compare(db, folder, keys, fields, nulls, indexes):
    key_headers = ["key."+c.name for c in keys]
    names = [c.name for c in fields]
    headers = key_headers+["presence","decision_changed","any_field_changed","changed_fields"]
    headers += ["baseline."+n for n in names]+["challenger."+n for n in names]
    groups, baseline_denominators, stats = {},Counter(),Counter()
    query = """SELECT b.key,b.vals,c.vals FROM baseline b LEFT JOIN challenger c ON b.key=c.key
               UNION ALL SELECT c.key,NULL,c.vals FROM challenger c LEFT JOIN baseline b ON b.key=c.key WHERE b.key IS NULL
               ORDER BY 1"""
    with ExitStack() as stack:
        apps = output_csv(stack,folder/"applications.csv",headers)
        detail = output_csv(stack,folder/"field_changes.csv",key_headers+["baseline_decision","challenger_decision","field","baseline_value","challenger_value"])
        members = MemberFiles(folder/"groups",headers)
        stack.callback(members.close)
        for key, left, right in db.execute(query):
            key_values = json.loads(key)
            if left is None or right is None:
                presence = "baseline_only" if right is None else "challenger_only"
                stats[presence] += 1
                raw_left = json.loads(left) if left is not None else [""]*len(fields)
                raw_right = json.loads(right) if right is not None else [""]*len(fields)
                apps.writerow(key_values+[presence,"","",""]+raw_left+raw_right)
                continue
            old,new = json.loads(left),json.loads(right)
            before = [typed(v,c,nulls) for v,c in zip(old,fields)]
            after = [typed(v,c,nulls) for v,c in zip(new,fields)]
            delta = [i for i in range(len(fields)) if before[i]!=after[i]]
            a,b = before[0],after[0]
            if (a,b) not in groups:
                groups[a,b]=Group(len(groups)+1)
            g=groups[a,b]
            baseline_denominators[a]+=1
            g.matched+=1
            if delta and g.first_changed_record is None:
                # The match query orders the encoded business keys independently of source row order.
                g.first_changed_record = (key, old, new)
            g.changed += bool(delta)
            stats["matched"]+=1
            stats["any_field_changed"]+=bool(delta)
            stats["decision_changed"]+=(a!=b)
            stats["terms_only"]+=bool(delta) and a==b
            stats["all_fields_stable"]+=not delta
            row = key_values+["matched",int(a!=b),int(bool(delta)),compact([names[i] for i in delta])]+old+new
            apps.writerow(row)
            members.write(g.number,row)
            for i in delta:
                g.field_counts[names[i]]+=1
                detail.writerow(key_values+[a,b,names[i],old[i],new[i]])
            if "amount_field" in indexes:
                i=indexes["amount_field"]
                g.amounts_changed+=(i in delta)
                old_amount,new_amount=cents(before[i]),cents(after[i])
                g.filled += old_amount is None and new_amount is not None
                g.cleared += old_amount is not None and new_amount is None
                if old_amount is not None and new_amount is not None:
                    g.both_present += 1
                    g.both_delta += new_amount-old_amount
                for side,amt in enumerate((old_amount,new_amount)):
                    if amt is not None:
                        g.totals[side]+=amt
                        g.present[side]+=1
            reason_pair=None
            if "reason_field" in indexes:
                i=indexes["reason_field"]
                reason_pair=(before[i],after[i])
                g.reason_counts[reason_pair]+=1
            g.samples.setdefault(reason_pair,key)
        results=render_groups(groups,baseline_denominators,indexes,db,fields)
        group_writer=output_csv(stack,folder/"decision_groups.csv",GROUP_HEADERS)
        for row in results:
            group_writer.writerow([row[h] for h in GROUP_HEADERS])
    return {k:stats[k] for k in ("matched","baseline_only","challenger_only","decision_changed","any_field_changed","terms_only","all_fields_stable")},results


def reconcile(baseline,challenger,config,output,*,baseline_format=None,challenger_format=None,
              baseline_sheet=None,challenger_sheet=None,baseline_table=None,challenger_table=None,
              baseline_member=None,challenger_member=None):
    inputs = {}
    for side,path,fmt,sheet,table,member in (
        ("baseline",baseline,baseline_format,baseline_sheet,baseline_table,baseline_member),
        ("challenger",challenger,challenger_format,challenger_sheet,challenger_table,challenger_member)):
        inputs[side] = path, select_format(path,side,fmt,sheet,table,member), sheet, table, member
    same_physical_source = baseline.samefile(challenger)
    settings,keys,fields,excluded,nulls,indexes,config_hash=contract(config)
    out=output.absolute()
    expect(out.parent.is_dir(),f"Output parent directory does not exist: {out.parent}")
    expect(not os.path.lexists(out),f"Output already exists: {out}. Choose a new folder.")
    lock=out.parent / ("."+out.name+".reconcile.lock")
    try:
        with lock.open("x",encoding="utf-8") as stream:
            stream.write(str(os.getpid()))
    except FileExistsError as e:
        raise InputError(f"Another run reserved {out}. Choose a fresh output folder or finish the existing run.") from e
    try:
        with tempfile.TemporaryDirectory(prefix=".reconcile-",dir=out.parent) as scratch:
            stage=Path(scratch)/"report"
            stage.mkdir()
            db=sqlite3.connect(Path(scratch)/"source.sqlite")
            try:
                with db:
                    cache = {}
                    sources={side:load_source(db,side,path,keys,fields,excluded,nulls,indexes,fmt,sheet,table,member,Path(scratch),cache)
                             for side,(path,fmt,sheet,table,member) in inputs.items()}
                if same_physical_source:
                    expect(sources["baseline"]["sha256"] == sources["challenger"]["sha256"],
                           "The shared physical source changed between baseline and challenger reads. Retry from a stable snapshot.")
                counts,results=compare(db,stage,keys,fields,nulls,indexes)
            finally:
                db.close()
            counts.update(baseline_rows=sources["baseline"]["rows"],challenger_rows=sources["challenger"]["rows"])
            notes=[]
            for side,source in sources.items():
                if source["unconfigured_headers"]:
                    notes.append(f"{side}: unconfigured columns were outside the comparison: {', '.join(source['unconfigured_headers'])}")
                if source["declared_exclusions_absent"]:
                    notes.append(f"{side}: configured exclusions absent from this file: {', '.join(source['declared_exclusions_absent'])}")
            status="completed" if counts["matched"] else "completed_without_matches"
            if counts["matched"] and (counts["baseline_only"] or counts["challenger_only"]):
                status="completed_with_unmatched"
            report={"schema_version":2,"status":status,"counts":counts,"sources":sources,"configuration":settings,
                    "config_sha256":config_hash,"notes":notes,"observed_decision_groups":len(results)}
            (stage/"summary.json").write_text(json.dumps(report,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
            write_html(stage/"report.html",report,results,keys,fields,nulls)
            expect(not os.path.lexists(out),f"Output appeared during the run: {out}. Choose a new folder.")
            stage.rename(out)
            return report
    finally:
        lock.unlink()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ("baseline","challenger","config","output"):
        parser.add_argument("--"+name,type=Path,required=True)
    for side in ("baseline","challenger"):
        parser.add_argument(f"--{side}-format", choices=FORMATS, help="Override the format inferred from the file extension.")
        parser.add_argument(f"--{side}-sheet", help="Excel worksheet name.")
        parser.add_argument(f"--{side}-table", help="SQLite table name.")
        parser.add_argument(f"--{side}-member", help="SAS data member name.")
    args=parser.parse_args()
    try:
        result=reconcile(**vars(args))
    except (OSError,ValueError,csv.Error,sqlite3.Error) as error:
        print(f"Reconciliation stopped: {error}",file=sys.stderr)
        return 1
    c=result["counts"]
    print(f"{result['status']}: {c['matched']:,} matched, {c['baseline_only']:,} baseline only, "
          f"{c['challenger_only']:,} challenger only. Open {args.output/'report.html'}")
    return 0


if __name__=="__main__":
    raise SystemExit(main())

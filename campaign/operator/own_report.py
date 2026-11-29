"""Write a self-contained report using the reconciled inputs and relative CSV downloads."""
from html import escape
import json
import re
import unicodedata


def safe(value):
    return escape(str(value), quote=True)


def visible_spacing(value, *, markup=False):
    """Identify padding and ambiguous whitespace in reading views; keep source fields intact."""
    text = safe(value) if markup else value

    def mark(match):
        chars = match.group()
        if chars == " " and 0 < match.start() and match.end() < len(text):
            return chars
        names = {" ": "space", "\t": "tab", "\n": "line feed", "\r": "carriage return"}
        name = names.get(chars[0]) or unicodedata.name(chars[0], f"U+{ord(chars[0]):04X}").lower()
        if len(chars) > 1:
            name = f"{len(chars)} {name}s"
        if match.start() == 0 and match.end() < len(text):
            name = "leading " + name
        elif match.end() == len(text) and match.start() > 0:
            name = "trailing " + name
        label = f"[{name}]"
        return f'<span class="whitespace">{label}</span>' if markup else label

    return re.sub(r"(\s)\1*", mark, text)


def display(value, nulls):
    return '<span class="quiet">Missing</span>' if value in nulls else visible_spacing(value, markup=True)


def record_details(title, explanation, key, baseline, challenger, keys, fields, nulls):
    case = ", ".join(f"{safe(k.name)} = {visible_spacing(v, markup=True)}"
                     for k, v in zip(keys, json.loads(key)))
    rows = "".join(f'<tr><th scope="row">{safe(col.name)}</th><td>{display(left, nulls)}</td>'
                   f'<td>{display(right, nulls)}</td></tr>'
                   for col, left, right in zip(fields, baseline, challenger))
    return (f'<details><summary>{title} · {case}</summary><p>{explanation}</p>'
            '<div class="scroll"><table><thead><tr><th>Output field</th><th>Baseline</th>'
            f'<th>Challenger</th></tr></thead><tbody>{rows}</tbody></table></div></details>')


def source_label(info):
    formats = {"csv":"CSV", "tsv":"TSV", "xlsx":"Excel workbook", "sqlite":"SQLite database", "sas7bdat":"SAS dataset", "xpt":"SAS transport"}
    suffix = formats.get(info.get("format"), "")
    for name, label in (("sheet", "worksheet"), ("table", "table"), ("member", "member")):
        if info.get(name):
            suffix += " · " + label + " " + str(info[name])
    return safe(info["filename"]) + (" <span class='quiet'>(" + safe(suffix) + ")</span>" if suffix else "")


def write_html(path,summary,groups,keys,fields,nulls):
    c=summary["counts"]
    sections=[]
    menu=[]
    for i,g in enumerate(groups,1):
        a,b=visible_spacing(g["baseline_decision"], markup=True),visible_spacing(g["challenger_decision"], markup=True)
        ident=f"pair-{i}"
        menu.append(f'<tr><th scope="row"><a href="#{ident}">{a} → {b}</a></th>'
                    f'<td>{g["matched"]:,}</td><td>{g["any_field_changed"]:,}</td><td>{g["all_fields_stable"]:,}</td></tr>')
        changed_fields=", ".join(f"{safe(f.name)} ({g['field_counts'][f.name]:,})" for f in fields if g["field_counts"][f.name])
        reason_selection = ("This is the first matched key for a leading recorded reason pair."
                            if g["reason_count"] else "This is the first matched key in this decision group.")
        details = []
        changed = g["first_changed_record"]
        if changed is not None:
            key, old, new = changed
            explanation = "This is the first matched key in this group with a change to a tracked field."
            if key == g["example_key"]:
                explanation += " " + reason_selection
            details.append(record_details("Inspect a changed record", explanation, key, old, new,
                                          keys, fields, nulls))
        if changed is None or changed[0] != g["example_key"]:
            details.append(record_details("Inspect the representative record", reason_selection,
                                          g["example_key"], g["example_baseline"], g["example_challenger"],
                                          keys, fields, nulls))
        sections.append(f'<article id="{ident}"><h3>{a} → {b}</h3><p>{safe(g["reading_narrative"])}</p>'
                        f'<p><strong>Fields changed</strong> {changed_fields or "None"}</p>'
                        + "".join(details)
                        + f'<p><a href="{safe(g["members_file"])}">Download matched records ({g["matched"]:,})</a></p></article>')
    notes="".join("<li>"+safe(note)+"</li>" for note in summary["notes"])
    issues=f"<ul>{notes}</ul>" if notes else "<p>Every input header was assigned a role in the comparison.</p>"
    population = (f'Of {c["baseline_rows"]:,} baseline and {c["challenger_rows"]:,} challenger records, '
                  f'{c["matched"]:,} paired on the configured key. {c["baseline_only"]:,} appeared only in the baseline and '
                  f'{c["challenger_only"]:,} appeared only in the challenger.')
    outcomes = (f'{c["decision_changed"]:,} matched records changed decision. Another {c["terms_only"]:,} kept the decision and '
                f'changed other tracked fields. {c["all_fields_stable"]:,} kept every tracked value.' if c["matched"] else
                "No matched decisions were available to compare.")
    excluded=summary["configuration"].get("exclude",[])
    excluded_label=", ".join(safe(v if isinstance(v,str) else v["name"]) for v in excluded) or "None"
    table = ('<div class="scroll"><table><thead><tr><th>Baseline → challenger</th><th>Matched</th>'
             '<th>Any tracked change</th><th>All tracked values stable</th></tr></thead><tbody>'
             +''.join(menu)+'</tbody></table></div>' if groups else '<p>The inputs have no paired records.</p>')
    css="""*{box-sizing:border-box}html{color:#183740;background:#fafbf9;font:100%/1.55 system-ui,sans-serif}
body{margin:0}main,header div,footer{max-width:66rem;margin:auto;padding:1.5rem clamp(1rem,4vw,3rem)}
header{border-bottom:1px solid #bccdc9}header div{display:flex;align-items:center;gap:.7rem;padding-block:1rem}
.brand{padding:.15rem .45rem;background:#163745;color:white;font:1.3rem Georgia,serif}
h1,h2,h3{font-family:Georgia,serif;line-height:1.15}h1{font-size:clamp(2.1rem,5vw,3.4rem);margin:.4rem 0}
h2{margin:2.5rem 0 1rem;font-size:1.7rem}h3{font-size:1.4rem;margin:.5rem 0}p{max-width:75ch}
.whitespace{font:.88em ui-monospace,monospace;color:#394f56;background:#edf1ef;padding:0 .16em}details+details{margin-top:.4rem}
.quiet{color:#526666}a{color:#00695f;text-underline-offset:.15em}article{border-top:1px solid #bdceca;padding:1.3rem 0}
table{border-collapse:collapse;width:100%;font-size:.95rem;margin:.8rem 0}th,td{text-align:left;padding:.5rem .7rem;border-bottom:1px solid #c4d3ce}
thead th{background:#e9f0eb}.scroll{overflow:auto}summary{color:#00695f;cursor:pointer;font-weight:650}
details{background:white;border:1px solid #c3d4ce;border-radius:.4rem;padding:.7rem 1rem}details summary{overflow-wrap:anywhere}
footer{border-top:1px solid #bdceca;color:#526666}code{overflow-wrap:anywhere}"""
    body=f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Your reconciliation report</title><style>{css}</style></head>
<body><header><div><span class="brand">AG</span><strong>Enterprise Reconciliation Reporting</strong></div></header><main>
<h1>Your reconciliation report</h1><p><strong>Baseline</strong> {source_label(summary["sources"]["baseline"])} &nbsp; <strong>Challenger</strong> {source_label(summary["sources"]["challenger"])}</p>
<p>{population}</p><p><strong>{outcomes}</strong></p>
<h2>Explore a decision pairing</h2><p>Each row counts paired records. Choose a decision pairing to trace changes to the fields and records in that group.</p>{table}
{''.join(sections)}
<h2>Check the comparison</h2><p>Only the business fields selected in the configuration count toward a change.</p>
<details><summary>How can I check why a decision changed?</summary>
<p>Start with one matched record. Its recorded reason tells you what each source reported. Retrieve the rules in effect for each version and the inputs available when the decision was made. Replay both versions and check that each reproduces its recorded decision and terms.</p>
<p>Keep the inputs fixed and change one rule at a time. If no single change explains the result, test combinations. If the inputs changed too, replay those changes separately. Record which tests reproduced the change and which explanations remain open.</p></details>
<p><strong>Explicit exclusions</strong> {excluded_label}</p>{issues}<p>The record export includes keys that appeared on only one side, along with their source values.</p>
<p><a href="applications.csv">All records</a> · <a href="field_changes.csv">Changed fields</a> · <a href="decision_groups.csv">Decision group summaries</a> · <a href="summary.json">Input hashes and configuration</a></p>
</main><footer>Andrew Goad · Enterprise Reconciliation Reporting</footer></body></html>"""
    path.write_text(body,encoding="utf-8")

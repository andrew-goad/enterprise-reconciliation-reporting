"""Embed the two verified JSON files for ordinary offline file:// browsers.

Run this script from an extracted repo or campaign after regenerating the JSONs.
"""
import argparse
import json
from pathlib import Path

def build(root):
    inputs={"study":"cutoff_cases.json","membership":"borderline_membership.json"}
    data={key:json.loads((root/'reproduction'/name).read_text(encoding='utf-8')) for key,name in inputs.items()}
    if set(data['membership']['comparisons'])!={p['id'] for p in data['study']['comparisons']}:
        raise ValueError('The cutoff study and membership must describe the same registered pairs')
    if data['membership']['application_count']!=50000:
        raise ValueError('Unexpected application count')
    return 'window.CDSBorderlineData='+json.dumps(data,separators=(',',':'),ensure_ascii=True)+';\n'

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--campaign',type=Path,default=Path(__file__).resolve().parents[1])
    args=parser.parse_args()
    (args.campaign/'borderline-data.js').write_text(build(args.campaign),encoding='utf-8')

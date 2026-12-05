"""Apply the shared portfolio presentation to hosted Enterprise reader pages.

The complete offline kit keeps its archived reading bytes. This deterministic
host adapter preserves existing Contents nodes and all analytical scripts.
"""
import re

PRIMARY_PAGES = (
    'index.html', 'campaign.html', 'run-your-own.html', 'documentation.html',
    'campaign-insights.html', 'comparison-preview.html', 'evidence-provenance.html',
)

TAB_TARGETS = (
    ('overview', 'index.html', 'Overview', None, None),
    ('evidence', 'campaign.html#group=CG02&amp;filter=decision&amp;app=APP-00037759', 'Evidence explorer', 'Evidence', 'Evidence explorer'),
    ('methods', 'evidence-provenance.html#sample-contract', 'Methods &amp; parameters', 'Methods', 'Methods &amp; parameters'),
    ('run', 'run-your-own.html', 'Run your own', None, None),
    ('limits', 'evidence-provenance.html#limits', 'Assumptions &amp; next steps', 'Assumptions', 'Assumptions &amp; next steps'),
)

ACTIVE = {
    'index.html': 'overview',
    'campaign.html': 'evidence',
    'campaign-insights.html': 'evidence',
    'comparison-preview.html': 'evidence',
    'evidence-provenance.html': 'methods',
    'documentation.html': 'methods',
    'run-your-own.html': 'run',
}


def apply_enterprise_shell(text, filename):
    if filename not in PRIMARY_PAGES:
        raise ValueError(f'Not a primary reader page: {filename}')
    if 'class="portfolio-shell"' in text:
        raise ValueError(f'Shared shell already installed: {filename}')
    headers = list(re.finditer(r'<header\b[^>]*>.*?</header>', text, re.S))
    if headers:
        if len(headers) != 1:
            raise ValueError(f'Expected one legacy header in {filename}')
        old = headers[0]
        contents = re.findall(r'<details\b[^>]*>.*?</details>', old.group(0), re.S)
        if len(contents) != 1:
            raise ValueError(f'Expected one complete original Contents node in {filename}')
        menu = contents[0]
    else:
        if filename != 'evidence-provenance.html':
            raise ValueError(f'Missing legacy header in {filename}')
        navs = list(re.finditer(r'<nav class="evidence-nav"[^>]*>.*?</nav>', text, re.S))
        if len(navs) != 1:
            raise ValueError('Expected one evidence navigation block')
        old = navs[0]
        # Preserve every local evidence link in a native Contents disclosure.
        menu = '<details><summary>Contents</summary>' + old.group(0) + '</details>'
    tabs = []
    for key, target, label, short, accessible in TAB_TARGETS:
        attrs = f' href="{target}"'
        if accessible:
            attrs += f' aria-label="{accessible}"'
        if ACTIVE.get(filename) == key:
            attrs += ' aria-current="page"'
        text_label = label if short is None else (
            f'<span class="portfolio-tab-full">{label}</span>'
            f'<span class="portfolio-tab-short" aria-hidden="true">{short}</span>')
        tabs.append('<a' + attrs + '>' + text_label + '</a>')
    shell = ('<header class="portfolio-shell"><div class="portfolio-shell-inner">'
             '<div class="portfolio-shell-row">'
             '<a class="portfolio-home" href="https://andrew-goad.github.io/">Andrew R. Goad</a>'
             '<a class="portfolio-title" href="index.html">Enterprise Reconciliation</a>'
             + menu + '</div><nav class="portfolio-tabs" aria-label="Project">'
             + ''.join(tabs) + '</nav></div></header>')
    text = text[:old.start()] + shell + text[old.end():]
    bodies = list(re.finditer(r'<body\b([^>]*)>', text))
    if len(bodies) != 1:
        raise ValueError(f'Expected one body element in {filename}')
    body = bodies[0]
    attrs = body.group(1)
    if re.search(r'\bclass="([^"]*)"', attrs):
        attrs = re.sub(r'\bclass="([^"]*)"', r'class="\1 portfolio-experience"', attrs, count=1)
    else:
        attrs += ' class="portfolio-experience"'
    text = text[:body.start()] + '<body' + attrs + '>' + text[body.end():]
    if text.count('</head>') != 1:
        raise ValueError(f'Expected one head element in {filename}')
    # Canonical shared CSS is last. The local adapter only bridges old layout
    # selectors/variables; no interpretation or chart/warning color is changed.
    text = text.replace('</head>', '<link rel="stylesheet" href="enterprise-shell.css">'
                        '<link rel="stylesheet" href="portfolio-shell.css"></head>')
    return text

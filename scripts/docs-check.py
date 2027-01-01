#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2027 Alexander Wagner
"""Documentation claims that can be checked against the source.

- every HTTP route in the tables of README.md and docs/ exists in the router,
  and every route of the router is documented,
- every key in .env.example is read by the server,
- every setting the server reads is documented,
- relative links in Markdown files point to files that exist.
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOCS = sorted([*ROOT.glob("*.md"), *(ROOT / "docs").rglob("*.md")])
# The changelog describes older versions too.
CURRENT_DOCS = [p for p in DOCS if p.name != "CHANGELOG.md"]
UNDOCUMENTED = {
    # Lets tests build a cluster on one machine, not meant for operators.
    "CLUSTER_ALLOW_LOOPBACK_PEER_ADDRS",
}

problems = []


def without_tests(path):
    """Source text up to its inline test module."""
    return re.split(r"#\[cfg\(test\)\]\s*mod tests", path.read_text("utf-8"))[0]


def normal_route(route):
    route = route.split("?")[0].rstrip("/") or "/"
    return re.sub(r"\{[^}]*\}|<[^>]*>|:\w+", "{}", route)


def table_routes(path):
    """The routes named in the tables of one document."""
    for line in path.read_text("utf-8").splitlines():
        if line.startswith("|"):
            yield from re.findall(r"`(?:[A-Z]+ )?(/(?:api|stats?|hls)\b[^`\s]*)`", line)


def check_routes():
    router = set()
    for path in (ROOT / "src").rglob("*.rs"):
        router |= {
            normal_route(r)
            for r in re.findall(r'\.route\(\s*"([^"]+)"', without_tests(path))
        }
    if len(router) < 5:
        problems.append("the routes were not found in src/")
    text = "\n".join(p.read_text("utf-8") for p in CURRENT_DOCS)
    for path in CURRENT_DOCS:
        for route in table_routes(path):
            if normal_route(route) not in router and not route.startswith("/hls/"):
                problems.append(f"{path.relative_to(ROOT)}: route {route} does not exist")
    documented = {normal_route(r) for r in re.findall(r"/(?:api|stats?|hls)\b[^\s`\"')|]*", text)}
    for route in sorted(router):
        # The documentation may use an example value for a parameter.
        shape = re.compile("[^/]+".join(map(re.escape, route.split("{}"))))
        if not any(shape.fullmatch(d) for d in documented):
            problems.append(f"route {route} is not documented")


def check_settings():
    source = "\n".join(without_tests(p) for p in (ROOT / "src").rglob("*.rs"))
    known = set(re.findall(r'"LRTMP2_([A-Z0-9_]+)"', source))
    if len(known) < 20:
        problems.append("the settings were not found in src/")
    example = (ROOT / ".env.example").read_text("utf-8")
    keys = set(re.findall(r"^#?\s?([A-Z][A-Z0-9_]+)=", example, re.M))
    for key in sorted(keys):
        if key.removeprefix("LRTMP2_") not in known and f'"{key}"' not in source:
            problems.append(f".env.example: the server does not read {key}")
    text = example + "\n".join(p.read_text("utf-8") for p in CURRENT_DOCS)
    for key in sorted(known - UNDOCUMENTED):
        if not re.search(rf"(?<![A-Z0-9])(?:LRTMP2_)?{key}(?![A-Z0-9_])", text):
            problems.append(f"setting {key} is not documented")


def check_links():
    for path in DOCS:
        text = re.sub(r"```.*?```", "", path.read_text("utf-8"), flags=re.S)
        for target in re.findall(r"\]\(([^)\s]+)\)", text):
            if re.match(r"[a-z]+:|#", target):
                continue
            if not (path.parent / target.split("#")[0]).exists():
                problems.append(f"{path.relative_to(ROOT)}: link to {target} is broken")


check_routes()
check_settings()
check_links()
for problem in problems:
    print(f"FAIL {problem}")
if problems:
    sys.exit(1)
print(f"docs OK: {len(DOCS)} Markdown files")

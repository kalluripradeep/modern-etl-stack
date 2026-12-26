#!/usr/bin/env python3
"""Every `path:NNN` reference in the docs must point at code, not drift.

DEPLOY_GUIDE.md cites exact lines of deploy.sh so a reader can jump straight
to the mechanism being described. Nothing keeps those numbers honest: moving
code in deploy.sh silently repoints them, and the failure is quiet -- the
link still resolves, it just lands somewhere unrelated.

That happened. Extracting two blocks into functions shifted the file, and all
three references ended up on stray comment lines in the middle of unrelated
paragraphs. A reader following one gets a sentence about something else.

Heuristic, deliberately: a cited line must exist and must be a line that does
something. Pointing at a blank line or a lone comment is the shape this drift
takes, because displaced references land in the prose between functions.
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]
REF = re.compile(r"`([\w./-]+\.(?:sh|py|yaml|yml)):(\d+)`")


def test_cited_lines_point_at_code():
    problems = []
    for doc in ROOT.glob("*.md"):
        for m in REF.finditer(doc.read_text(encoding="utf-8")):
            rel, lineno = m.group(1), int(m.group(2))
            target = ROOT / rel
            if not target.exists():
                problems.append(f"{doc.name}: `{rel}:{lineno}` -- no such file")
                continue
            lines = target.read_text(encoding="utf-8").splitlines()
            if lineno > len(lines):
                problems.append(
                    f"{doc.name}: `{rel}:{lineno}` -- file has {len(lines)} lines"
                )
                continue
            stripped = lines[lineno - 1].strip()
            if not stripped or stripped.startswith("#"):
                problems.append(
                    f"{doc.name}: `{rel}:{lineno}` lands on "
                    + (f"a comment: {stripped[:60]}" if stripped else "a blank line")
                )
    assert not problems, (
        "doc line references no longer point at code:\n  "
        + "\n  ".join(problems)
        + "\n\nCode moved and the numbers did not. Re-point them."
    )


if __name__ == "__main__":
    test_cited_lines_point_at_code()
    print("doc line references: all point at code")
    sys.exit(0)

"""Checks that a pull request description answers the template in the author's own words.

Reads the description from PR_BODY and the author's relation to the repository from
PR_AUTHOR_ASSOCIATION (and PR_AUTHOR_TYPE). Authors listed in PR_EXEMPT (comma-separated
associations, default OWNER) and bots are not checked. Prints what is missing and exits 1.

No tool can tell who wrote a text, so this checks that the answers are there and specific;
the reviewer judges the rest.
"""

import os
import re
import sys

SECTIONS = {
    "what": "What and why",
    "tests": "How I tested it",
    "ai": "AI assistance",
}
# Shortest answers, in characters other than spaces.
MIN_WHAT = 80
MIN_TESTS = 60
# Answers that say nothing.
EMPTY_ANSWERS = {"", "n/a", "na", "none", "tested", "works", "it works", "see code", "see the code", "-", "todo", "tbd"}

AI_CHOICES = {
    "none": "No AI tools were used",
    "assisted": "An AI coding assistant helped with the code",
}
OWN_WORDS = "I wrote this description myself"


def strip_comments(text: str) -> str:
    return re.sub(r"<!--.*?-->", "", text, flags=re.S)


def sections(body: str) -> dict:
    """Text under each `## ` heading, keyed by the lower-cased heading."""
    found = {}
    current = None
    for line in strip_comments(body).splitlines():
        m = re.match(r"^\s*##\s+(.*?)\s*$", line)
        if m:
            current = m.group(1).lower()
            found[current] = []
        elif current is not None:
            found[current].append(line)
    return {k: "\n".join(v).strip() for k, v in found.items()}


def section(found: dict, title: str):
    for heading, text in found.items():
        if heading.startswith(title.lower()):
            return text
    return None


def substance(text: str) -> int:
    return len(re.sub(r"\s", "", text))


def ticked(text: str, label: str) -> bool:
    pattern = r"^\s*[-*]\s*\[[xX]\]\s*" + re.escape(label)
    return re.search(pattern, text, flags=re.M | re.I) is not None


def problems(body: str) -> list:
    found = sections(body or "")
    out = []

    what = section(found, SECTIONS["what"])
    if what is None:
        out.append(f'Add a "## {SECTIONS["what"]}" section.')
    elif what.lower() in EMPTY_ANSWERS or substance(what) < MIN_WHAT:
        out.append(
            f'"{SECTIONS["what"]}": say in your own words what problem this solves and why this '
            f"way (at least {MIN_WHAT} characters)."
        )

    tests = section(found, SECTIONS["tests"])
    if tests is None:
        out.append(f'Add a "## {SECTIONS["tests"]}" section.')
    elif tests.lower() in EMPTY_ANSWERS or substance(tests) < MIN_TESTS:
        out.append(
            f'"{SECTIONS["tests"]}": list the commands or steps you ran and what you saw, '
            f"including new tests (at least {MIN_TESTS} characters)."
        )

    ai = section(found, SECTIONS["ai"])
    if ai is None:
        out.append(f'Add the "## {SECTIONS["ai"]}" section from the template.')
    else:
        chosen = [k for k, label in AI_CHOICES.items() if ticked(ai, label)]
        if len(chosen) != 1:
            out.append(f'"{SECTIONS["ai"]}": tick exactly one of the two choices.')
        if not ticked(ai, OWN_WORDS):
            out.append(
                f'"{SECTIONS["ai"]}": the description must be your own; tick "{OWN_WORDS}".'
            )
    return out


def main() -> int:
    exempt = {a.strip().upper() for a in os.environ.get("PR_EXEMPT", "OWNER").split(",") if a.strip()}
    association = os.environ.get("PR_AUTHOR_ASSOCIATION", "").upper()
    if os.environ.get("PR_AUTHOR_TYPE") == "Bot" or association in exempt:
        print(f"Not checked: author is {association or 'a bot'}.")
        return 0
    found = problems(os.environ.get("PR_BODY", ""))
    if not found:
        print("The description answers the template.")
        return 0
    print("The pull request description is incomplete. Edit it; this check runs again.\n")
    for p in found:
        print(f"- {p}")
    return 1


if __name__ == "__main__":
    sys.exit(main())

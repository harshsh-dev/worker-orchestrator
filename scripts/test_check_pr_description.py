"""Tests of check_pr_description.py: python3 -m unittest discover -s scripts -p 'test_*.py'"""

import os
import subprocess
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import check_pr_description as check  # noqa: E402

TEMPLATE = (Path(__file__).parent.parent / ".github" / "pull_request_template.md").read_text()

GOOD = """Closes #27

## What and why

Workers call a payment API that allows 50 requests per second. This adds a token bucket per
queue so bursts wait in the orchestrator instead of failing downstream.

## How I tested it

cargo test -p wo-core rate_limit -> 6 passed; new tests cover bursts and refills.
Ran wo-bench with RATE=50 and saw 50 starts per second.

## AI assistance

- [ ] No AI tools were used
- [x] An AI coding assistant helped with the code; I reviewed and understand every change
- [x] I wrote this description myself, without an AI writing it for me
"""


def run(body, association="CONTRIBUTOR", kind="User", exempt=None):
    env = dict(os.environ, PR_BODY=body, PR_AUTHOR_ASSOCIATION=association, PR_AUTHOR_TYPE=kind)
    env.pop("PR_EXEMPT", None)
    if exempt is not None:
        env["PR_EXEMPT"] = exempt
    script = Path(__file__).parent / "check_pr_description.py"
    return subprocess.run([sys.executable, str(script)], env=env, capture_output=True, text=True)


class Problems(unittest.TestCase):
    def test_a_complete_description_passes(self):
        self.assertEqual(check.problems(GOOD), [])

    def test_the_untouched_template_fails_on_every_section(self):
        found = check.problems(TEMPLATE)
        self.assertEqual(len(found), 4, found)

    def test_an_empty_or_missing_description_fails(self):
        self.assertEqual(len(check.problems("")), 3)
        self.assertEqual(len(check.problems(None)), 3)

    def test_answers_that_say_nothing_fail(self):
        body = GOOD.replace(
            "cargo test -p wo-core rate_limit -> 6 passed; new tests cover bursts and refills.\n"
            "Ran wo-bench with RATE=50 and saw 50 starts per second.",
            "tested",
        )
        self.assertEqual(len(check.problems(body)), 1)
        self.assertIn("How I tested it", check.problems(body)[0])

    def test_text_in_comments_does_not_count(self):
        what = GOOD.split("## What and why")[1].split("## How I tested it")[0]
        only_comment = GOOD.replace(what, "\n<!-- " + "padding " * 30 + "-->\n\n")
        found = check.problems(only_comment)
        self.assertEqual(len(found), 1, found)
        self.assertIn("What and why", found[0])
        with_comment = GOOD.replace(what, "\n<!-- a note -->" + what)
        self.assertEqual(check.problems(with_comment), [])

    def test_the_ai_choice_must_be_exactly_one(self):
        both = GOOD.replace("- [ ] No AI", "- [x] No AI")
        self.assertIn("exactly one", check.problems(both)[0])
        neither = GOOD.replace("- [x] An AI", "- [ ] An AI")
        self.assertIn("exactly one", check.problems(neither)[0])

    def test_the_own_words_statement_is_required(self):
        body = GOOD.replace("- [x] I wrote", "- [ ] I wrote")
        self.assertIn("your own", check.problems(body)[0])

    def test_headings_and_ticks_are_matched_loosely(self):
        body = GOOD.replace("## How I tested it", "##   How I tested it (locally)").replace("[x] I wrote", "[X] I wrote")
        self.assertEqual(check.problems(body), [])

    def test_missing_sections_are_named(self):
        body = GOOD.split("## AI assistance")[0]
        self.assertEqual(check.problems(body), ['Add the "## AI assistance" section from the template.'])


class Main(unittest.TestCase):
    def test_exit_codes(self):
        self.assertEqual(run(GOOD).returncode, 0)
        bad = run(TEMPLATE)
        self.assertEqual(bad.returncode, 1)
        self.assertIn("incomplete", bad.stdout)

    def test_owners_and_bots_are_not_checked_unless_configured(self):
        self.assertEqual(run(TEMPLATE, association="OWNER").returncode, 0)
        self.assertEqual(run(TEMPLATE, kind="Bot").returncode, 0)
        self.assertEqual(run(TEMPLATE, association="OWNER", exempt="").returncode, 1)
        self.assertEqual(run(TEMPLATE, association="MEMBER", exempt="owner, member").returncode, 0)


if __name__ == "__main__":
    unittest.main()

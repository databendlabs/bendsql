import io
import unittest
from contextlib import redirect_stderr

from generate_release_notes import render


class ReleaseNotesTest(unittest.TestCase):
    def test_breaking_first_with_guide_and_original_links(self):
        changes = [
            "* fix(cli): output by @a in https://github.com/org/repo/pull/1",
            "* refactor(driver)!: remove old API by @b in https://github.com/org/repo/pull/2",
            "* feat!: change protocol by @c in https://github.com/org/repo/pull/3",
        ]
        footer = "## New Contributors\n* @a made their first contribution\n\n**Full Changelog**: url"
        notes = render(
            "## What's Changed\r\n" + "\r\n".join(changes) + "\r\n\r\n" + footer,
            "Use `first()`.",
        )
        self.assertTrue(
            notes.startswith("## ⚠️ Breaking Changes\n\n### Migration Guide")
        )
        self.assertLess(
            notes.index("Use `first()`."), notes.index("### Related Changes")
        )
        self.assertLess(notes.index(changes[1]), notes.index(changes[2]))
        self.assertLess(notes.index(changes[2]), notes.index(changes[0]))
        for change in changes:
            self.assertEqual(notes.count(change), 1)
        self.assertTrue(notes.endswith(footer))

    def test_no_guide_warns_only_for_breaking(self):
        log = io.StringIO()
        with redirect_stderr(log):
            notes = render("## What's Changed\n* feat: new!\n* fix: patch\n")
            self.assertNotIn("Breaking Changes", notes)
            self.assertEqual(log.getvalue(), "")
            notes = render("## What's Changed\n* feat!: new API")
        self.assertIn("::warning::", log.getvalue())
        self.assertNotIn("Migration Guide", notes)
        self.assertIn("* feat!: new API", notes)

    def test_category_order_and_unknown_titles(self):
        types = [
            "chore",
            "build",
            "test",
            "ci",
            "docs",
            "refactor",
            "perf",
            "fix",
            "feat",
        ]
        notes = render(
            "## What's Changed\n* unclassified\n"
            + "\n".join(f"- {t}: title" for t in types)
        )
        self.assertEqual(notes.count("Build, Testing & CI"), 1)
        headings = [
            "New Features",
            "Bug Fixes",
            "Performance",
            "Refactoring",
            "Documentation",
            "Build, Testing & CI",
            "Other Changes",
            "* unclassified",
        ]
        indexes = [notes.index(h) for h in headings]
        self.assertEqual(indexes, sorted(indexes))
        for t in types:
            self.assertIn(f"- {t}: title", notes)

    def test_preserve_unexpected_markdown_and_guide_without_bang(self):
        body = "## What's Changed\n### Custom\n* fix: title\n  continuation"
        self.assertEqual(render(body), body)
        self.assertTrue(render(body, "Guide text").endswith(body))
        self.assertIn("Guide text", render("**Full Changelog**: url", "Guide text"))
        self.assertEqual(render(""), "")

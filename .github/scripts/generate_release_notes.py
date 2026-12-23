"""Group GitHub's generated PR bullets without rewriting attribution or links."""

import re
import sys
from pathlib import Path

CATEGORIES = {
    "feat": "✨ New Features",
    "fix": "🐛 Bug Fixes",
    "perf": "🚀 Performance",
    "refactor": "♻️ Refactoring",
    "docs": "📚 Documentation",
    "build": "🔧 Build, Testing & CI",
    "ci": "🔧 Build, Testing & CI",
    "test": "🔧 Build, Testing & CI",
}
OTHER = "📦 Other Changes"
TITLE = re.compile(r"^[*-] (\w+)(?:\([^)]+\))?(!?):\s")


def render(body, guide=""):
    guide = guide.strip()
    breaking = []
    groups = {name: [] for name in [*CATEGORIES.values(), OTHER]}
    # Only replace a flat list. Keep GitHub's original notes intact if its
    # format changes or another release configuration adds nested sections.
    match = re.search(
        r"^## What's Changed\s*\n(.*?)(?=^## |^\*\*Full Changelog|\Z)",
        body,
        re.M | re.S,
    )
    if match:
        lines = [line for line in match[1].splitlines() if line.strip()]
        if lines and all(line.startswith(("* ", "- ")) for line in lines):
            for line in lines:
                title = TITLE.match(line)
                if title and title[2]:
                    breaking.append(line)
                else:
                    category = CATEGORIES.get(title[1], OTHER) if title else OTHER
                    groups[category].append(line)
            body = body[: match.start()] + body[match.end() :]

    sections = []
    if guide or breaking:
        sections.append("## ⚠️ Breaking Changes")
        if guide:
            sections.append(f"### Migration Guide\n\n{guide}")
        elif breaking:
            print(
                "::warning::Breaking changes found without a migration guide",
                file=sys.stderr,
            )
        if breaking:
            if guide:
                sections.append("### Related Changes")
            sections.append("\n".join(breaking))
    for name, changes in groups.items():
        if changes:
            sections.extend([f"## {name}", "\n".join(changes)])
    if body.strip():
        sections.append(body.strip())
    return "\n\n".join(sections)


if __name__ == "__main__":
    path = Path("releases") / f"{sys.argv[1]}.md"
    guide = path.read_text(encoding="utf-8") if path.is_file() else ""
    print(render(sys.stdin.read(), guide))

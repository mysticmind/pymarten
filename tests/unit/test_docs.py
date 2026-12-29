"""The guide mentions everything that is public, and all of its links and samples lead somewhere."""

import re
from collections.abc import Mapping
from pathlib import Path

import pytest

import pymarten
from tools.api_reference import main

ROOT = Path(__file__).parents[2]
DOCS = ROOT / "docs"
INTERNAL = {"design.md", "progress.md"}
SAMPLE = re.compile(r"^snippet: (\w+)$", re.MULTILINE)
WHOLE_FILE = re.compile(r"^snippet: @/(\S+)$", re.MULTILINE)
OPTIONS = {"StoreOptions", "DaemonOptions", "SessionOptions", "JsonOptions", "TelemetryOptions", "DocumentDefaults"}
"""Classes whose attributes the guide must explain, and not only their methods."""
OF_EVERY_QUERY = {"EventQuery", "StreamQuery"}
"""Classes with the methods of `Query`, which are explained once."""


def _samples() -> dict[str, str]:
    """The regions by their names. They can be nested."""
    found = dict[str, str]()
    for path in sorted([*(ROOT / "tests/samples").glob("*.py"), *(ROOT / "examples").glob("*/*/*.py")]):
        starts = list[tuple[str, int]]()
        lines = path.read_text().splitlines()
        for number, line in enumerate(lines):
            if match := re.fullmatch(r"\s*# region (sample_\w+)", line):
                starts.append((match[1], number))
            elif re.fullmatch(r"\s*# endregion", line):
                name, start = starts.pop()
                assert name not in found, f"there are two samples {name}"
                found[name] = "\n".join(lines[start + 1 : number])
        assert not starts, f"{path.name} does not end {starts}"
    return found


@pytest.fixture(scope="module")
def reference(tmp_path_factory: pytest.TempPathFactory) -> dict[str, str]:
    target = tmp_path_factory.mktemp("docs")
    main(target / "reference")
    return {f"reference/{path.stem}": path.read_text() for path in (target / "reference").glob("*.md")}


@pytest.fixture(scope="module")
def guide() -> dict[str, str]:
    paths = [path for path in DOCS.rglob("*.md") if "node_modules" not in path.parts and path.name not in INTERNAL]
    return {
        str(path.relative_to(DOCS).with_suffix("")): path.read_text()
        for path in paths
        if path.relative_to(DOCS).parts[0] != "reference"
    }


def _code(guide: Mapping[str, str]) -> str:
    """All code in the guide. Words in the text around it do not count, because `first` is also an English one."""
    samples = _samples()
    result = list[str]()
    for text in guide.values():
        result += (samples[name] for name in SAMPLE.findall(text))
        result += ((ROOT / path).read_text() for path in WHOLE_FILE.findall(text))
        result += re.findall(r"^```.*?^```$", text, re.DOTALL | re.MULTILINE)
        result += re.findall(r"`[^`\n]+`", _without_code(text))
    return "\n".join(result)


def test_samples_are_shown(guide: Mapping[str, str]) -> None:
    used = {name for text in guide.values() for name in SAMPLE.findall(text)}
    assert used == set(_samples())


def test_everything_public_is_explained(guide: Mapping[str, str], reference: Mapping[str, str]) -> None:
    words = set(re.findall(r"\w+", _code(guide)))
    missing = {name for name in pymarten.__all__ if name not in words}
    for text in reference.values():
        for section in re.split(r"^## ", text, flags=re.MULTILINE)[1:]:
            owner = section.split()[0]
            names = re.findall(r"^### (\w+)", section, re.MULTILINE)
            if owner in OPTIONS:
                names += re.findall(r"^    (\w+): ", section, re.MULTILINE)
            if owner == "DocumentRegistry":
                register = section[section.index("### register") :]
                names += re.findall(r"^    (\w+): ", register, re.MULTILINE)
            missing |= {f"{owner}.{name}" for name in names if name not in words}
            if owner not in words and not owner.endswith("Error"):
                missing.add(owner)
    assert not missing, " ".join(sorted(missing))


def _without_code(text: str) -> str:
    return re.sub(r"^ *```.*?^ *```$", "", text, flags=re.DOTALL | re.MULTILINE)


def _anchors(text: str) -> set[str]:
    """What VitePress makes of the headings."""
    found = set[str]()
    for heading in re.findall(r"^#+ (.+)$", _without_code(text), re.MULTILINE):
        if match := re.search(r"\{#(\S+)\}$", heading):
            found.add(match[1])
        else:
            found.add(re.sub(r"-+", "-", re.sub(r"[^\w]+", "-", heading.lower())).strip("-"))
    return found


def test_links_lead_somewhere(guide: Mapping[str, str], reference: Mapping[str, str]) -> None:
    pages = {**guide, **reference}
    wrong = []
    for page, text in pages.items():
        for link in re.findall(r"\]\(([^)\s]+)\)|^\s+link: (\S+)$", _without_code(text), re.MULTILINE):
            target = link[0] or link[1]
            if target.startswith(("http:", "https:")):
                continue
            path, _, anchor = target.partition("#")
            base = Path("/") if path.startswith("/") else Path("/", page).parent
            goal = str((base / path).resolve()).lstrip("/").removesuffix(".md") if path else page
            goal = f"{goal}/index".lstrip("/") if path.endswith("/") else goal
            if goal not in pages or (anchor and anchor not in _anchors(pages[goal])):
                wrong.append(f"{page}: {target}")
    assert not wrong, " ".join(wrong)


def test_every_page_is_in_the_sidebar(guide: Mapping[str, str], reference: Mapping[str, str]) -> None:
    config = (DOCS / ".vitepress/config.mts").read_text()
    links = set(re.findall(r"text: .*?link: '(/[^']*)'", config))
    pages = {"/" + name.removesuffix("index") for name in (*guide, *reference) if name != "index"}
    assert links == pages

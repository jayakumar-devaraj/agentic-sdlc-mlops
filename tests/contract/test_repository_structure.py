"""The repository layout, asserted rather than described.

Shape only, never content: where things live, that they do not also live somewhere else,
that nothing is missing and nothing is stranded. A test that asserted what a file *said*
would fail on every honest edit.

This is in the contract tier because the consumer of a repository's structure is the next
contributor, and a layout that is only written down in a README is a suggestion - prose does
not fail a build. See docs/adr/0009.
"""

from __future__ import annotations

import re
import subprocess
import tomllib
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]

# Must match tests/conftest.py. Deliberately three, not four - see docs/adr/0009 for why
# there is no integration tier, and what adding one would require.
TIERS = ("unit", "contract", "evaluation")


def test_the_package_lives_at_the_repository_root():
    """Not under src/. The image runs `python -m agentic_mlops.main` from WORKDIR /app,
    resolving the package off the working directory - a src/ move breaks the container
    build unless it also starts installing itself, which an unpackaged application does
    not need."""
    assert (REPO_ROOT / "agentic_mlops" / "__init__.py").is_file()


def test_the_package_does_not_also_live_under_src():
    """A half-finished move leaves two importable copies and the wrong one wins."""
    assert not (REPO_ROOT / "src").exists()


def test_nothing_declares_this_repository_installable():
    """pyproject.toml carries [tool.*] only. A [project] table here would mean either a
    second dependency list beside requirements.txt or an image that installs itself."""
    config = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert "project" not in config
    assert "build-system" not in config


def test_tool_configuration_has_exactly_one_home():
    """pytest.ini and .coveragerc were folded into pyproject.toml. Two files claiming to
    configure one tool is a question about which one is live."""
    assert not (REPO_ROOT / "pytest.ini").exists()
    assert not (REPO_ROOT / ".coveragerc").exists()
    config = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert "pytest" in config["tool"]
    assert "coverage" in config["tool"]


def test_every_test_lives_in_a_tier_directory():
    """conftest.py fails collection on a stray, but only for tests it collects. This says
    the same thing about the tree itself."""
    strays = [
        str(path.relative_to(REPO_ROOT))
        for path in (REPO_ROOT / "tests").rglob("test_*.py")
        if not set(path.parts) & set(TIERS)
    ]
    assert strays == []


@pytest.mark.parametrize("tier", TIERS)
def test_each_tier_exists_and_holds_at_least_one_test(tier):
    """An empty tier is structure nobody earned."""
    directory = REPO_ROOT / "tests" / tier
    assert directory.is_dir()
    assert list(directory.glob("test_*.py"))


def test_no_tier_directory_exists_that_conftest_would_reject():
    """A directory under tests/ that is not a tier collects tests conftest.py then refuses,
    which is a confusing way to learn the tier list moved."""
    unexpected = [
        directory.name
        for directory in (REPO_ROOT / "tests").iterdir()
        if directory.is_dir() and directory.name not in TIERS and directory.name != "__pycache__"
    ]
    assert unexpected == []


def test_the_evaluation_tier_carries_its_verification_report():
    """The evaluation tier's manual half is only real if it is written down."""
    assert (REPO_ROOT / "tests" / "evaluation" / "REPORT.md").is_file()


def test_adrs_are_numbered_without_gaps_or_duplicates():
    """Renumbering an existing ADR breaks inbound links from the other platform repos, so
    the fix for a gap is always to add the missing number."""
    numbers = sorted(
        int(match.group(1))
        for path in (REPO_ROOT / "docs" / "adr").glob("*.md")
        if (match := re.match(r"^(\d{4})-[a-z0-9-]+\.md$", path.name))
    )
    assert numbers == list(range(1, len(numbers) + 1))


def test_every_adr_filename_is_well_formed():
    unparsed = [
        path.name
        for path in (REPO_ROOT / "docs" / "adr").glob("*.md")
        if not re.match(r"^\d{4}-[a-z0-9-]+\.md$", path.name)
    ]
    assert unparsed == []


@pytest.mark.parametrize(
    "path",
    [
        "README.md",
        "CLAUDE.md",
        "AGENTS.md",
        "pyproject.toml",
        "requirements.txt",
        "Dockerfile",
        "docker-compose.yml",
        ".dockerignore",
        ".gitignore",
        "tests/conftest.py",
    ],
)
def test_required_file_exists(path):
    assert (REPO_ROOT / path).is_file()


@pytest.mark.parametrize("workflow", ["ci.yml", "security.yml"])
def test_required_workflow_exists(workflow):
    assert (REPO_ROOT / ".github" / "workflows" / workflow).is_file()


def test_nothing_under_secrets_is_tracked():
    """secrets/ holds real credentials on a developer's disk. .gitignore covers *.txt, but
    an ignore rule is a default and `git add -f` is one flag away."""
    tracked = subprocess.run(
        ["git", "ls-files", "secrets/"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    assert tracked == []

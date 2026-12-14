import importlib.util
import re
import textwrap
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
REPOSITORY = "https://github.com/snodra/snodra-messaging-python"
MASCOT = (
    "https://raw.githubusercontent.com/snodra/snodra-messaging-python/main/docs/assets/brand/svg/snodra-messaging.svg"
)
ALLOWED_PREFIXES = (
    "https://snodra.damoreira.com/",
    "https://github.com/snodra/",
    "https://raw.githubusercontent.com/snodra/",
    "https://img.shields.io/",
    "https://pypi.org/",
)
CORE = "snodra-messaging"
PACKAGES = (
    CORE,
    "snodra-messaging-observability",
    "snodra-messaging-kafka",
    "snodra-messaging-rabbitmq",
    "snodra-messaging-mongo",
    "snodra-messaging-sql",
)
REPOSITORY_SECTIONS = [
    "What it is",
    "Install",
    "Add-ons",
    "A message type",
    "A handler",
    "An event",
    "Documentation",
    "Contributing",
    "Releases",
    "License",
]
CONTRIBUTING = "Branches off `main`, conventional commits, a pull request with a green workflow."
# Each README's Python blocks are snippet regions of these files: mypy checks them all, and pytest runs the tests.
SNIPPET_SOURCES = (
    "examples/quickstart/src/orders_quickstart/service.py",
    "examples/quickstart/tests/test_testing.py",
    "examples/quickstart/tests/test_hub.py",
    "packages/snodra-messaging-observability/tests/readme_observability.py",
    "packages/snodra-messaging-kafka/tests/readme_kafka.py",
    "packages/snodra-messaging-rabbitmq/tests/readme_rabbitmq.py",
    "packages/snodra-messaging-mongo/tests/readme_mongo.py",
    "packages/snodra-messaging-sql/tests/readme_sql.py",
)


def _package_readme(package: str) -> Path:
    return ROOT / "packages" / package / "README.md"


def _readmes() -> list[Path]:
    return [ROOT / "README.md", *(_package_readme(package) for package in PACKAGES)]


def _sections(text: str) -> list[str]:
    return re.findall(r"^## (.+)$", text, re.MULTILINE)


def _header(text: str, *, mascot: str, width: int, title: str) -> list[str]:
    """The header block's badge lines, once the block is checked to open the README in the shared shape."""
    pattern = (
        r'<p align="center">\n'
        rf'  <img alt="Snodra Messaging for Python mascot" src="{re.escape(mascot)}" width="{width}">\n'
        r"</p>\n\n"
        rf'<h1 align="center">{re.escape(title)}</h1>\n\n'
        r'<p align="center">\n(?:  [^<\n].*\n){1,3}</p>\n\n'
        r'<p align="center">\n((?:  <.*\n)+)</p>\n\n'
        r"---\n\n## "
    )
    match = re.match(pattern, text)
    assert match, f"{title}: the README does not open with the shared header block"
    return match.group(1).splitlines()


def _version() -> str:
    with (_package_readme(CORE).parent / "pyproject.toml").open("rb") as f:
        version: str = tomllib.load(f)["project"]["version"]
    return version


@pytest.mark.repo
def test_readme_follows_the_library_pattern() -> None:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")

    badges = _header(
        readme, mascot="docs/assets/brand/svg/snodra-messaging.svg", width=160, title="Snodra Messaging (Python)"
    )
    expected = [
        f"{REPOSITORY}/actions/workflows/ci.yml",
        "https://img.shields.io/pypi/v/snodra-messaging",
        "https://img.shields.io/badge/Python-",
        "https://snodra.damoreira.com/docs/messaging/python/",
        'href="LICENSE"',
    ]
    assert len(badges) == len(expected), badges
    for badge, needle in zip(badges, expected, strict=True):
        assert needle in badge, f"badge {badge!r} is not the expected {needle!r}"

    assert _sections(readme) == REPOSITORY_SECTIONS
    assert CONTRIBUTING in readme
    assert readme.rstrip().endswith("## License\n\n[Apache-2.0](LICENSE) © 2026 Guilherme D'Amoreira.")
    assert "https://snodra.damoreira.com/docs/messaging/python/testing/" in readme


@pytest.mark.repo
@pytest.mark.parametrize("package", PACKAGES)
def test_every_package_readme_follows_the_pattern(package: str) -> None:
    readme = _package_readme(package).read_text(encoding="utf-8")

    badges = _header(readme, mascot=MASCOT, width=120, title=package)
    assert len(badges) == 3, badges
    assert f"https://pypi.org/project/{package}/" in badges[0]
    assert f"https://img.shields.io/pypi/v/{package}" in badges[0]
    assert "https://img.shields.io/badge/docs-snodra.damoreira.com" in badges[1]
    assert f"{REPOSITORY}/blob/main/LICENSE" in badges[2]

    body = ["A message type", "A handler", "An event"] if package == CORE else ["Usage"]
    assert _sections(readme) == ["What it is", "Install", *body, "Documentation", "Contributing", "Releases", "License"]
    assert CONTRIBUTING in readme
    releases = readme.split("## Releases\n\n", 1)[1].split("\n\n## ", 1)[0]
    assert "\n" not in releases.strip(), f"{package}: Releases is one line"
    assert f"({REPOSITORY}#releases)" in releases
    assert readme.rstrip().endswith(
        f"## License\n\n[Apache-2.0]({REPOSITORY}/blob/main/LICENSE) © 2026 Guilherme D'Amoreira."
    )


@pytest.mark.repo
def test_readme_links_are_public() -> None:
    for path in _readmes():
        text = path.read_text(encoding="utf-8")
        links = re.findall(r"https?://[^\s\)\]\"\>]+", text)
        assert links, f"no links found in {path}"
        for link in links:
            assert any(link.startswith(prefix) for prefix in ALLOWED_PREFIXES), (
                f"link {link} in {path} does not start with an allowed prefix {ALLOWED_PREFIXES}"
            )

    # PyPI does not resolve a path of the repository: every link of a package README is absolute.
    for package in PACKAGES:
        text = _package_readme(package).read_text(encoding="utf-8")
        targets = re.findall(r"\]\(([^)]*)\)", text) + re.findall(r'(?:src|href)="([^"]*)"', text)
        assert targets, f"no links found in {package}'s README"
        relative = [target for target in targets if not target.startswith("https://")]
        assert not relative, f"relative links in {package}'s README: {relative}"


def _without_fmt(code: str) -> str:
    """The code without the formatter directives that keep an example's blank lines."""
    return "\n".join(line for line in code.splitlines() if line.strip() not in ("# fmt: off", "# fmt: on"))


@pytest.mark.repo
def test_every_python_block_of_the_readme_is_run() -> None:
    snippets: dict[str, str] = {}
    pattern = re.compile(r"^[ \t]*# snippet:([\w-]+) begin\n(.*?)\n[ \t]*# snippet:\1 end", re.MULTILINE | re.DOTALL)
    for source in SNIPPET_SOURCES:
        for match in pattern.finditer((ROOT / source).read_text(encoding="utf-8")):
            name = match.group(1)
            assert name not in snippets, f"two snippet regions are named {name}"
            snippets[name] = _without_fmt(textwrap.dedent(match.group(2)).strip())

    assert snippets, "no snippet regions found in the README's example sources"

    for path in _readmes():
        readme = path.read_text(encoding="utf-8")
        python_blocks = [
            textwrap.dedent(block).strip() for block in re.findall(r"```python\n(.*?)\n```", readme, re.DOTALL)
        ]
        assert python_blocks, f"no python blocks found in {path}"
        for block in python_blocks:
            assert block in snippets.values(), f"a python block of {path} is no snippet region:\n{block}"


@pytest.mark.repo
@pytest.mark.parametrize("source", SNIPPET_SOURCES)
def test_every_snippet_source_imports(source: str) -> None:
    # pytest collects only test_*.py, so the add-ons' readme_*.py would never run: loading each source here makes an
    # import-time error (a renamed export, a decorator that raises) fail the suite.
    name = "readme_snippets_" + re.sub(r"\W", "_", source.removesuffix(".py"))
    spec = importlib.util.spec_from_file_location(name, ROOT / source)
    assert spec is not None, f"{source} cannot be loaded"
    assert spec.loader is not None, f"{source} cannot be loaded"
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)


@pytest.mark.repo
def test_install_lines_name_the_version() -> None:
    version = _version()
    for path in _readmes():
        lines = [
            line.strip()
            for line in path.read_text(encoding="utf-8").splitlines()
            if line.strip().startswith("pip install")
        ]
        assert lines, f"no install line in {path}"
        for line in lines:
            pins = re.findall(r"'([a-z-]+)~=([^']*)'", line)
            assert pins, f"the install line names no version in {path}: {line}"
            for package, pinned in pins:
                assert package in PACKAGES, f"{package} is not published from here ({path}: {line})"
                assert pinned == version, f"{path} installs {package}~={pinned}, the release is {version}"

    for package in PACKAGES:
        readme = _package_readme(package).read_text(encoding="utf-8")
        assert f"pip install '{package}~={version}'" in readme, f"{package}'s README does not install it"

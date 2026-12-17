"""Check built distributions and write SHA-256 digests for the verified pair."""

import hashlib
import tarfile
import tomllib
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def check_files(names, required):
    missing = required.difference(names)
    if missing:
        raise ValueError(f"Missing distribution files: {sorted(missing)}")
    for name in names:
        if set(Path(name).parts).intersection(
            {".env", ".git", ".venv", "__pycache__", "instructions"}
        ):
            raise ValueError(f"Unexpected distribution file: {name}")


def main():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))[
        "project"
    ]
    stem = project["name"].replace("-", "_") + "-" + project["version"]
    wheel = ROOT / "dist" / f"{stem}-py3-none-any.whl"
    source = ROOT / "dist" / f"{stem}.tar.gz"
    modules = {
        p.relative_to(ROOT / "src").as_posix()
        for p in (ROOT / "src" / "pyflux").rglob("*.py")
    }
    with zipfile.ZipFile(wheel) as archive:
        if archive.testzip() is not None:
            raise ValueError("Invalid wheel checksum")
        check_files(
            archive.namelist(),
            modules
            | {
                "pyflux/py.typed",
                f"{stem}.dist-info/entry_points.txt",
                f"{stem}.dist-info/licenses/LICENSE",
            },
        )
    with tarfile.open(source) as archive:
        paths = {p.removeprefix(stem + "/") for p in archive.getnames()}
        check_files(
            paths,
            {"src/" + name for name in modules}
            | {
                "pyproject.toml",
                "README.md",
                "LICENSE",
                "CHANGELOG.md",
                "docs/release.md",
                "compose.yaml",
                "examples/api.py",
                "tests/unit/test_heap.py",
                "benchmarks/run_all.py",
                "reports/release/recovery.csv",
                "uv.lock",
            },
        )
    hashes = []
    for artifact in (wheel, source):
        with artifact.open("rb") as stream:
            hashes.append(
                f"{hashlib.file_digest(stream, 'sha256').hexdigest()}  {artifact.name}"
            )
    (ROOT / "dist" / "SHA256SUMS").write_bytes(
        ("\n".join(hashes) + "\n").encode("ascii")
    )
    print(*hashes, sep="\n")


if __name__ == "__main__":
    main()

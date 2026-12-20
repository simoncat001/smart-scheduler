"""Stage the exact scheduler sources under an independent distribution namespace."""
import argparse
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def stage_package(src, source, canonical, legacy):
    package = src.joinpath(*canonical.split("."))
    shims = src.joinpath(*legacy.split("."))
    package.mkdir(parents=True)
    shims.mkdir(parents=True)
    for path in sorted(source.glob("*.py")):
        shutil.copy2(path, package / path.name)
        if path.stem == "__init__":
            shim = f"from {canonical} import *\n"
        else:
            shim = (
                "from importlib import import_module\n"
                "import sys\n\n"
                f'sys.modules[__name__] = import_module("{canonical}.{path.stem}")\n'
            )
        (shims / path.name).write_text(shim, encoding="utf-8")
    return package


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("outdir", type=Path, help="destination for the wheel and optional source distribution")
    parser.add_argument("--sdist", action="store_true", help="also build a pip-installable source distribution")
    args = parser.parse_args()
    outdir = args.outdir.resolve()
    outdir.mkdir(parents=True, exist_ok=True)
    packaging = Path(__file__).resolve().parent
    backend = packaging.parents[1] / "backend"
    with tempfile.TemporaryDirectory(prefix="assistant-runtime-build-") as temp:
        staging = Path(temp)
        for name in ("pyproject.toml", "README.md"):
            shutil.copy2(packaging / name, staging / name)
        src = staging / "src"
        namespace = src / "smart_scheduler_assistant"
        shutil.copytree(packaging / "src" / "smart_scheduler_assistant", namespace)
        stage_package(src, backend / "app/assistant_runtime", "smart_scheduler_assistant.runtime", "app.assistant_runtime")
        hermes = stage_package(src, backend / "app/vendor/hermes_core",
                               "smart_scheduler_assistant.vendor.hermes_core", "app.vendor.hermes_core")
        (namespace / "vendor/__init__.py").touch()
        shutil.copy2(backend / "app/vendor/hermes_core/LICENSE", hermes / "LICENSE")
        for guide in sorted(packaging.glob("*.md")):
            shutil.copy2(guide, namespace / guide.name)
        subprocess.run([
            sys.executable, "-m", "pip", "wheel", "--disable-pip-version-check",
            "--no-deps", "--no-build-isolation", "--wheel-dir", str(outdir), str(staging)
        ], check=True)
        if args.sdist:
            subprocess.run([sys.executable, "-c",
                            "import sys; from setuptools.build_meta import build_sdist; build_sdist(sys.argv[1])",
                            str(outdir)], cwd=staging, check=True)


if __name__ == "__main__":
    main()

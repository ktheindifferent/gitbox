"""Build the Rust CLI and three comparison helpers from the exact parity fixture."""
import argparse
from pathlib import Path
import shutil
import subprocess
import tempfile

from gitbox_parity import PIN


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkout", type=Path, help="Git repository containing the pinned Rust revision")
    parser.add_argument("target", type=Path, help="Cargo target directory for comparison binaries")
    args = parser.parse_args()
    git = ["git", "-C", args.checkout.resolve()]
    if subprocess.run([*git, "cat-file", "-e", f"{PIN}^{{commit}}"], stderr=subprocess.DEVNULL).returncode:
        parser.error(f"{args.checkout} lacks Gitbox {PIN}. Fetch the commit or supply a full Gitbox checkout.")
    target = args.target.resolve()
    target.mkdir(parents=True, exist_ok=True)
    examples = Path(__file__).resolve().parents[1] / "tests/reference"
    with tempfile.TemporaryDirectory(dir=target) as directory:
        # Build the historical tree, never the caller's index or working files.
        source = Path(directory)
        archive = source / "gitbox.tar"
        subprocess.run([*git, "archive", "--format=tar", "-o", archive, PIN], check=True)
        subprocess.run(["tar", "-xf", archive, "-C", source], check=True)
        for kind in ("archive", "dataset"):
            shutil.copyfile(examples / f"{kind}.rs", source / "examples" / f"reference_{kind}.rs")
        subprocess.run([
            "cargo", "build", "--locked", "--target-dir", target, "--bin", "gitbox",
            "--example", "research_export", "--example", "reference_archive",
            "--example", "reference_dataset",
        ], cwd=source, check=True)
    print(f"Built Rust Gitbox {PIN} in {target / 'debug'}")


if __name__ == "__main__":
    main()

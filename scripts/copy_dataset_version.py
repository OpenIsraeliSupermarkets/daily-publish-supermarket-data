#!/usr/bin/env python3
"""Copy one version of a Kaggle dataset into another dataset, as a new version.

Made to fill a missed day on the production dataset from the test dataset:
  python scripts/copy_dataset_version.py \
      --source erlichsefi/test-super-dataset-2 --version 1397 \
      --destination erlichsefi/israeli-supermarkets-2024 [--apply]

Run by .github/workflows/copy_dataset_version.yml on the production machine.

Steps:
  1. download exactly that version of the source (never "latest": the system
     test publishes small versions to the test dataset all day);
  2. compare its files with the destination's current version and print both;
  3. stop if the source has fewer per-chain archives than the destination,
     which is what a system-test version looks like;
  4. only with --apply: take the destination's next index and upload the
     files as its new version. Without --apply nothing is uploaded.

Needs KAGGLE_API_TOKEN in the environment.
"""

import argparse
import os
import shutil
import sys
import tempfile

# Run from the repo root or from scripts/.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def archives(files):
    """The per-chain zip archives in a dataset's file list."""
    return sorted(name for name in files if name.endswith(".zip"))


def copy_problems(source_files, destination_files):
    """Why the source version should not replace the destination's, or []."""
    problems = []
    source_zips, destination_zips = archives(source_files), archives(destination_files)
    if not source_zips:
        problems.append("the source version has no chain archives (.zip)")
    missing = sorted(set(destination_zips) - set(source_zips))
    if missing:
        problems.append(
            f"the source version has {len(source_zips)} chain archives and the "
            f"destination has {len(destination_zips)}; missing from the source: "
            + ", ".join(missing)
        )
    return problems


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source", required=True)
    parser.add_argument("--version", required=True, type=int)
    parser.add_argument("--destination", required=True)
    parser.add_argument(
        "--apply", action="store_true", help="upload; without it, only compare"
    )
    args = parser.parse_args(argv)

    # pylint: disable=import-outside-toplevel
    import kagglehub
    from remotes.long_term.kaggle import KaggleUploader

    # Step 1: exactly that version of the source.
    handle = f"{args.source}/versions/{args.version}"
    print(f"Downloading {handle} ...")
    downloaded = kagglehub.dataset_download(handle, force_download=True)
    source_files = sorted(os.listdir(downloaded))

    # Step 2: what each side holds.
    destination = KaggleUploader(args.destination)
    destination_files = sorted(destination.list_files())
    print(f"\n{handle}: {len(source_files)} files")
    for name in source_files:
        size = os.path.getsize(os.path.join(downloaded, name))
        print(f"  {name}  {size / 1048576:.1f} MB")
    print(f"\n{args.destination} (current version): {len(destination_files)} files")
    for name in destination_files:
        print(f"  {name}")

    # Step 3: refuse a version that would drop chains.
    problems = copy_problems(source_files, destination_files)
    if problems:
        print("\nNot copying:\n  " + "\n  ".join(problems))
        return 1
    if not args.apply:
        print("\nDry run: the copy looks complete. Run again with apply to upload.")
        return 0

    # Step 4: the destination's next index, then the upload.
    with tempfile.TemporaryDirectory() as staging:
        for name in source_files:
            if name != "index.json":
                shutil.copy2(os.path.join(downloaded, name), staging)
        uploader = KaggleUploader(args.destination, dataset_path=staging)
        uploader.increase_index()
        uploader.upload_to_dataset(f"Copy of {handle}, to fill a missed daily publish")
    print(f"\nUploaded {len(source_files)} files to {args.destination}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python
"""Deploy zensical-built docs with mike's versioned gh-pages machinery.

Builds docs with zensical, then uses mike's Python API to commit
the built site into a versioned directory on the gh-pages branch.
"""

import argparse
import os
import subprocess

from mike import commands, git_utils
from mike.git_utils import GitEmptyCommit, GitError
from mike.mkdocs_utils import docs_version_var

# zensical is only in the docs group, as it needs Python 3.11+, newer than the type check's Python 3.10
from zensical.config import parse_config  # pyright: ignore[reportMissingImports]

# The main-branch and release workflows both push the docs branch, and can run at the same time.
PUSH_ATTEMPTS = 5


def deploy(cfg, args) -> bool:
    """Commit the built site into its version directory on the docs branch. Returns whether anything changed."""
    try:
        with commands.deploy(
            cfg,
            args.version,
            aliases=args.aliases,
            update_aliases=args.update_aliases,
            branch=args.branch,
        ):
            pass  # nothing to do — zensical already built into site_dir
    except GitEmptyCommit:
        print("Docs unchanged, nothing to deploy.")
        return False
    return True


def main():
    parser = argparse.ArgumentParser(
        description="Build docs with zensical and deploy with mike versioning",
    )
    parser.add_argument("version", help="version to deploy this build to")
    parser.add_argument("aliases", nargs="*", help="additional aliases for this build")
    parser.add_argument("-u", "--update-aliases", action="store_true")
    parser.add_argument("-p", "--push", action="store_true")
    parser.add_argument("-b", "--branch", default="gh-pages")
    parser.add_argument("-r", "--remote", default="origin")
    parser.add_argument("-F", "--config-file", default="zensical.toml")
    args = parser.parse_args()

    # Build with zensical, setting the version env var that mike normally sets
    env = os.environ.copy()
    env[docs_version_var] = args.version
    subprocess.run(["zensical", "build", "--clean", "--config-file", args.config_file], check=True, env=env)

    # mike reads the built site from site_dir
    cfg = parse_config(args.config_file)

    # Deploy using mike's git machinery — site_dir is already populated by zensical
    if not args.push:
        deploy(cfg, args)
        return

    for attempt in range(1, PUSH_ATTEMPTS + 1):
        if not deploy(cfg, args):
            return
        try:
            git_utils.push_branch(args.remote, args.branch)
            return
        except GitError as e:
            if attempt == PUSH_ATTEMPTS:
                raise
            # another deployment pushed first: redo ours on top of it
            print(f"Pushing {args.branch} failed (attempt {attempt}/{PUSH_ATTEMPTS}): {e}. Retrying.")
            subprocess.run(["git", "fetch", args.remote, f"+{args.branch}:{args.branch}"], check=True)


if __name__ == "__main__":
    main()

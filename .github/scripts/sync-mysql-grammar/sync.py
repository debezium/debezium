#!/usr/bin/env python3
#
# Synchronizes the Debezium MySQL grammar (Oracle version) with the upstream Oracle MySQL grammar
# (antlr/grammars-v4) using a three-way merge:
#
#   BASE   -> last upstream revision in sync (recorded in the manifest as upstream.last-synced-sha)
#   OURS   -> current Debezium grammar
#   THEIRS -> latest upstream revision
#
# Usage: sync.py <command>
#
#   merge    Fetches upstream and merges in a temporary directory (NEVER touches the working tree or the manifest).
#            Writes <OUT_DIR>/status (no-changes | merged | conflict), report.md and the merge results.
#   apply    Copies the clean merge result into the Debezium grammar files (only valid after status 'merged').
#   bump     Records the merged upstream commit in the manifest (to run only after the validation succeeded).
#   draft    Copies the merge result (with conflict markers, if any) and the report to <manifest dir>/pending/.
#            Used when manual resolution is needed.
#   resolve  Copies resolved files from <manifest dir>/pending/ to their final grammar locations, checks that
#            no conflict markers remain, extracts the target upstream SHA from the pending report, updates the
#            manifest, and removes the pending/ directory. Used after a manual resolution of conflicts.

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

CONFLICT_MARKER = re.compile(r"^(<{7}|={7}|>{7}|\|{7})", re.MULTILINE)
SHA40 = re.compile(r"[a-f0-9]{40}")

# Only the grammar name, superClass and tokenVocab lines are renamed ,
# so that BASE and THEIRS become comparable with OURS.
NORMALIZE_RULES = (
    re.compile(r"^lexer grammar "),
    re.compile(r"^parser grammar "),
    re.compile(r"^\s*superClass\s*="),
    re.compile(r"^\s*tokenVocab\s*="),
)


def fail(message: str) -> "NoReturn":
    print(f"ERROR: {message}", file=sys.stderr)
    sys.exit(2)


def run(args: list[str], check: bool = True, text: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(args, check=check, text=text, capture_output=True)


def git(repo: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess:
    return run(["git", "-C", str(repo), *args], check=check)


def normalize(content: str) -> str:
    lines = content.replace("\r", "").split("\n")
    for i, line in enumerate(lines):
        if any(rule.match(line) for rule in NORMALIZE_RULES):
            lines[i] = line.replace("MySQL", "MySql", 1)
    return "\n".join(lines)


def set_output(key: str, value: str) -> None:
    output = os.environ.get("GITHUB_OUTPUT")
    if output:
        with open(output, "a", encoding="utf-8") as handle:
            handle.write(f"{key}={value}\n")


class Sync:
    def __init__(self) -> None:
        self.repo_root = Path(os.environ.get("REPO_ROOT") or self._git_toplevel())
        self.manifest = Path(
            os.environ.get("MANIFEST")
            or self.repo_root / "debezium-ddl-parser/upstream-sync/mysql-grammar.properties"
        )
        self.out_dir = Path(os.environ.get("OUT_DIR") or self.repo_root / "target/mysql-grammar-sync")

    @staticmethod
    def _git_toplevel() -> str:
        return run(["git", "rev-parse", "--show-toplevel"]).stdout.strip()

    def manifest_value(self, key: str) -> str:
        for line in self.manifest.read_text(encoding="utf-8").splitlines():
            if line.startswith(f"{key}="):
                value = line.split("=", 1)[1]
                if value:
                    return value
        fail(f"Missing '{key}' in {self.manifest}")

    def tracked_files(self) -> list[tuple[str, str]]:
        # Each entry is "<upstream file name>:<Debezium file path relative to the repository root>".
        entries = self.manifest_value("upstream.files").split(",")
        return [(entry.split(":", 1)[0], entry.split(":", 1)[1]) for entry in entries]

    @property
    def pending_dir(self) -> Path:
        return self.manifest.parent / "pending"

    def read_status(self) -> str:
        status_file = self.out_dir / "status"
        if not status_file.exists():
            fail("No merge result found, run 'merge' first")
        return status_file.read_text(encoding="utf-8").strip()

    def require_status(self, expected: str, command: str) -> None:
        status = self.read_status()
        if status != expected:
            fail(f"'{command}' requires merge status '{expected}' but it is '{status}'")

    def bump_manifest(self, new_sha: str) -> None:
        lines = self.manifest.read_text(encoding="utf-8").splitlines(keepends=True)
        for i, line in enumerate(lines):
            if line.startswith("upstream.last-synced-sha="):
                lines[i] = f"upstream.last-synced-sha={new_sha}\n"
        self.manifest.write_text("".join(lines), encoding="utf-8")

    # --- commands --------------------------------------------------------------------------------

    def merge(self) -> None:
        repo = self.manifest_value("upstream.repository")
        branch = self.manifest_value("upstream.branch")
        directory = self.manifest_value("upstream.directory")
        base = self.manifest_value("upstream.last-synced-sha")

        if self.out_dir.exists():
            shutil.rmtree(self.out_dir)
        merged_dir = self.out_dir / "merged"
        merged_dir.mkdir(parents=True)

        up = self.out_dir / "upstream"
        git(self.repo_root, "init", "-q", str(up))
        git(up, "remote", "add", "origin", repo)
        if git(up, "fetch", "-q", "--filter=blob:none", "origin", branch, check=False).returncode != 0:
            git(up, "fetch", "-q", "origin", branch)

        if git(up, "cat-file", "-e", f"{base}^{{commit}}", check=False).returncode != 0:
            fail(f"Baseline {base} not found in {repo} ({branch}). Establish the baseline again, do not merge.")

        tracked = self.tracked_files()
        paths = [f"{directory}/{upname}" for upname, _ in tracked]

        if git(up, "diff", "--quiet", base, "FETCH_HEAD", "--", *paths, check=False).returncode == 0:
            (self.out_dir / "status").write_text("no-changes\n", encoding="utf-8")
            set_output("status", "no-changes")
            print(f"Upstream grammar files unchanged since {base}.")
            return

        theirs = git(up, "log", "-1", "--format=%H", "FETCH_HEAD", "--", *paths).stdout.strip()
        url = repo[:-4] if repo.endswith(".git") else repo

        conflicts = 0
        details = []
        for upname, dbzname in tracked:
            base_content = git(up, "show", f"{base}:{directory}/{upname}").stdout
            theirs_content = git(up, "show", f"{theirs}:{directory}/{upname}").stdout
            base_tmp = self.out_dir / "base.tmp"
            theirs_tmp = self.out_dir / "theirs.tmp"
            ours_tmp = self.out_dir / "ours.tmp"
            base_tmp.write_text(normalize(base_content), encoding="utf-8")
            theirs_tmp.write_text(normalize(theirs_content), encoding="utf-8")
            shutil.copyfile(self.repo_root / dbzname, ours_tmp)

            basename = Path(dbzname).name
            result = subprocess.run(
                [
                    "git", "merge-file", "-p", "--diff3",
                    "-L", f"debezium ({basename})",
                    "-L", f"base upstream {base[:8]}",
                    "-L", f"upstream {theirs[:8]}",
                    str(ours_tmp), str(base_tmp), str(theirs_tmp),
                ],
                text=True,
                capture_output=True,
            )
            if result.returncode > 127:
                fail(f"git merge-file failed for {upname}")
            (merged_dir / upname).write_text(result.stdout, encoding="utf-8")

            conflicts += result.returncode
            status_text = "merged cleanly" if result.returncode == 0 else f"**{result.returncode} conflict(s)**"
            details.append(f"- `{dbzname}`: {status_text}")

        for tmp in ("base.tmp", "theirs.tmp", "ours.tmp"):
            (self.out_dir / tmp).unlink(missing_ok=True)

        status = "merged" if conflicts == 0 else "conflict"
        (self.out_dir / "status").write_text(f"{status}\n", encoding="utf-8")
        (self.out_dir / "new-sha").write_text(f"{theirs}\n", encoding="utf-8")

        merge_cell = (
            "completed, no conflicts"
            if status == "merged"
            else f"**CONFLICTS DETECTED ({conflicts}), manual resolution required**"
        )
        commit_log = git(
            up, "log",
            f"--format=- [`%h`]({url}/commit/%H) %s (%an, %ad)", "--date=short",
            f"{base}..FETCH_HEAD", "--", *paths,
        ).stdout.rstrip("\n")

        report = "\n".join(
            [
                "## MySQL grammar sync with upstream",
                "",
                "| | |",
                "|---|---|",
                f"| Upstream | [`{repo}`]({url}) (`{branch}`, `{directory}`) |",
                f"| Previous upstream commit | [`{base}`]({url}/commit/{base}) |",
                f"| New upstream commit | [`{theirs}`]({url}/commit/{theirs}) |",
                f"| Compare | {url}/compare/{base}...{theirs} |",
                f"| Three-way merge | {merge_cell} |",
                "",
                "### Grammar files",
                "",
                *details,
                "",
                "### Upstream commits since the previous baseline",
                "",
                commit_log,
                "",
            ]
        )
        (self.out_dir / "report.md").write_text(report, encoding="utf-8")

        set_output("status", status)
        set_output("base-sha", base)
        set_output("new-sha", theirs)
        set_output("conflicts", str(conflicts))
        print(f"Merge status: {status} ({conflicts} conflict(s)), {base[:8]} -> {theirs[:8]}")
        print(f"Report: {self.out_dir / 'report.md'}")

    def apply(self) -> None:
        self.require_status("merged", "apply")
        for upname, dbzname in self.tracked_files():
            shutil.copyfile(self.out_dir / "merged" / upname, self.repo_root / dbzname)
        print("Grammar files updated, baseline NOT yet bumped.")

    def bump(self) -> None:
        self.require_status("merged", "bump")
        new_sha = (self.out_dir / "new-sha").read_text(encoding="utf-8").strip()
        self.bump_manifest(new_sha)
        print(f"Baseline bumped to {new_sha}")

    def draft(self) -> None:
        self.read_status()  # fails if 'merge' was not run first
        pending = self.pending_dir
        if pending.exists():
            shutil.rmtree(pending)
        pending.mkdir(parents=True)
        for upname, dbzname in self.tracked_files():
            shutil.copyfile(self.out_dir / "merged" / upname, pending / f"{Path(dbzname).name}.merged")
        shutil.copyfile(self.out_dir / "report.md", pending / "REPORT.md")
        print(f"Merge result staged in {pending} for a draft pull request, grammar files and baseline untouched.")

    def resolve(self) -> None:
        pending = self.pending_dir
        if not pending.is_dir():
            fail(f"Pending directory '{pending}' does not exist. Nothing to resolve.")
        report = pending / "REPORT.md"
        if not report.is_file():
            fail(f"Missing '{report}'.")

        tracked = self.tracked_files()
        for _, dbzname in tracked:
            pending_file = pending / f"{Path(dbzname).name}.merged"
            if not pending_file.is_file():
                fail(f"Missing pending file '{pending_file}'.")
            if CONFLICT_MARKER.search(pending_file.read_text(encoding="utf-8")):
                fail(f"Conflict markers still present in '{pending_file}'. Resolve all conflicts before running resolve.")

        new_sha = ""
        for line in report.read_text(encoding="utf-8").splitlines():
            if line.startswith("| New upstream commit |"):
                match = SHA40.search(line)
                if match:
                    new_sha = match.group(0)
                break
        if not new_sha:
            fail(f"Could not extract new upstream SHA from '{report}'.")

        for _, dbzname in tracked:
            pending_file = pending / f"{Path(dbzname).name}.merged"
            target = self.repo_root / dbzname
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(pending_file, target)
            print(f"Updated: {dbzname}")

        self.bump_manifest(new_sha)
        print(f"Baseline bumped to {new_sha} in {self.manifest}")

        shutil.rmtree(pending)
        print(f"Removed {pending}")
        print("Resolution complete. Run parser tests and build to verify.")


def main(argv: list[str]) -> None:
    commands = ("merge", "apply", "bump", "draft", "resolve")
    command = argv[1] if len(argv) > 1 else ""
    if command not in commands:
        fail(f"Usage: {Path(argv[0]).name} {'|'.join(commands)}")
    getattr(Sync(), command)()


if __name__ == "__main__":
    main(sys.argv)

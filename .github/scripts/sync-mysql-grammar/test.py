#!/usr/bin/env python3
#
# Offline self-test of sync.py. Uses a local git repository as a fake "upstream" and a temporary directory
# as a fake Debezium repository, so it needs no network access.
#
# Usage: python3 .github/scripts/sync-mysql-grammar/test.py

import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

SYNC = Path(__file__).resolve().parent / "sync.py"
DIR = "sql/mysql/Oracle"
DBZ_PATH = "grammar"

failures = 0


def check(desc: str, ok: bool) -> None:
    global failures
    if ok:
        print(f"  ok   - {desc}")
    else:
        print(f"  FAIL - {desc}")
        failures += 1


def git(repo: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True)


def body() -> str:
    return "".join(f"rule{i}\n    : TOKEN{i}\n    ;\n" for i in range(1, 21))


def write_upstream(up: Path, kind: str, *subs: tuple[str, str]) -> None:
    name = "MySQLLexer" if kind == "lexer" else "MySQLParser"
    text = (
        f"{kind} grammar {name};\n\n"
        "options {\n    superClass = MySQLParserBase;\n    tokenVocab = MySQLLexer;\n}\n\n"
        f"// Insert here @header for {kind}.\n\n" + body()
    )
    for pattern, repl in subs:
        text = re.sub(pattern, repl, text, flags=re.MULTILINE)
    (up / DIR / f"{name}.g4").write_text(text, encoding="utf-8")


def main() -> None:
    tmp = Path(tempfile.mkdtemp())
    try:
        run_scenarios(tmp)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    if failures:
        print(f"{failures} check(s) failed")
        sys.exit(1)
    print("All checks passed")


def run_scenarios(tmp: Path) -> None:
    up = tmp / "upstream"
    dbz = tmp / "debezium"
    (up / DIR).mkdir(parents=True)
    (dbz / DBZ_PATH).mkdir(parents=True)
    (dbz / "meta").mkdir(parents=True)

    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t",
        "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t",
    }
    os.environ.update(env)

    git(up, "init", "-q", "-b", "master", ".")
    write_upstream(up, "lexer")
    write_upstream(up, "parser")
    git(up, "add", "-A")
    git(up, "commit", "-q", "-m", "base")
    base = subprocess.run(["git", "-C", str(up), "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()

    # Debezium copies = base + customizations: renames, header block, edited TOKEN10, extra VECTOR rule.
    for kind in ("Lexer", "Parser"):
        text = (up / DIR / f"MySQL{kind}.g4").read_text(encoding="utf-8")
        text = text.replace("MySQL", "MySql")
        text = re.sub(r"^// Insert here @header.*$",
                      f"@header {{ import io.debezium.antlr.mysql.MySql{kind}Base; }}", text, flags=re.MULTILINE)
        text = text.replace("TOKEN10", "TOKEN10 | DEBEZIUM_CUSTOM")
        text += "vector\n    : VECTOR_SYMBOL\n    ;\n"
        (dbz / DBZ_PATH / f"MySql{kind}.g4").write_text(text, encoding="utf-8")

    manifest = dbz / "meta" / "manifest.properties"

    def write_manifest(sha: str) -> None:
        manifest.write_text(
            f"upstream.repository={up}\n"
            "upstream.branch=master\n"
            f"upstream.directory={DIR}\n"
            f"upstream.files=MySQLLexer.g4:{DBZ_PATH}/MySqlLexer.g4,MySQLParser.g4:{DBZ_PATH}/MySqlParser.g4\n"
            f"upstream.last-synced-sha={sha}\n",
            encoding="utf-8",
        )

    out = tmp / "out"

    def sync(*args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["python3", str(SYNC), *args],
            env={**os.environ, "REPO_ROOT": str(dbz), "MANIFEST": str(manifest),
                 "OUT_DIR": str(out), "GITHUB_OUTPUT": os.devnull},
            capture_output=True, text=True,
        )

    def ok(*args: str) -> bool:
        return sync(*args).returncode == 0

    def refused(*args: str) -> bool:
        return sync(*args).returncode != 0

    def status() -> str:
        return (out / "status").read_text(encoding="utf-8").strip()

    def grammar(name: str) -> str:
        return (dbz / DBZ_PATH / name).read_text(encoding="utf-8")

    def snapshot() -> str:
        return "".join(grammar(n) for n in ("MySqlLexer.g4", "MySqlParser.g4")) + manifest.read_text(encoding="utf-8")

    write_manifest(base)

    print("Scenario 1: upstream unchanged")
    before = snapshot()
    check("sync succeeds", ok("merge"))
    check("status is no-changes", status() == "no-changes")
    check("apply is refused", refused("apply"))
    check("nothing changed", snapshot() == before)

    print("Scenario 2: non-overlapping upstream change (with CRLF) merges cleanly")
    write_upstream(up, "lexer", (r"TOKEN3$", "TOKEN3 | UPSTREAM_NEW"))
    write_upstream(up, "parser", (r"TOKEN15$", "TOKEN15 | UPSTREAM_NEW"))
    parser_path = up / DIR / "MySQLParser.g4"
    parser_path.write_bytes(parser_path.read_text(encoding="utf-8").replace("\n", "\r\n").encode("utf-8"))
    git(up, "commit", "-q", "-a", "-m", "upstream change")
    new = subprocess.run(["git", "-C", str(up), "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
    before = snapshot()
    check("sync succeeds", ok("merge"))
    check("status is merged", status() == "merged")
    check("grammar not touched by merge", snapshot() == before)
    check("manifest not touched by merge", base in manifest.read_text(encoding="utf-8"))
    report = (out / "report.md").read_text(encoding="utf-8")
    check("report lists previous and new SHA", base in report and new in report)
    check("apply succeeds", ok("apply"))
    check("upstream change in lexer taken", "TOKEN3 | UPSTREAM_NEW" in grammar("MySqlLexer.g4"))
    check("upstream change in parser taken", "TOKEN15 | UPSTREAM_NEW" in grammar("MySqlParser.g4"))
    check("customization rule edit kept", "TOKEN10 | DEBEZIUM_CUSTOM" in grammar("MySqlLexer.g4"))
    check("customization header kept", "import io.debezium.antlr.mysql.MySqlParserBase;" in grammar("MySqlParser.g4"))
    check("customization extra rule kept", "VECTOR_SYMBOL" in grammar("MySqlParser.g4"))
    check("renames kept (superClass)", "superClass = MySqlParserBase;" in grammar("MySqlParser.g4"))
    check("no CRLF introduced", "\r" not in grammar("MySqlParser.g4"))
    check("no conflict markers", "<<<<<<<" not in grammar("MySqlParser.g4"))
    check("bump succeeds", ok("bump"))
    check("manifest bumped to new SHA", f"upstream.last-synced-sha={new}" in manifest.read_text(encoding="utf-8"))
    check("second run is a no-op", ok("merge"))
    check("second run reports no-changes", status() == "no-changes")

    print("Scenario 3: overlapping change is a conflict")
    write_upstream(up, "lexer", (r"TOKEN3$", "TOKEN3 | UPSTREAM_NEW"), (r"TOKEN10$", "TOKEN10 | UPSTREAM_CONFLICT"))
    git(up, "commit", "-q", "-a", "-m", "upstream conflicting change")
    conflicting = subprocess.run(["git", "-C", str(up), "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
    before = snapshot()
    check("sync succeeds (conflict is reportable)", ok("merge"))
    check("status is conflict", status() == "conflict")
    check("conflict markers only in merge output", "<<<<<<<" in (out / "merged" / "MySQLLexer.g4").read_text(encoding="utf-8"))
    check("report flags the conflict", "CONFLICTS DETECTED" in (out / "report.md").read_text(encoding="utf-8"))
    check("apply is refused", refused("apply"))
    check("bump is refused", refused("bump"))
    check("grammar and manifest unchanged", snapshot() == before)
    check("draft succeeds", ok("draft"))
    pending = dbz / "meta" / "pending"
    check("draft wrote the merge result", (pending / "MySqlLexer.g4.merged").is_file())
    check("grammar and manifest unchanged after draft", snapshot() == before)

    print("Scenario 3b: resolve")
    check("resolve fails if conflict markers remain", refused("resolve"))
    for merged in pending.glob("*.merged"):
        cleaned = [
            line for line in merged.read_text(encoding="utf-8").splitlines(keepends=True)
            if not re.match(r"^(<{7}|={7}|>{7}|\|{7})", line)
        ]
        merged.write_text("".join(cleaned), encoding="utf-8")
    check("resolve succeeds after markers removed", ok("resolve"))
    check("resolved lexer applied", (dbz / DBZ_PATH / "MySqlLexer.g4").is_file())
    check("manifest bumped to conflicting SHA", f"upstream.last-synced-sha={conflicting}" in manifest.read_text(encoding="utf-8"))
    check("pending directory deleted", not pending.exists())
    check("no conflict markers in applied files", "<<<<<<<" not in grammar("MySqlLexer.g4"))

    print("Scenario 4: unknown baseline refused")
    write_manifest("0" * 40)
    check("sync fails", refused("merge"))


if __name__ == "__main__":
    main()

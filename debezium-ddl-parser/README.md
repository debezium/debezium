# MySQL Oracle Grammar Files

This document describes the MySQL grammar files located at:
- `src/main/antlr4/io/debezium/ddl/parser/mysql/generated/MySqlLexer.g4`
- `src/main/antlr4/io/debezium/ddl/parser/mysql/generated/MySqlParser.g4`

These ANTLR grammar files are used by Debezium to parse MySQL DDL statements from the binlog and track how table schemas evolve over time.
The grammars are based on Oracle's official MySQL grammar, which provides accurate and up-to-date parsing support for MySQL 8.0+ syntax. We maintain customized copies of these grammar files with several customizations needed for Debezium's use case.

## Source

The MySQL ANTLR grammar files in this module are taken from the official Oracle MySQL grammar in the grammars-v4 repository:

- [`MySQLLexer.g4`](https://github.com/antlr/grammars-v4/blob/master/sql/mysql/Oracle/MySQLLexer.g4)
- [`MySQLParser.g4`](https://github.com/antlr/grammars-v4/blob/master/sql/mysql/Oracle/MySQLParser.g4)

## Customizations Applied

All Debezium-specific customizations applied to the upstream Oracle MySQL grammar are documented in:

👉 [`mysql-grammar-customizations.md`](src/main/resources/doc/mysql-grammar-customizations.md)

Whenever you introduce a new grammar customization or modify an existing one, update `mysql-grammar-customizations.md` as well.

## Upgrading Grammar Files

The grammar is synchronized with upstream by a GitHub Actions workflow, `.github/workflows/mysql-grammar-sync.yml`,
which runs weekly.
It performs a Git three-way merge (`git merge-file`):

|        |                                                                                                     |
|--------|-----------------------------------------------------------------------------------------------------|
| BASE   | upstream revision recorded in `upstream-sync/mysql-grammar.properties` (`upstream.last-synced-sha`) |
| OURS   | the customized grammar in this repository                                                           |
| THEIRS | the latest upstream revision of `MySQLLexer.g4` and `MySQLParser.g4`                                |

### What the workflow does

1. Fetches `antlr/grammars-v4` and checks whether the tracked files changed since the recorded SHA. If not, it stops: no branch, no pull request.
2. Runs the three-way merge in a temporary directory.
3. If an open pull request labelled `mysql-grammar-sync` already proposes exactly this merge (same previous and new upstream SHA, so upstream has not moved since it was opened), it leaves that pull request untouched and avoids opening a new one. 
4. If the merge is clean, applies it and runs ANTLR generation, compilation and the MySQL DDL parser tests. If the tests pass, it updates the `upstream.last-synced-sha` in the manifest and commits the changes to a new branch `automation/mysql-grammar-sync-<yyyy-mm-dd>-<run-id>`.
5. Opens a pull request. It lists the previous and new upstream SHA,
   a compare link, the upstream commits, the merge result per file and the validation result.
6. Closes any earlier open pull request labelled `mysql-grammar-sync`, so only the most recent sync pull request stays open (the old branch is kept, so manual work on a draft is never lost)
7. The pull request is **never merged automatically**.

| Merge     | Tests   | Result                                                                                                                                                    |
|-----------|---------|-----------------------------------------------------------------------------------------------------------------------------------------------------------|
| clean     | pass    | Regular pull request: grammar files changed and `upstream.last-synced-sha` update                                                                         |
| clean     | fail    | **Draft** pull request titled `[NEEDS MANUAL MERGE]`: grammar files and baseline unchanged, merge result in `upstream-sync/pending/`                      |
| conflicts | not run | **Draft** pull request titled `[NEEDS MANUAL MERGE]`: grammar files and baseline unchanged, merge result with conflict markers in `upstream-sync/pending/` |

The baseline is only ever updated together with a successful validation.

### Resolving a draft pull request manually

1. Check out the pull request branch.
2. Edit the parked files `upstream-sync/pending/MySqlLexer.g4.merged` and `MySqlParser.g4.merged` in place to resolve all conflicts.
   Conflict regions use the `diff3` style (`<<<<<<<` Debezium, `|||||||` upstream base, `=======`/`>>>>>>>` new upstream)
   so both sides and the base version are visible. Keep the Debezium customization and the upstream change as appropriate.
3. Run the automated resolution command:
   ```bash
   python3 .github/scripts/sync-mysql-grammar/sync.py resolve
   ```
   This will:
   - verify that no conflict markers (`<<<<<<<`, `=======`, `>>>>>>>`, `|||||||`) remain in the pending files,
   - copy the resolved grammar files into `src/main/antlr4/io/debezium/ddl/parser/mysql/generated/`,
   - update `upstream.last-synced-sha` in `upstream-sync/mysql-grammar.properties` to the target upstream commit recorded in the pending report,
   - delete the `upstream-sync/pending/` directory.
4. Build and test to verify the grammar and parser tests pass:
   ```bash
   ./mvnw clean install -pl debezium-ddl-parser,debezium-connector-binlog,debezium-connector-mysql -am -DskipITs
   ```
5. If an upstream change makes a customization unnecessary (e.g. upstream accepted the same fix), remove the customization and its entry in the list above.
6. Commit the changes, push, and mark the pull request ready for review.

## Notes

- The grammar files must be named with `MySql` casing (not `MySQL`) to match Java naming conventions used in Debezium.
- The base classes (`MySqlLexerBase` and `MySqlParserBase`) are implemented in this module (`debezium-ddl-parser`) and provide runtime support for MySQL-specific features like charset introducers and version-specific syntax.

# MariaDB Grammar Customizations

`src/main/antlr4/io/debezium/ddl/parser/mariadb/generated/MariaDBLexer.g4` uses `MariaDbLexerBase` as its superclass, imported through the grammar's header.
The `SQUOTA_STRING` and `DQUOTA_STRING` fragments use predicates to treat backslashes as ordinary characters when `NO_BACKSLASH_ESCAPES` is enabled, and as escape characters otherwise.
`MariaDbAntlrDdlParser` initializes this mode on each lexer from its current `sql_mode` system variable.
This follows the predicate approach used by the MySQL lexer and preserves the original token text and positions.

Retain these customizations when updating the MariaDB grammar from upstream.

# MySQL Grammar Customizations

This document details all Debezium-specific customizations applied to the upstream Oracle MySQL ANTLR grammar (`sql/mysql/Oracle/` in `antlr/grammars-v4`).

The customizations fall into two groups:

- **Integration renames**: the grammar name, `superClass`, `tokenVocab` and the `@header` imports are adapted to Debezium's Java naming conventions and base classes. These are not about DDL coverage.
- **Grammar extensions**: additions to the parsed syntax extending the grammar to accept DDL that MySQL itself already accepts but that the upstream Oracle grammar does not yet support.

When introducing a new customization or modifying an existing one, update this document accordingly.

---

## MySqlLexer.g4

**Line 1** - Grammar name changed to match Java naming conventions:
```antlr
// Upstream
lexer grammar MySQLLexer;

// Debezium
lexer grammar MySqlLexer;
```

**Line 30** - SuperClass name changed to match Java naming conventions:
```antlr
// Upstream
superClass = MySQLLexerBase;

// Debezium
superClass = MySqlLexerBase;
```

**Lines 43-45** - Header section added with Debezium-specific import:
```antlr
// Upstream
// Insert here @header for lexer.

// Debezium
@header {
    import io.debezium.antlr.mysql.MySqlLexerBase;
}
```

**Lines 3578-3581** - `VECTOR_SYMBOL` token added for vector type support (not available in Oracle grammar yet since it is based on MySQL 8.0):
```antlr
// Added in Debezium
VECTOR_SYMBOL
    : V E C T O R
    ;
```

---

## MySqlParser.g4

**Line 1** - Grammar name changed to match Java naming conventions:
```antlr
// Upstream
parser grammar MySQLParser;

// Debezium
parser grammar MySqlParser;
```

**Line 30** - SuperClass name changed to match Java naming conventions:
```antlr
// Upstream
superClass = MySQLParserBase;

// Debezium
superClass = MySqlParserBase;
```

**Line 31** - TokenVocab reference updated to match renamed lexer:
```antlr
// Upstream
tokenVocab = MySQLLexer;

// Debezium
tokenVocab = MySqlLexer;
```

**Lines 34-36** - Header section added with Debezium-specific import:
```antlr
// Upstream
// Insert here @header for parser.

// Debezium
@header {
    import io.debezium.antlr.mysql.MySqlParserBase;
}
```

**Line 45** - Trailing semicolon of a statement made optional, so that a single DDL statement without `;` can be parsed:
```antlr
// Upstream
: (simpleStatement | beginWork) SEMICOLON_SYMBOL

// Debezium
: (simpleStatement | beginWork) SEMICOLON_SYMBOL?
```

**Line 2697** - `FLUSH TABLES` accepts qualified table names:
```antlr
// Upstream
| identifierList flushTablesOptions?

// Debezium
| tableRefList flushTablesOptions?
```

**Line 3779** - MySQL 9.x `VECTOR` type added in `dataType` rule (not available in Oracle grammar yet since it is based on MySQL 8.0):
```antlr
// Added in Debezium
| type = VECTOR_SYMBOL fieldLength?
```

**Line 3919** - Added a generic catch-all for engine-specific table options not modelled in the upstream grammar. It accepts any `name = value` (or `name value`) option, so nonstandard options emitted by storage engines are parsed instead of failing:
```antlr
// Added in Debezium
| identifier EQUAL_OPERATOR? textOrIdentifier  // Engine-specific options
```

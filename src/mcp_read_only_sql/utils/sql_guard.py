"""SQL sanitization helpers for read-only enforcement.

Two layers live here:

- ``sanitize_read_only_sql`` is dialect-agnostic text hygiene shared by every
  connector: one statement only, no transaction control up front.
- ``sanitize_postgresql_read_only_sql`` additionally parses the statement with
  PostgreSQL's own grammar (via ``pglast``) and applies an allow-list policy:
  only SELECT/EXPLAIN/SHOW statement shapes, and only function calls that
  PostgreSQL itself declares side-effect free (plus a short reviewed list).

The AST policy is a client-side filter, not a privilege boundary. A read-only
transaction still lets a sufficiently privileged role run server-side
programs, write server files, or signal other backends through ordinary
function calls; this layer refuses the plain forms of those. Because bare
names resolve through ``search_path``, ``postgresql_shadow_query`` adds a
server-side check that no bare function or operator the query uses has a
non-``pg_catalog`` definition visible to the session. The same check covers
field notation: ``(value).name`` and ``alias.name`` call ``name(value)`` when
the value has no such column, which only the server can decide. Neither layer
can see inside views, user-defined types, or casts that already exist in the database.
"""

from __future__ import annotations

import re
from collections.abc import Iterable

from pglast import ast, enums, parser, visitors

from .pg_catalog_functions import PG_CATALOG_NON_VOLATILE_FUNCTIONS

__all__ = [
    "SHADOW_GUARD_PREFIX",
    "SHADOW_GUARD_SUFFIX",
    "ReadOnlyQueryError",
    "postgresql_shadow_guard_block",
    "postgresql_shadow_query",
    "postgresql_statement_is_select",
    "sanitize_postgresql_read_only_sql",
    "sanitize_read_only_sql",
]

# Leads the server-side error raised when a bare name in the query resolves
# to something outside pg_catalog; the CLI connector recognizes it in stderr.
SHADOW_GUARD_PREFIX = "Read-only guard:"
SHADOW_GUARD_SUFFIX = (
    "can be reached by a name this query uses; qualify explicit functions as "
    "pg_catalog.<name>(...) or operators as OPERATOR(pg_catalog.<operator>), "
    "or list trusted functions in allowed_functions. For implicit comparisons "
    "(BETWEEN, IN, CASE, JOIN USING/NATURAL), configure the login role search_path "
    "without the reported schema. For field notation, (value).name or alias.name "
    "can call the reported function: use another name, or select the column without "
    "its table alias"
)


class ReadOnlyQueryError(ValueError):
    """Raised when user SQL would escape the enforced read-only context."""


_TRANSACTION_PREFIX = re.compile(
    r"^(COMMIT|ROLLBACK|ABORT|END|BEGIN|START\s+TRANSACTION|SET\s+TRANSACTION|"
    r"SET\s+SESSION\s+CHARACTERISTICS|SAVEPOINT|RELEASE\s+SAVEPOINT|"
    r"ROLLBACK\s+TO\s+SAVEPOINT|PREPARE\s+TRANSACTION|COMMIT\s+PREPARED|"
    r"ROLLBACK\s+PREPARED)(\s|;|$)",
    flags=re.IGNORECASE,
)

# Statement node classes that may appear anywhere in the tree (top level, CTE,
# EXPLAIN body, sub-select). Everything else, including every DML/DDL/utility
# statement pglast knows about, is refused by class.
_ALLOWED_STATEMENTS = (ast.SelectStmt, ast.ExplainStmt, ast.VariableShowStmt)

# Non-volatile pg_catalog functions that still must not be reachable: they
# assign a transaction id or execute a SQL string passed as an argument.
_EXCLUDED_FUNCTIONS = frozenset(
    {
        "pg_current_xact_id",
        "ts_rewrite",
        "txid_current",
        # These run their own SQL, whose bare operators the shadow check
        # never sees.
        *(
            f"{scope}_to_{kind}"
            for scope in ("table", "schema", "database")
            for kind in ("xml", "xmlschema", "xml_and_xmlschema")
        ),
    }
)

# Volatile pg_catalog functions reviewed as read-only: they return
# nondeterministic values or server state but change nothing. pg_sleep* only
# waits, and the connector's statement_timeout bounds the wait.
_ALLOWED_VOLATILE_FUNCTIONS = frozenset(
    {
        "array_sample",
        "array_shuffle",
        "clock_timestamp",
        "current_query",
        "gen_random_uuid",
        "pg_blocking_pids",
        "pg_current_wal_flush_lsn",
        "pg_current_wal_insert_lsn",
        "pg_current_wal_lsn",
        "pg_database_size",
        "pg_get_wal_replay_pause_state",
        "pg_indexes_size",
        "pg_is_in_recovery",
        "pg_is_wal_replay_paused",
        "pg_jit_available",
        "pg_last_committed_xact",
        "pg_last_wal_receive_lsn",
        "pg_last_wal_replay_lsn",
        "pg_last_xact_replay_timestamp",
        "pg_lock_status",
        "pg_partition_ancestors",
        "pg_partition_tree",
        "pg_relation_size",
        "pg_safe_snapshot_blocking_pids",
        "pg_sequence_last_value",
        "pg_sleep",
        "pg_sleep_for",
        "pg_sleep_until",
        "pg_table_size",
        "pg_tablespace_size",
        "pg_total_relation_size",
        "pg_xact_commit_timestamp",
        "pg_xact_status",
        "random",
        "random_normal",
        "timeofday",
        "txid_status",
    }
)

PG_CATALOG_ALLOWED_FUNCTIONS: frozenset[str] = (
    PG_CATALOG_NON_VOLATILE_FUNCTIONS | _ALLOWED_VOLATILE_FUNCTIONS
) - _EXCLUDED_FUNCTIONS

_CERTAIN_COLUMN = "true"

_ALLOWED_TABLESAMPLE_METHODS = frozenset({"system", "bernoulli"})

_OPERATOR_NAME = re.compile(r"^[-+*/<>=~!@#%^&|`?]+$")

# PostgreSQL inserts these comparisons while transforming the raw parse tree.
# They therefore have no operator identifier for visit_A_Expr to inspect.
_BETWEEN_OPERATORS = {
    enums.A_Expr_Kind.AEXPR_BETWEEN: (">=", "<="),
    enums.A_Expr_Kind.AEXPR_BETWEEN_SYM: (">=", "<="),
    enums.A_Expr_Kind.AEXPR_NOT_BETWEEN: ("<", ">"),
    enums.A_Expr_Kind.AEXPR_NOT_BETWEEN_SYM: ("<", ">"),
}

# Dedicated syntax in the bundled grammar, but an ordinary call resolved through
# search_path on servers that predate it.
_SYNTAX_FUNCTIONS = {
    "JsonArrayAgg": "json_arrayagg",
    "JsonArrayConstructor": "json_array",
    "JsonObjectAgg": "json_objectagg",
    "JsonParseExpr": "json",
    "JsonScalarExpr": "json_scalar",
    "JsonSerializeExpr": "json_serialize",
    "MergeSupportFunc": "merge_action",
}
_JSON_FUNCTIONS = {
    enums.JsonExprOp.JSON_EXISTS_OP: "json_exists",
    enums.JsonExprOp.JSON_QUERY_OP: "json_query",
    enums.JsonExprOp.JSON_VALUE_OP: "json_value",
}

_STATEMENT_LABELS = {
    "CallStmt": "CALL",
    "CopyStmt": "COPY",
    "DeleteStmt": "DELETE",
    "DoStmt": "DO",
    "InsertStmt": "INSERT",
    "LoadStmt": "LOAD",
    "MergeStmt": "MERGE",
    "TransactionStmt": "transaction control",
    "TruncateStmt": "TRUNCATE",
    "UpdateStmt": "UPDATE",
    "VariableSetStmt": "SET",
}


def sanitize_read_only_sql(query: str) -> str:
    """Return a trimmed SQL string that is safe for read-only execution.

    Ensures there is at most a single statement (optional trailing semicolon)
    and blocks PostgreSQL transaction-control commands that could disable
    read-only mode.
    """

    if query is None:
        raise ReadOnlyQueryError("Query must not be None")

    stripped = query.strip()
    if not stripped:
        raise ReadOnlyQueryError("Query must not be empty")

    _ensure_single_statement(stripped)
    _reject_transaction_control(stripped)
    return stripped


def sanitize_postgresql_read_only_sql(
    query: str, allowed_functions: Iterable[str] = ()
) -> str:
    """Sanitize ``query`` and enforce the PostgreSQL read-only AST policy.

    ``allowed_functions`` extends the built-in allow-list with names from the
    connection configuration, either bare (``my_helper``) or schema-qualified
    (``public.my_helper``).
    """

    return _analyze(query, allowed_functions)[0]


def postgresql_statement_is_select(query: str) -> bool:
    """Whether the validated statement is SELECT-shaped (SELECT, VALUES, TABLE).

    Only such a statement can be declared as a server-side cursor; EXPLAIN
    and SHOW cannot, and their output is small enough to fetch at once.
    """

    _, statement = _parse_postgresql_statement(query)
    return isinstance(statement, ast.SelectStmt)


def postgresql_shadow_query(
    query: str, allowed_functions: Iterable[str] = ()
) -> str | None:
    """Return SQL listing non-pg_catalog definitions of the query's bare names.

    Bare function and operator names resolve through ``search_path``, so a
    function or operator planted in a schema such as ``public`` can shadow the
    catalog one the allow-list vouched for. The returned statement yields one
    row per such definition visible to the session (``current_schemas``), and
    the connectors refuse the query when it yields anything. It returns None
    when the query uses no bare names.

    The check matches on name only: any visible non-catalog overload of a
    bare name refuses the query, even one PostgreSQL would not pick for the
    given argument types. That is deliberate; resolving overloads client-side
    would mean reimplementing PostgreSQL's function resolution. The error
    explains qualification for explicit calls and operators, or search_path
    changes for syntax that introduces implicit comparisons.

    Field notation is checked too. PostgreSQL reads ``(value).name`` and
    ``alias.name`` as ``name(value)`` when the value has no such column, so
    the statement also lists every visible function, ``pg_catalog`` included,
    that such a name could call and the allow-list does not cover. A name that
    is certain to be a column of its alias is left out.

    ``allowed_functions`` entries are treated by spelling. A bare entry means
    "whatever this name resolves to" and is exempt. A ``schema.name`` entry
    pins the bare call to that schema: a definition in any other visible
    non-catalog schema still refuses the query.
    """

    _, policy = _analyze(query, allowed_functions)
    field_functions = policy.field_functions()
    if not (policy.bare_functions or policy.bare_operators or field_functions):
        return None
    parts = []
    if policy.bare_functions:
        pinned = " ".join(
            "AND NOT (p.proname OPERATOR(pg_catalog.=) "
            f"{_literal(name)} AND n.nspname OPERATOR(pg_catalog.=) {_literal(schema)})"
            for name, schema in sorted(policy.pinned_schemas)
        )
        parts.append(
            "SELECT pg_catalog.quote_ident(n.nspname) OPERATOR(pg_catalog.||) '.' "
            "OPERATOR(pg_catalog.||) pg_catalog.quote_ident(p.proname) OPERATOR(pg_catalog.||) '(' "
            "OPERATOR(pg_catalog.||) pg_catalog.pg_get_function_identity_arguments(p.oid) "
            "OPERATOR(pg_catalog.||) ')' AS shadow "
            "FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n "
            "ON n.oid OPERATOR(pg_catalog.=) p.pronamespace "
            f"WHERE p.proname OPERATOR(pg_catalog.=) ANY ({_name_array(policy.bare_functions)}) "
            "AND n.nspname OPERATOR(pg_catalog.<>) 'pg_catalog' "
            "AND n.nspname OPERATOR(pg_catalog.=) ANY (pg_catalog.current_schemas(true))"
            + (" " + pinned if pinned else "")
        )
    if policy.bare_operators:
        parts.append(
            "SELECT pg_catalog.quote_ident(n.nspname) OPERATOR(pg_catalog.||) '.' "
            "OPERATOR(pg_catalog.||) o.oprname OPERATOR(pg_catalog.||) '(' "
            "OPERATOR(pg_catalog.||) pg_catalog.format_type(o.oprleft, NULL) OPERATOR(pg_catalog.||) ',' "
            "OPERATOR(pg_catalog.||) pg_catalog.format_type(o.oprright, NULL) OPERATOR(pg_catalog.||) ')' AS shadow "
            "FROM pg_catalog.pg_operator o JOIN pg_catalog.pg_namespace n "
            "ON n.oid OPERATOR(pg_catalog.=) o.oprnamespace "
            f"WHERE o.oprname OPERATOR(pg_catalog.=) ANY ({_name_array(policy.bare_operators)}) "
            "AND n.nspname OPERATOR(pg_catalog.<>) 'pg_catalog' "
            "AND n.nspname OPERATOR(pg_catalog.=) ANY (pg_catalog.current_schemas(true))"
        )
    if field_functions:
        exempt = "".join(
            " AND NOT (p.proname OPERATOR(pg_catalog.=) "
            f"{_literal(name)} AND {condition})"
            for name, conditions in sorted(field_functions.items())
            for condition in conditions
        )
        # A single argument can call any function whose other parameters all
        # have defaults, and a variadic one.
        parts.append(
            "SELECT pg_catalog.quote_ident(n.nspname) OPERATOR(pg_catalog.||) '.' "
            "OPERATOR(pg_catalog.||) pg_catalog.quote_ident(p.proname) OPERATOR(pg_catalog.||) '(' "
            "OPERATOR(pg_catalog.||) pg_catalog.pg_get_function_identity_arguments(p.oid) "
            "OPERATOR(pg_catalog.||) ') via field notation' AS shadow "
            "FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n "
            "ON n.oid OPERATOR(pg_catalog.=) p.pronamespace "
            f"WHERE p.proname OPERATOR(pg_catalog.=) ANY ({_name_array(set(field_functions))}) "
            "AND p.pronargs OPERATOR(pg_catalog.>=) 1 "
            "AND (p.pronargs OPERATOR(pg_catalog.-) p.pronargdefaults) OPERATOR(pg_catalog.<=) 1 "
            "AND n.nspname OPERATOR(pg_catalog.=) ANY (pg_catalog.current_schemas(true))"
            + exempt
        )
    return " UNION ALL ".join(parts)


def postgresql_shadow_guard_block(shadow_query: str) -> str:
    """Wrap a shadow query in a DO block that raises when it yields rows.

    Used by the CLI connector, where the check must run inside the same psql
    transaction as the query and abort it with a readable error.
    """

    tag = "$readonly_guard$"
    while tag in shadow_query:
        tag = tag[:-1] + "_$"
    return (
        f"DO {tag} DECLARE shadows pg_catalog.text; BEGIN "
        "SELECT pg_catalog.string_agg(shadow, ', ') INTO shadows "
        f"FROM ({shadow_query}) s; "
        "IF shadows IS NOT NULL THEN RAISE EXCEPTION "
        f"'{SHADOW_GUARD_PREFIX} % {SHADOW_GUARD_SUFFIX}', shadows; "
        f"END IF; END {tag}"
    )


def _analyze(
    query: str, allowed_functions: Iterable[str]
) -> tuple[str, _ReadOnlyPolicy]:
    stripped, statement = _parse_postgresql_statement(query)
    policy = _ReadOnlyPolicy(frozenset(allowed_functions))
    policy(statement)
    return stripped, policy


def _parse_postgresql_statement(query: str) -> tuple[str, ast.Node]:
    """Use PostgreSQL's grammar and lexer for every PostgreSQL input path."""
    if query is None:
        raise ReadOnlyQueryError("Query must not be None")
    stripped = query.strip()
    if not stripped:
        raise ReadOnlyQueryError("Query must not be empty")
    if "\x00" in stripped:
        raise ReadOnlyQueryError("SQL must not contain NUL bytes")
    try:
        statements = parser.parse_sql(stripped)
        tokens = [
            token
            for token in parser.scan(stripped)
            if token.name not in {"C_COMMENT", "SQL_COMMENT"}
        ]
        semicolons = sum(token.name == "ASCII_59" for token in tokens)
    except parser.ParseError as exc:
        raise ReadOnlyQueryError(
            f"SQL could not be parsed, so it cannot be validated for read-only mode: {exc}"
        ) from exc
    if (
        len(statements) != 1
        or semicolons > 1
        or (semicolons and tokens[-1].name != "ASCII_59")
    ):
        raise ReadOnlyQueryError(
            "Multiple SQL statements are not allowed in read-only mode"
        )
    statement = statements[0].stmt
    if statement is None:
        raise ReadOnlyQueryError("Query must contain a SQL statement")
    return stripped, statement


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _name_array(names: set[str]) -> str:
    quoted = ", ".join(_literal(name) for name in sorted(names))
    return f"ARRAY[{quoted}]::pg_catalog.name[]"


class _ReadOnlyPolicy(visitors.Visitor):
    """Walk the parse tree and refuse anything outside the read-only policy."""

    def __init__(self, extra_functions: frozenset[str]):
        super().__init__()
        self.visit = self._visit_node
        # A configured ``schema.name`` permits both the qualified call and the
        # bare ``name(...)``, which is how such a function is normally invoked
        # with its schema on search_path; the shadow check then pins the bare
        # call to that schema. A bare entry permits the bare call and
        # ``pg_catalog.name`` and trusts whatever it resolves to.
        self._extra_qualified = frozenset(
            tuple(f.rsplit(".", 1)) for f in extra_functions if "." in f
        )
        self._extra_bare = frozenset(f for f in extra_functions if "." not in f)
        self._pinned: dict[str, set[str]] = {}
        for schema, name in self._extra_qualified:
            self._pinned.setdefault(name, set()).add(schema)
        # Unqualified names the query relies on search_path to resolve, and
        # the (name, schema) pairs allowed_functions pins them to.
        self.bare_functions: set[str] = set()
        self.bare_operators: set[str] = set()
        self.pinned_schemas: set[tuple[str, str]] = set()
        # Names used in field notation as (alias, name); alias is None when
        # the value is an expression. What each alias and CTE name stands for
        # is collected over the whole statement, ignoring scope: a name counts
        # as a column only if every candidate has it.
        self._fields: set[tuple[str | None, str]] = set()
        self._range_items: dict[str, list[ast.Node | None]] = {}
        # An item without an alias, such as FROM unnest(...), gets a name from
        # PostgreSQL that is not in the tree, so no alias can be trusted.
        self._unnamed_item = False
        self._ctes: dict[str, list[ast.CommonTableExpr]] = {}

    def field_functions(self) -> dict[str, list[str]]:
        """Names field notation may resolve to a function, with SQL exemptions.

        Each value lists conditions on ``pg_proc p`` and ``pg_namespace n``
        under which a function of that name is acceptable.
        """
        columns: dict[str, list[str] | None] = {}
        for alias, name in self._fields:
            if name in self._extra_bare:
                continue
            condition = self._column_condition(alias, name)
            if condition == _CERTAIN_COLUMN:
                continue
            known = columns.setdefault(name, [])
            if condition is None:
                columns[name] = None
            elif known is not None:
                known.append(condition)
        result = {}
        for name, conditions in columns.items():
            exemptions = [
                f"n.nspname OPERATOR(pg_catalog.=) {_literal(schema)}"
                for schema in sorted(self._pinned.get(name, ()))
            ]
            if name in PG_CATALOG_ALLOWED_FUNCTIONS:
                exemptions.append("n.nspname OPERATOR(pg_catalog.=) 'pg_catalog'")
            if conditions:
                exemptions.append(" AND ".join(sorted(set(conditions))))
            result[name] = exemptions
        return result

    def _column_condition(self, alias: str | None, name: str) -> str | None:
        """When ``alias.name`` is a column, as SQL; None if that is unknown.

        PostgreSQL prefers a column over a function, so a proven column cannot
        call anything. ``_CERTAIN_COLUMN`` needs no server lookup.
        """
        items = self._range_items.get(alias) if alias is not None else None
        if not items or self._unnamed_item:
            return None
        conditions = set()
        for item in items:
            names = _alias_columns(getattr(item, "alias", None))
            if name in names:
                continue
            if names:
                # The list may have renamed the column this name refers to.
                return None
            if isinstance(item, ast.RangeSubselect):
                if name not in _output_columns(item.subquery):
                    return None
            elif isinstance(item, ast.RangeVar):
                ctes = () if item.schemaname else self._ctes.get(item.relname, ())
                for cte in ctes:
                    listed = {str(c.sval) for c in cte.aliascolnames or ()}
                    if name not in (listed or _output_columns(cte.ctequery)):
                        return None
                conditions.add(_table_column_condition(item, name, bool(ctes)))
            else:
                return None
        return " AND ".join(sorted(conditions)) if conditions else _CERTAIN_COLUMN

    def _add_range_item(self, node: ast.Node | None, name: str) -> None:
        self._range_items.setdefault(name, []).append(node)

    def visit_RangeVar(self, ancestors, node):
        self._add_range_item(
            node, node.alias.aliasname if node.alias else node.relname
        )

    def visit_RangeSubselect(self, ancestors, node):
        if node.alias:
            self._add_range_item(node, node.alias.aliasname)
        else:
            self._unnamed_item = True

    visit_RangeFunction = visit_RangeSubselect
    visit_RangeTableFunc = visit_RangeSubselect
    visit_JsonTable = visit_RangeSubselect

    def visit_CommonTableExpr(self, ancestors, node):
        self._ctes.setdefault(node.ctename, []).append(node)

    def visit_ColumnRef(self, ancestors, node):
        # A lone name is only ever a column or a whole row.
        if len(node.fields) > 1 and isinstance(node.fields[-1], ast.String):
            table = str(node.fields[-2].sval)
            self._fields.add((table, str(node.fields[-1].sval)))

    def visit_A_Indirection(self, ancestors, node):
        # Every step of (value).a.b[1].c can be a call, not only the last.
        for step in node.indirection:
            if isinstance(step, ast.String):
                self._fields.add((None, str(step.sval)))

    def _visit_node(self, ancestors, node):
        if isinstance(node, ast.Node) and type(node).__name__.endswith("Stmt"):
            self._check_statement(node)
        name = _SYNTAX_FUNCTIONS.get(type(node).__name__)
        if name is not None:
            self.bare_functions.add(name)

    def visit_JsonFuncExpr(self, ancestors, node):
        if node.op in _JSON_FUNCTIONS:
            self.bare_functions.add(_JSON_FUNCTIONS[node.op])

    def visit_SelectStmt(self, ancestors, node):
        if node.lockingClause:
            raise ReadOnlyQueryError(
                "SELECT ... FOR UPDATE/SHARE is not allowed in read-only mode"
            )
        if node.intoClause:
            raise ReadOnlyQueryError("SELECT INTO is not allowed in read-only mode")

    def visit_FuncCall(self, ancestors, node):
        parts = [str(part.sval) for part in node.funcname]
        qualified = ".".join(parts)
        name = _strip_pg_catalog(parts)
        if name in _EXCLUDED_FUNCTIONS:
            raise ReadOnlyQueryError(
                f"Function {qualified}() is excluded by the PostgreSQL read-only policy"
            )
        if tuple(parts) in self._extra_qualified:
            return
        if name is None:
            raise ReadOnlyQueryError(_function_message(qualified))
        if name in self._extra_bare:
            return
        if name not in PG_CATALOG_ALLOWED_FUNCTIONS and not (
            len(parts) == 1 and name in self._pinned
        ):
            raise ReadOnlyQueryError(_function_message(qualified))
        if len(parts) == 1:
            self.bare_functions.add(name)
            for schema in self._pinned.get(name, ()):
                self.pinned_schemas.add((name, schema))

    def visit_A_Expr(self, ancestors, node):
        self.bare_operators.update(_BETWEEN_OPERATORS.get(node.kind, ()))
        self._check_operator([str(part.sval) for part in node.name or ()])

    def visit_JoinExpr(self, ancestors, node):
        if node.usingClause or node.isNatural:
            self.bare_operators.add("=")
        if node.alias:
            self._add_range_item(node, node.alias.aliasname)
        if node.join_using_alias:
            # Exposes only the USING columns; treat its columns as unknown.
            self._add_range_item(None, node.join_using_alias.aliasname)

    def visit_CaseExpr(self, ancestors, node):
        if node.arg is not None:
            self.bare_operators.add("=")

    def visit_SubLink(self, ancestors, node):
        if node.operName:
            self._check_operator([str(part.sval) for part in node.operName])
        elif node.subLinkType == enums.SubLinkType.ANY_SUBLINK:
            # IN (SELECT ...) is an ANY sublink with an implicit equals sign.
            self.bare_operators.add("=")

    def visit_SortBy(self, ancestors, node):
        # ORDER BY ... USING <op> sorts through the operator's btree opclass,
        # whose support function is user code for a user-defined operator.
        self._check_operator([str(part.sval) for part in node.useOp or ()])

    def _check_operator(self, parts: list[str]) -> None:
        if len(parts) > 1 and parts[0] != "pg_catalog":
            raise ReadOnlyQueryError(
                f"Operator {'.'.join(parts)} outside pg_catalog is not allowed in read-only mode"
            )
        if len(parts) == 1 and _OPERATOR_NAME.match(parts[0]):
            self.bare_operators.add(parts[0])

    def visit_RangeTableSample(self, ancestors, node):
        parts = [str(part.sval) for part in node.method]
        method = _strip_pg_catalog(parts)
        if method is None or method.lower() not in _ALLOWED_TABLESAMPLE_METHODS:
            raise ReadOnlyQueryError(
                f"TABLESAMPLE method {'.'.join(parts)} is not allowed in read-only mode"
            )

    @staticmethod
    def _check_statement(node: ast.Node) -> None:
        if isinstance(node, _ALLOWED_STATEMENTS):
            return
        class_name = type(node).__name__
        label = _STATEMENT_LABELS.get(class_name, class_name.removesuffix("Stmt"))
        if isinstance(node, ast.VariableSetStmt) and node.name in {
            "TRANSACTION",
            "SESSION CHARACTERISTICS",
        }:
            label = "transaction control"
        raise ReadOnlyQueryError(
            f"{label} statements are not allowed in read-only mode "
            "(only SELECT, EXPLAIN and SHOW are accepted)"
        )


def _alias_columns(alias: ast.Alias | None) -> set[str]:
    return {str(name.sval) for name in (alias.colnames if alias else None) or ()}


def _output_columns(query: ast.Node | None) -> set[str]:
    """Column names a sub-select certainly exposes; unknown ones are left out."""
    if not isinstance(query, ast.SelectStmt):
        return set()
    while query.larg is not None:
        query = query.larg
    names = set()
    for target in query.targetList or ():
        if target.name:
            names.add(target.name)
        elif isinstance(target.val, ast.ColumnRef) and isinstance(
            target.val.fields[-1], ast.String
        ):
            names.add(str(target.val.fields[-1].sval))
    return names


def _table_column_condition(table: ast.RangeVar, column: str, may_be_cte: bool) -> str:
    """SQL that holds when the server's ``table`` has ``column``.

    With ``may_be_cte`` the name may not be a table at all, which is fine: the
    caller has already checked the CTE it stands for.
    """
    path = ".".join(
        '"' + part.replace('"', '""') + '"'
        for part in (table.schemaname, table.relname)
        if part
    )
    regclass = f"pg_catalog.to_regclass({_literal(path)})"
    condition = (
        "EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a "
        f"WHERE a.attrelid OPERATOR(pg_catalog.=) {regclass} "
        f"AND a.attname OPERATOR(pg_catalog.=) {_literal(column)} "
        "AND NOT a.attisdropped)"
    )
    return f"({regclass} IS NULL OR {condition})" if may_be_cte else condition


def _strip_pg_catalog(parts: list[str]) -> str | None:
    """Return the bare name for ``name`` or ``pg_catalog.name``, else None."""
    if len(parts) == 1:
        return parts[0]
    if len(parts) == 2 and parts[0] == "pg_catalog":
        return parts[1]
    return None


def _function_message(qualified: str) -> str:
    return (
        f"Function {qualified}() is not on the PostgreSQL read-only allow-list; "
        "add it to allowed_functions for this connection if it is safe to call"
    )


def _ensure_single_statement(query: str) -> None:
    semicolons = _find_semicolons_outside_literals(query)
    if not semicolons:
        return
    if len(semicolons) > 1:
        raise ReadOnlyQueryError(
            "Multiple SQL statements are not allowed in read-only mode"
        )
    last = semicolons[0]
    if not _only_trailing_semicolon(query, last):
        raise ReadOnlyQueryError(
            "Multiple SQL statements are not allowed in read-only mode"
        )


def _reject_transaction_control(query: str) -> None:
    stripped = query.lstrip()
    if _TRANSACTION_PREFIX.match(stripped):
        raise ReadOnlyQueryError(
            "Transaction control statements are not allowed in read-only mode"
        )


def _only_trailing_semicolon(query: str, index: int) -> bool:
    tail = query[index + 1 :]
    return _remove_comments(tail).strip() == ""


def _remove_comments(sql: str) -> str:
    result: list[str] = []
    length = len(sql)
    i = 0
    in_block = 0
    while i < length:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < length else ""
        if in_block:
            if ch == "*" and nxt == "/":
                in_block -= 1
                i += 2
            elif ch == "/" and nxt == "*":
                in_block += 1
                i += 2
            else:
                i += 1
            continue
        if ch == "-" and nxt == "-":
            i += 2
            while i < length and sql[i] not in "\r\n":
                i += 1
            continue
        if ch == "/" and nxt == "*":
            in_block = 1
            i += 2
            continue
        result.append(ch)
        i += 1
    return "".join(result)


def _find_semicolons_outside_literals(query: str) -> list[int]:
    semicolons: list[int] = []
    length = len(query)
    i = 0
    in_single = False
    in_double = False
    in_line_comment = False
    in_block_comment = 0
    dollar_tag: str | None = None

    while i < length:
        ch = query[i]
        nxt = query[i + 1] if i + 1 < length else ""

        if in_line_comment:
            if ch in "\r\n":
                in_line_comment = False
            i += 1
            continue

        if in_block_comment:
            if ch == "*" and nxt == "/":
                in_block_comment -= 1
                i += 2
                continue
            if ch == "/" and nxt == "*":
                in_block_comment += 1
                i += 2
                continue
            i += 1
            continue

        if dollar_tag:
            if query.startswith(dollar_tag, i):
                i += len(dollar_tag)
                dollar_tag = None
            else:
                i += 1
            continue

        if in_single:
            if ch == "'":
                if nxt == "'":
                    i += 2
                    continue
                in_single = False
            i += 1
            continue

        if in_double:
            if ch == '"':
                if nxt == '"':
                    i += 2
                    continue
                in_double = False
            i += 1
            continue

        if ch == "-" and nxt == "-":
            in_line_comment = True
            i += 2
            continue

        if ch == "/" and nxt == "*":
            in_block_comment = 1
            i += 2
            continue

        if ch == "'":
            in_single = True
            i += 1
            continue

        if ch == '"':
            in_double = True
            i += 1
            continue

        if ch == "$":
            tag_end = i + 1
            while tag_end < length and (
                query[tag_end].isalnum() or query[tag_end] == "_"
            ):
                tag_end += 1
            if tag_end < length and query[tag_end] == "$":
                dollar_tag = query[i : tag_end + 1]
                i = tag_end + 1
                continue

        if ch == ";":
            semicolons.append(i)

        i += 1

    return semicolons

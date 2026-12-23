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
non-``pg_catalog`` definition visible to the session. Neither layer can see
inside views, user-defined types, or casts that already exist in the database.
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
    "shadow a name this query uses through search_path; qualify explicit functions as "
    "pg_catalog.<name>(...) or operators as OPERATOR(pg_catalog.<operator>), "
    "or list trusted functions in allowed_functions. For computed fields use an explicit call. "
    "For implicit comparisons "
    "(BETWEEN, IN, CASE, JOIN USING/NATURAL), configure the login role search_path "
    "without the reported schema"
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
# The grammar adds pg_catalog to these calls even when the query did not.
_IMPLIED_CATALOG_TOKENS = {"JSON_OBJECT", "NORMALIZE"}

# PostgreSQL cuts longer identifiers. The guard counts UTF-8 bytes.
_MAX_IDENTIFIER_BYTES = 63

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

    _, statement, _ = _parse_postgresql_statement(query)
    return isinstance(statement, ast.SelectStmt)


def postgresql_shadow_query(
    query: str, allowed_functions: Iterable[str] = ()
) -> str | None:
    """Return SQL listing visible routines and operators outside the query policy.

    Bare function and operator names resolve through ``search_path``, so a
    function or operator planted in a schema such as ``public`` can shadow the
    catalog one the allow-list vouched for. The returned statement yields one
    row per such definition visible to the session (``current_schemas``), and
    the connectors refuse the query when it yields anything. It returns None
    when the query uses no bare names or potential computed fields.

    The check matches on name only: any visible non-catalog overload of a
    bare name refuses the query, even one PostgreSQL would not pick for the
    given argument types. That is deliberate; resolving overloads client-side
    would mean reimplementing PostgreSQL's function resolution. The error
    explains qualification for explicit calls and operators, or search_path
    changes for syntax that introduces implicit comparisons.

    Qualified exceptions constrain bare calls to the named schemas, including
    when a catalog overload exists. Bare custom names must resolve in one
    schema and cannot grant new catalog permissions.
    """

    _, policy = _analyze(query, allowed_functions)
    parts = []
    checks = []
    if policy.encoding_dependent:
        # The guard reads names as UTF-8. A server with another encoding can
        # lowercase or cut these ones differently and find another function.
        parts.append(
            "SELECT 'names that server_encoding ' OPERATOR(pg_catalog.||) "
            "pg_catalog.current_setting('server_encoding') OPERATOR(pg_catalog.||) "
            "' can change (quote non-ASCII names and keep them within 63 bytes)' AS shadow "
            "WHERE pg_catalog.current_setting('server_encoding') OPERATOR(pg_catalog.<>) 'UTF8'"
        )
    if policy.fields or policy.columns:
        checks.append(_computed_field_check(policy))
    if policy.sample_methods:
        # TABLESAMPLE resolves the exact handler(internal) signature.
        # Ordinary user functions named system or bernoulli are unrelated.
        checks.append(
            f"(p.proname OPERATOR(pg_catalog.=) ANY ({_name_array(policy.sample_methods)}) "
            "AND n.nspname OPERATOR(pg_catalog.<>) 'pg_catalog' "
            "AND p.pronargs OPERATOR(pg_catalog.=) 1 "
            "AND p.proargtypes[0] OPERATOR(pg_catalog.=) 'pg_catalog.internal'::pg_catalog.regtype "
            "AND pg_catalog.pg_function_is_visible(p.oid))"
        )
    if policy.custom_bare:
        # Trust overloads within one schema, never an ambiguous search path.
        parts.append(
            "SELECT pg_catalog.quote_ident(p.proname) AS shadow "
            "FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n "
            "ON n.oid OPERATOR(pg_catalog.=) p.pronamespace "
            f"WHERE p.proname OPERATOR(pg_catalog.=) ANY ({_name_array(policy.custom_bare)}) "
            "AND n.nspname OPERATOR(pg_catalog.=) ANY (pg_catalog.current_schemas(true)) "
            "GROUP BY p.proname HAVING pg_catalog.count(DISTINCT n.oid) OPERATOR(pg_catalog.>) 1"
        )
        checks.append(
            "(n.nspname OPERATOR(pg_catalog.=) 'pg_catalog' AND "
            f"p.proname OPERATOR(pg_catalog.=) ANY ({_name_array(policy.custom_bare - PG_CATALOG_ALLOWED_FUNCTIONS)}))"
        )
    if policy.bare_functions:
        pinned = " ".join(
            "AND NOT (p.proname OPERATOR(pg_catalog.=) "
            f"{_literal(name)} AND n.nspname OPERATOR(pg_catalog.=) {_literal(schema)})"
            for name, schema in sorted(policy.pinned_schemas)
        )
        restricted = {name for name, _ in policy.pinned_schemas}
        checks.append(
            f"(p.proname OPERATOR(pg_catalog.=) ANY ({_name_array(policy.bare_functions)}) "
            "AND (n.nspname OPERATOR(pg_catalog.<>) 'pg_catalog' "
            f"OR p.proname OPERATOR(pg_catalog.=) ANY ({_name_array(restricted)})) "
            + pinned + ")"
        )
    if checks:
        parts.append(
            "SELECT pg_catalog.quote_ident(n.nspname) OPERATOR(pg_catalog.||) '.' "
            "OPERATOR(pg_catalog.||) pg_catalog.quote_ident(p.proname) OPERATOR(pg_catalog.||) '(' "
            "OPERATOR(pg_catalog.||) pg_catalog.pg_get_function_identity_arguments(p.oid) "
            "OPERATOR(pg_catalog.||) ')' AS shadow "
            "FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n "
            "ON n.oid OPERATOR(pg_catalog.=) p.pronamespace "
            "WHERE n.nspname OPERATOR(pg_catalog.=) ANY (pg_catalog.current_schemas(true)) "
            "AND (" + " OR ".join(checks) + ")"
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
    return " UNION ALL ".join(parts) or None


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
    stripped, statement, tokens = _parse_postgresql_statement(query)
    policy = _ReadOnlyPolicy(
        frozenset(allowed_functions),
        frozenset(token.start for token in tokens if token.name in _IMPLIED_CATALOG_TOKENS),
    )
    policy.encoding_dependent = any(
        token.name in {"IDENT", "UIDENT"}
        and _depends_on_encoding(stripped[token.start : token.end + 1])
        for token in tokens
    )
    policy(statement)
    return stripped, policy


def _depends_on_encoding(identifier: str) -> bool:
    """Whether a server that does not use UTF-8 may read this name differently."""
    escaped = identifier[:2].upper() == "U&"
    if identifier.isascii() and not escaped:
        return False
    if not escaped and not identifier.startswith('"'):
        return True
    # An escape is never shorter than the character it stands for.
    return len(identifier.encode()) - len('""') > _MAX_IDENTIFIER_BYTES


def _parse_postgresql_statement(query: str) -> tuple[str, ast.Node, list]:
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
    return stripped, statement, tokens


def _literal(value: str) -> str:
    if "\\" in value:
        return "E'" + value.replace("\\", "\\\\").replace("'", "''") + "'"
    return "'" + value.replace("'", "''") + "'"


def _name_array(names: set[str]) -> str:
    quoted = ", ".join(_literal(name) for name in sorted(names))
    return f"ARRAY[{quoted}]::pg_catalog.name[]"


def _computed_field_check(policy: _ReadOnlyPolicy) -> str:
    """Check implicit calls only where a real column cannot be established."""
    names = policy.fields | {field for field, _ in policy.columns}
    unresolved = f"p.proname OPERATOR(pg_catalog.=) ANY ({_name_array(policy.fields)})"
    if policy.columns:
        # Match every use separately. A real column on one table must never
        # exempt the same spelling on another table or in another scope.
        rows = ", ".join(
            f"({_literal(field)}::pg_catalog.name, {_literal(relation)})"
            for field, relation in sorted(policy.columns)
        )
        unresolved += (
            f" OR EXISTS (SELECT 1 FROM (VALUES {rows}) AS f(field_name, relation_name) "
            "WHERE f.field_name OPERATOR(pg_catalog.=) p.proname "
            "AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a "
            "WHERE a.attrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass(f.relation_name) "
            "AND a.attname OPERATOR(pg_catalog.=) f.field_name AND NOT a.attisdropped))"
        )
    # Include defaults and variadics. Custom exceptions require explicit calls.
    # SQL has no values of type internal, so no field can reach those.
    unsafe = names - PG_CATALOG_ALLOWED_FUNCTIONS
    return (
        f"(p.proname OPERATOR(pg_catalog.=) ANY ({_name_array(names)}) "
        "AND p.pronargs OPERATOR(pg_catalog.>) 0 "
        "AND p.proargtypes[0] OPERATOR(pg_catalog.<>) 'pg_catalog.internal'::pg_catalog.regtype "
        "AND (p.pronargs OPERATOR(pg_catalog.-) p.pronargdefaults "
        "OPERATOR(pg_catalog.<=) 1 OR p.provariadic OPERATOR(pg_catalog.<>) 0) "
        "AND (n.nspname OPERATOR(pg_catalog.<>) 'pg_catalog' "
        f"OR p.proname OPERATOR(pg_catalog.=) ANY ({_name_array(unsafe)})) "
        f"AND ({unresolved}))"
    )


def _relation_path(*parts: str | None) -> str:
    """Quote each component of the identifier passed as data to to_regclass."""
    return ".".join('"' + part.replace('"', '""') + '"' for part in parts if part is not None)


def _projects_column(query: ast.SelectStmt, field: str) -> bool:
    """Only explicit names and direct column projections have known labels here."""
    for target in query.targetList or ():
        value = target.val
        if isinstance(value, ast.ColumnRef) and isinstance(value.fields[-1], ast.A_Star):
            continue
        if isinstance(value, ast.A_Indirection) and isinstance(value.indirection[-1], ast.A_Star):
            continue
        name = target.name
        if name is None and isinstance(value, ast.ColumnRef):
            name = value.fields[-1].sval
        if name == field:
            return True
    return False


def _field_source(ancestors: visitors.Ancestor, qualifier: str):
    """Find a local FROM item. Do not infer outer or lateral visibility."""
    scope = ancestors.find_nearest(ast.SelectStmt)
    if scope is None:
        return None
    sources = list(scope.node.fromClause or ())
    if scope.member == "fromClause":
        join = ancestors.find_nearest(ast.JoinExpr)
        if join is None or join.member != "quals" or join.find_nearest(ast.SelectStmt) != scope:
            return None
        sources = [join.node.larg, join.node.rarg]
    while sources:
        item = sources.pop()
        if isinstance(item, ast.RangeTableSample):
            item = item.relation
        if isinstance(item, ast.JoinExpr) and item.alias is None:
            sources.extend((item.larg, item.rarg))
            continue
        if not isinstance(item, (ast.RangeVar, ast.RangeSubselect)):
            continue
        if item.alias is not None:
            if item.alias.aliasname != qualifier:
                continue
            if item.alias.colnames:
                return item.alias.colnames
        elif not isinstance(item, ast.RangeVar) or item.relname != qualifier:
            continue
        if isinstance(item, ast.RangeSubselect):
            return item.subquery
        if item.schemaname is None:
            # An inherited CTE can hide a table of the same name.
            outer = scope
            while outer is not None:
                clause = outer.node.withClause
                if clause:
                    for cte in clause.ctes:
                        if cte.ctename == item.relname:
                            if outer != scope or clause.recursive:
                                return None
                            return cte.aliascolnames or cte.ctequery
                outer = outer.parent.find_nearest(ast.SelectStmt) if outer.parent else None
        return item
    return None


class _ReadOnlyPolicy(visitors.Visitor):
    """Walk the parse tree and refuse anything outside the read-only policy."""

    def __init__(
        self, extra_functions: frozenset[str], implied_catalog: frozenset[int] = frozenset()
    ):
        super().__init__()
        self.visit = self._visit_node
        self._implied_catalog = implied_catalog
        self.encoding_dependent = False
        # A qualified exception takes precedence over a bare one.
        self._extra_qualified = frozenset(
            tuple(f.rsplit(".", 1)) for f in extra_functions if "." in f
        )
        self._extra_bare = frozenset(f for f in extra_functions if "." not in f)
        self._pinned: dict[str, set[str]] = {}
        for schema, name in self._extra_qualified:
            self._pinned.setdefault(name, set()).add(schema)
        # Unqualified names the query relies on search_path to resolve, and
        # the (name, schema) pairs allowed_functions pins them to.
        self.fields: set[str] = set()
        self.columns: set[tuple[str, str]] = set()
        self.sample_methods: set[str] = set()
        self.custom_bare: set[str] = set()
        self.bare_functions: set[str] = set()
        self.bare_operators: set[str] = set()
        self.pinned_schemas: set[tuple[str, str]] = set()

    def _visit_node(self, ancestors, node):
        if isinstance(node, ast.Node) and type(node).__name__.endswith("Stmt"):
            self._check_statement(node)
        name = _SYNTAX_FUNCTIONS.get(type(node).__name__)
        if name is not None:
            self._use_bare(name)

    def visit_JsonObjectConstructor(self, ancestors, node):
        # Key and value pairs are a syntax error on servers that predate them.
        if not node.exprs:
            self._use_bare("json_object")

    def visit_JsonFuncExpr(self, ancestors, node):
        if node.op in _JSON_FUNCTIONS:
            self._use_bare(_JSON_FUNCTIONS[node.op])

    def _use_bare(self, name: str) -> None:
        """Record a name that search_path resolves, with its configured exception."""
        if name in self._extra_bare and name not in self._pinned:
            self.custom_bare.add(name)
            return
        self.bare_functions.add(name)
        for schema in self._pinned.get(name, ()):
            self.pinned_schemas.add((name, schema))

    def visit_SelectStmt(self, ancestors, node):
        if node.lockingClause:
            raise ReadOnlyQueryError(
                "SELECT ... FOR UPDATE/SHARE is not allowed in read-only mode"
            )
        if node.intoClause:
            raise ReadOnlyQueryError("SELECT INTO is not allowed in read-only mode")

    def visit_ColumnRef(self, ancestors, node):
        if len(node.fields) < 2 or not isinstance(node.fields[-1], ast.String):
            return
        field = node.fields[-1].sval
        if len(node.fields) in (3, 4):
            # Schema-qualified references resolve to a relation, never a CTE.
            path = _relation_path(node.fields[-3].sval, node.fields[-2].sval)
            self.columns.add((field, path))
            return
        source = _field_source(ancestors, node.fields[0].sval)
        if isinstance(source, tuple) and any(col.sval == field for col in source):
            return
        if isinstance(source, ast.SelectStmt) and _projects_column(source, field):
            return
        if isinstance(source, ast.RangeVar):
            self.columns.add((field, _relation_path(source.schemaname, source.relname)))
            return
        self.fields.add(field)

    def visit_A_Indirection(self, ancestors, node):
        self.fields.update(part.sval for part in node.indirection if isinstance(part, ast.String))

    def visit_FuncCall(self, ancestors, node):
        parts = [str(part.sval) for part in node.funcname]
        # The same words can also name a schema, as in normalize.lower('x').
        if node.location in self._implied_catalog and parts[:-1] == ["pg_catalog"]:
            parts = parts[-1:]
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
        if name not in PG_CATALOG_ALLOWED_FUNCTIONS and not (
            len(parts) == 1 and (name in self._pinned or name in self._extra_bare)
        ):
            raise ReadOnlyQueryError(_function_message(qualified))
        if len(parts) == 1:
            self._use_bare(name)

    def visit_A_Expr(self, ancestors, node):
        self.bare_operators.update(_BETWEEN_OPERATORS.get(node.kind, ()))
        self._check_operator([str(part.sval) for part in node.name or ()])

    def visit_JoinExpr(self, ancestors, node):
        if node.usingClause or node.isNatural:
            self.bare_operators.add("=")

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
        if len(parts) > 1 and parts[-2] != "pg_catalog":
            raise ReadOnlyQueryError(
                f"Operator {'.'.join(parts)} outside pg_catalog is not allowed in read-only mode"
            )
        if len(parts) == 1 and _OPERATOR_NAME.match(parts[0]):
            self.bare_operators.add(parts[0])

    def visit_RangeTableSample(self, ancestors, node):
        parts = [str(part.sval) for part in node.method]
        method = _strip_pg_catalog(parts)
        if method is None or method not in _ALLOWED_TABLESAMPLE_METHODS:
            raise ReadOnlyQueryError(
                f"TABLESAMPLE method {'.'.join(parts)} is not allowed in read-only mode"
            )

        if len(parts) == 1:
            self.sample_methods.add(method)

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

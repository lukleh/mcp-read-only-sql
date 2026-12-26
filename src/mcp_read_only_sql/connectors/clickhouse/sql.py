"""ClickHouse lexical boundaries for client-controlled output.

Check statement families before connection, independently of server readonly.
Tokenize native literals and comments without rewriting the submitted SQL.
"""

import re
from dataclasses import dataclass
from itertools import pairwise

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from ...utils.sql_guard import ReadOnlyQueryError

_HEREDOC = re.compile(r"\$[A-Za-z0-9_]*\$")
_WORD = re.compile(r"[A-Za-z0-9_$]+")
_ENCODED_STRING = re.compile(r"(?:[xX]'[0-9A-Fa-f]*'|[bB]'[01]*')")
# ClickHouse also treats these format characters as UTF-8 whitespace.
_EXTRA_WHITESPACE = frozenset("\u180e\u200b\u200c\u200d\u2060\ufeff")

@dataclass(frozen=True)
class _Token:
    kind: str
    value: str
    end: int
    encoded_prefix: int | None = None
    name: str = ""  # Upper-cased word or quoted identifier


def _identifier_name(raw: str) -> str:
    """Return a quoted name for comparison, refusing any backslash escape.

    ClickHouse has several ways to hide a name in escapes: \\xHH is a letter,
    \\N is nothing, and it even accepts invalid hex digits.
    """
    if "\\" in raw:
        raise ReadOnlyQueryError(
            "Backslashes in quoted ClickHouse identifiers are not allowed because "
            "they can disguise a function name; write the name without escapes and "
            "double a quote character to include it"
        )
    return raw.upper()


def _is_disputed_heredoc(query: str, start: int) -> bool:
    """Find a repeated ``$...$`` that servers before 25.8 read as a heredoc."""
    end = query.find("$", start + 1)
    return end >= 0 and query.find(query[start:end + 1], end + 1) >= 0


def _tokens(query: str, comments: list[str] | None = None) -> tuple[list[_Token], bool]:
    """Tokenize ClickHouse quoting, heredocs, and nested/line comments.

    The text of each comment is added to ``comments`` when it is given.
    """
    tokens = []
    parser_compatible = True
    i = 0
    while i < len(query):
        ch = query[i]
        if ch.isspace() or ch in _EXTRA_WHITESPACE:
            if ch in _EXTRA_WHITESPACE:
                parser_compatible = False
            i += 1
        elif query.startswith(("--", "//", "#!", "# "), i):
            # A carriage return does not end a ClickHouse line comment.
            start = i
            while i < len(query) and query[i] != "\n":
                i += 1
            if comments is not None:
                comments.append(query[start:i])
        elif query.startswith("/*", i):
            depth = 1
            start = i
            i += 2
            while i < len(query) and depth:
                if query.startswith("/*", i):
                    depth += 1
                    i += 2
                elif query.startswith("*/", i):
                    depth -= 1
                    i += 2
                else:
                    i += 1
            if depth:
                raise ReadOnlyQueryError("Unterminated ClickHouse comment")
            if comments is not None:
                comments.append(query[start:i])
        elif ch in "xXbB" and query[i + 1:i + 2] == "'":
            # ClickHouse lexes adjacent hex/binary prefixes as string literals.
            # These forms allow digits only, without ordinary quote escapes.
            encoded = _ENCODED_STRING.match(query, i)
            if encoded is None:
                raise ReadOnlyQueryError("Invalid ClickHouse encoded string literal")
            tokens.append(_Token("string", "", encoded.end(), encoded_prefix=i))
            i = encoded.end()
        elif ch in "‘“":
            parser_compatible = False
            # ClickHouse's Unicode quotes do not have escape sequences.
            closing = "’" if ch == "‘" else "”"
            end = query.find(closing, i + 1)
            if end < 0:
                raise ReadOnlyQueryError("Unterminated ClickHouse quoted value")
            name = "" if ch == "‘" else query[i + 1:end].upper()
            i = end + 1
            tokens.append(_Token("string" if ch == "‘" else "identifier", "", i, name=name))
        elif ch in "'\"`":
            quote = ch
            i += 1
            start = i
            while i < len(query):
                if query[i] == "\\":
                    i += 2
                elif query[i] == quote:
                    i += 1
                    if i < len(query) and query[i] == quote:
                        i += 1
                        continue
                    break
                else:
                    i += 1
            else:
                raise ReadOnlyQueryError("Unterminated ClickHouse quoted value")
            name = "" if quote == "'" else _identifier_name(query[start:i - 1])
            tokens.append(_Token("string" if quote == "'" else "identifier", "", i, name=name))
        elif ch == "$" and (match := _HEREDOC.match(query, i)):
            tag = match.group()
            end = query.find(tag, match.end())
            if end < 0:
                # An unmatched $tag$ prefix can instead be an identifier.
                word = _WORD.match(query, i)
                assert word is not None
                name = word.group().upper()
                tokens.append(_Token("word", name, word.end(), name=name))
                i = word.end()
            else:
                tokens.append(_Token("string", "", end + len(tag)))
                i = end + len(tag)
        elif ch == "$" and _is_disputed_heredoc(query, i):
            raise ReadOnlyQueryError(
                "ClickHouse heredoc tags may contain only letters, digits and underscores; "
                "server versions disagree about any other tag"
            )
        elif match := _WORD.match(query, i):
            if ch.isdigit() and "$" in match.group():
                # The server ends the number there and may start a heredoc.
                raise ReadOnlyQueryError(
                    "Separate a number from a following '$' in ClickHouse queries"
                )
            name = match.group().upper()
            tokens.append(_Token("word", name, match.end(), name=name))
            i = match.end()
        else:
            tokens.append(_Token("symbol", ch, i + 1))
            i += 1
    return tokens, parser_compatible


# ClickHouse permits keywords as identifiers. Only classify the command
# position, including the target of EXPLAIN and the outer query after WITH.
_READ_COMMANDS = {"SELECT", "FROM", "SHOW", "DESCRIBE", "DESC", "EXISTS", "VALUES"}
_EXPLAIN_MODES = {
    "AST", "SYNTAX", "QUERY", "TREE", "PLAN", "PIPELINE", "ESTIMATE",
    "OPTIMIZATIONS", "ANALYZE", "WHATIF", "SUBSTRAIT",
}


_CLUSTER_FUNCTIONS = {"CLUSTER", "CLUSTERALLREPLICAS"}
_LOCAL_TABLE_FUNCTIONS = {"MERGE", "NUMBERS", "VIEW"}
# readonly=1 allows these although they write: a counter in Keeper and the
# server log.
_WRITING_FUNCTIONS = {"GENERATESERIALID": "generateSerialID", "LOGTRACE": "logTrace"}


def _refuse_described_function(target: list[str]) -> None:
    """Allow DESCRIBE of a table or subquery, not of a table function.

    Before 26.3 the server runs url(), remote() and the like to find their
    columns despite readonly=1, and their arguments may contain subqueries.
    Inside a subquery it refuses them.
    """
    if len(target) > 1 and target[0] == "TABLE":
        target = target[1:]
    if target[:1] != ["("] and "(" in target:
        raise ReadOnlyQueryError(
            "ClickHouse DESCRIBE of a table function is not allowed because it can "
            "contact other servers; describe a table or a subquery instead"
        )


def _refuse_unsafe_functions(tokens: list[_Token]) -> None:
    """Refuse functions that write or send data although readonly=1 allows them."""
    for i, token in enumerate(tokens):
        if token.name in _WRITING_FUNCTIONS:
            raise ReadOnlyQueryError(
                f"ClickHouse function {_WRITING_FUNCTIONS[token.name]} is not allowed "
                "in read-only mode because it writes on the server"
            )
        if token.name == "HASCOLUMNINTABLE":
            # With a hostname it connects there. Arguments can come from
            # untuple() or z.*, so their number cannot be told from the text.
            raise ReadOnlyQueryError(
                "ClickHouse function hasColumnInTable is not allowed because it can "
                "contact other servers; query system.columns instead"
            )
        called = tokens[i + 1:i + 2] and tokens[i + 1].value == "("
        if called and (
            token.name == "VIEWIFPERMITTED"
            or token.name in _CLUSTER_FUNCTIONS and _wraps_table_function(tokens, i + 1)
        ):
            # Servers before 24.3 run url() and the like in there.
            raise ReadOnlyQueryError(
                "ClickHouse viewIfPermitted, and any function call inside the arguments of "
                "cluster or clusterAllReplicas other than merge, numbers or view, are not "
                "allowed because they can contact other servers; write names literally and "
                "omit the sharding key"
            )


def _wraps_table_function(tokens: list[_Token], start: int) -> bool:
    """Find a call in the argument list at ``start``, except to a local function.

    The server checks what a local function itself reads.
    """
    depth = 0
    local_from = None
    for i in range(start, len(tokens)):
        if tokens[i].value == "(":
            depth += 1
            name = tokens[i - 1].name
            if depth > 1 and local_from is None and name:
                if name not in _LOCAL_TABLE_FUNCTIONS:
                    return True
                local_from = depth
        elif tokens[i].value == ")":
            if depth == local_from:
                local_from = None
            depth -= 1
            if depth == 0:
                break
    return False


def _require_read_statement(tokens: list[_Token]) -> None:
    words = [token.value for token in tokens]
    i = 0
    while i < len(words):
        command = words[i]
        if command in _READ_COMMANDS:
            if command in ("DESCRIBE", "DESC"):
                _refuse_described_function(words[i + 1:])
            return
        if command == "(":
            i += 1
            continue
        if command == "EXPLAIN":
            i += 1
            if words[i:i + 2] in (["TABLE", "OVERRIDE"], ["CURRENT", "TRANSACTION"]):
                return
            while i < len(words):
                # EXPLAIN options are name=value pairs before the query.
                if i + 2 < len(words) and words[i + 1] == "=":
                    i += 3
                    if i < len(words) and words[i] == ",":
                        i += 1
                elif words[i] in _EXPLAIN_MODES:
                    i += 1
                else:
                    break
            continue
        if command == "WITH":
            depth = 0
            has_query = False
            for j in range(i + 1, len(words)):
                word = words[j]
                if word in ("(", "[", "{"):
                    depth += 1
                elif word in (")", "]", "}"):
                    depth -= 1
                elif depth == 0:
                    if word == "INSERT" and words[j + 1:j + 2] == ["INTO"]:
                        has_query = False
                        break
                    if word in ("SELECT", "FROM"):
                        has_query = True
            if has_query:
                return
            break
        break
    raise ReadOnlyQueryError("Unknown or prohibited ClickHouse command. Only read-only queries are allowed")


_PARALLEL_WITH_MODIFIERS = {"TOTALS", "ROLLUP", "CUBE", "FILL", "TIES"}
_AFTER_SETTINGS_COLUMN = frozenset({
    "SELECT", "FROM", "AS", "ASC", "DESC", "NULLS", "IS", "IN", "NOT", "AND", "OR", "LIKE",
    "ILIKE", "REGEXP", "BETWEEN", "THEN", "WHEN", "ELSE", "END", "LIMIT", "OFFSET", "FETCH",
    "ORDER", "GROUP", "HAVING", "QUALIFY", "WINDOW", "WHERE", "PREWHERE", "SAMPLE", "FINAL",
    "UNION", "EXCEPT", "INTERSECT", "ON", "USING", "JOIN", "INNER", "LEFT", "RIGHT", "FULL",
    "CROSS", "ANY", "ALL", "ASOF", "SEMI", "ANTI", "GLOBAL", "ARRAY", "PASTE", "DIV", "MOD",
    "COLLATE", "WITH", "FORMAT", "INTO", "SETTINGS", "ROWS", "RANGE",
})


def _starts_settings_clause(tokens: list[_Token], i: int) -> bool:
    """Tell a SETTINGS clause at ``i`` from a column, table or SHOW SETTINGS."""
    end = _Token("symbol", "", 0)
    after = [*tokens[i + 1:i + 2], end][0]
    if tokens[0].value == "SHOW" and (
        i == 1 or i == 2 and tokens[1].value in {"CHANGED", "CREATE"}
    ):
        return False
    # A name before the dot qualifies a column. A number such as "1." does not.
    if i >= 2 and tokens[i - 1].value == "." and not tokens[i - 2].value[:1].isdigit():
        return False
    if after.value in {"FINAL", "LIMIT", "OFFSET"} and tokens[i + 2:i + 3] and tokens[i + 2].value == ",":
        # The clause may switch on several settings by name alone.
        return True
    if after.kind == "word" and after.value in _AFTER_SETTINGS_COLUMN:
        # A setting may share its name with a keyword, and the clause may list
        # bare names first: "SETTINGS final, readonly = 0".
        rest = tokens[i + 2:]
        while len(rest) > 1 and rest[0].value in {",", "."} and rest[1].kind in {"word", "identifier"}:
            rest = rest[2:]
        return bool(rest) and rest[0].value == "="
    return after.kind in {"word", "identifier"}


def _refuse_nested_commands(tokens: list[_Token]) -> None:
    """Refuse a second PARALLEL WITH statement and query-level SETTINGS.

    The server may run the second statement even when it reports an error.
    Older servers let SETTINGS in a subquery turn readonly off.
    """
    for i, token in enumerate(tokens):
        after, then = [*(t.value for t in tokens[i + 1:i + 3]), "", ""][:2]
        if token.value == "PARALLEL" and after == "WITH" and then not in _PARALLEL_WITH_MODIFIERS:
            raise ReadOnlyQueryError("ClickHouse PARALLEL WITH is not allowed in read-only mode")
        if token.value == "SETTINGS" and _starts_settings_clause(tokens, i):
            raise ReadOnlyQueryError(
                "ClickHouse SETTINGS clauses are not allowed; quote an identifier named SETTINGS"
            )


# clickhouse-client looks for these words in the first {...} of a comment. A
# quoted JSON key such as {"error": 1} is not one of them. The client ignores
# {"title": "error rate"} and {"echo": 1} too, but those are refused: only a
# quote directly after retry, error, serverError or clientError lets a word pass,
# and the client reads echo"" as a hint.
_CLIENT_HINT = re.compile(
    r"(?<![A-Za-z0-9_])(?:echo(?:On|Off)?|(?:retry|error|serverError|clientError)(?![\"'`]))"
    r"(?![A-Za-z0-9_])"
)


def refuse_client_hints(query: str) -> None:
    """Refuse the test hints clickhouse-client reads from comments.

    ``-- { serverError 395 }`` makes the client hide that error, so a query that
    failed halfway looks complete. ``-- { echoOn }`` adds the query to the result.
    """
    if "{" not in query:
        return
    comments: list[str] = []
    _tokens(query, comments)
    for comment in comments:
        if _CLIENT_HINT.search(comment.partition("{")[2].partition("}")[0]):
            raise ReadOnlyQueryError(
                "Comments with clickhouse-client test hints, such as { serverError 395 } "
                "or { echoOn }, are not allowed because they can hide a failed query. "
                "A comment is refused when its first {...} contains echo, echoOn or echoOff "
                "as a word, or retry, error, serverError or clientError as a word that no "
                "quote follows directly; remove the braces, the word or the comment"
            )


def is_explain_ast(query: str) -> bool:
    """Identify validated EXPLAIN AST queries, including leading comments."""
    if "explain" not in query.lower():
        return False
    tokens, _ = _tokens(query)
    return len(tokens) >= 2 and tokens[0].value == "EXPLAIN" and tokens[1].value == "AST"


def sanitize_clickhouse_read_only_sql(query: str) -> str:
    """Keep one statement and reserve output format for the connector."""
    if not query or not query.strip():
        raise ReadOnlyQueryError("Query must not be empty")
    if "\x00" in query:
        raise ReadOnlyQueryError("SQL must not contain NUL bytes")
    stripped = query.strip()
    tokens, parser_compatible = _tokens(stripped)
    if not tokens:
        raise ReadOnlyQueryError("Query must not be empty")
    semicolons = [i for i, token in enumerate(tokens) if token.value == ";"]
    if semicolons and (len(semicolons) != 1 or semicolons[0] != len(tokens) - 1):
        raise ReadOnlyQueryError("Multiple SQL statements are not allowed in read-only mode")
    # ClickHouse's output parser requires a string literal after INTO OUTFILE.
    # Without that operand, the words can be a column and its implicit alias.
    # Quoted identifiers are rejected as a conservative filename boundary too.
    for first, second, path in zip(tokens, tokens[1:], tokens[2:]):
        if first.value == "INTO" and second.value == "OUTFILE" and path.kind in ("string", "identifier"):
            raise ReadOnlyQueryError(
                "ClickHouse INTO OUTFILE is not allowed; results use managed files"
            )
    _require_read_statement(tokens)
    # An output FORMAT needs a following identifier. A trailing alias,
    # format(...), or format followed by punctuation cannot be that clause.
    # Check every occurrence, including after any innocuous ones.
    if any(
        token.value == "FORMAT" and following.value not in {"(", ")", ",", ";", "=", "."}
        for token, following in pairwise(tokens)
    ):
        if not parser_compatible:
            # SQLGlot treats these native quote/whitespace forms as identifiers,
            # which can hide output clauses. Refuse rather than rewrite SQL.
            raise ReadOnlyQueryError(
                "Cannot validate ClickHouse FORMAT usage with Unicode quotes or "
                "format-character whitespace; use ASCII syntax or quote identifiers named FORMAT"
            )
        try:
            # The lexer has already checked the optional trailing semicolon.
            # Parse only through the last SQL token, excluding that semicolon
            # and trailing comments, including ClickHouse's // syntax.
            last_token = tokens[-2] if semicolons else tokens[-1]
            # SQLGlot does not recognize native hex/bit literals. Their
            # contents were checked as digits only. Mask just the prefix
            # in the parser copy so they stay opaque string tokens.
            parser_sql = list(stripped[:last_token.end])
            for token in tokens:
                if token.encoded_prefix is not None:
                    parser_sql[token.encoded_prefix] = " "
            trees = sqlglot.parse("".join(parser_sql), read="clickhouse")
        except SqlglotError as exc:
            raise ReadOnlyQueryError(
                "Cannot validate ClickHouse FORMAT usage; quote identifiers named FORMAT "
                "or remove the output clause"
            ) from exc
        if len(trees) != 1 or trees[0] is None or any(
            isinstance(node, exp.Command) for node in trees[0].walk()
        ):
            raise ReadOnlyQueryError(
                "Cannot validate ClickHouse FORMAT usage; omit output FORMAT clauses "
                "or quote identifiers named FORMAT"
            )
        # Formatting functions also use a "format" argument for input data;
        # only query modifiers and file-format properties control output.
        if any(
            isinstance(node, exp.FileFormatProperty)
            or (
                isinstance(node, (exp.Query, exp.Table, exp.TableFromRows, exp.Values))
                and node.args.get("format") is not None
            )
            for node in trees[0].walk()
        ):
            raise ReadOnlyQueryError(
                "ClickHouse FORMAT clauses are not allowed; results use TabSeparatedWithNames"
            )
    _refuse_nested_commands(tokens)
    _refuse_unsafe_functions(tokens)
    return stripped

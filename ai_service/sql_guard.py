from collections.abc import Iterator

from pglast import ast, parse_sql
from pglast.parser import ParseError
from pglast.stream import RawStream

REPORTS = {"leave_requests", "attendance"}
FUNCTIONS = {"avg", "count", "date_trunc", "max", "min", "round", "sum"}
TYPES = {"date", "interval", "int4", "int8", "numeric", "text", "timestamp", "timestamptz"}
OPERATORS = {"=", "<>", "<", "<=", ">", ">=", "+", "-", "*", "/", "%", "~~", "~~*"}
NODES = {
    "SelectStmt", "RangeVar", "Alias", "ResTarget", "ColumnRef", "A_Star",
    "String", "Integer", "Float", "Boolean", "A_Const", "A_Expr", "BoolExpr",
    "NullTest", "FuncCall", "SortBy", "TypeCast", "TypeName", "SQLValueFunction",
    "CaseExpr", "CaseWhen",
}


def nodes(value: object) -> Iterator[ast.Node]:
    if isinstance(value, ast.Node):
        yield value
        for field in value:
            yield from nodes(getattr(value, field))
    elif isinstance(value, (tuple, list)):
        for item in value:
            yield from nodes(item)


def names(values: tuple[ast.String, ...]) -> tuple[str, ...]:
    return tuple(value.sval for value in values)


def guarded_query(sql: str) -> str:
    try:
        statements = parse_sql(sql)
    except ParseError:
        raise ValueError("Model returned invalid PostgreSQL SQL") from None
    if len(statements) != 1 or not isinstance(statements[0].stmt, ast.SelectStmt):
        raise ValueError("Expected one SELECT")

    query = statements[0].stmt
    sources = query.fromClause or ()
    if len(sources) != 1 or not isinstance(sources[0], ast.RangeVar):
        raise ValueError("SELECT must use one approved reporting view")
    source = sources[0]
    if source.catalogname or source.schemaname != "reporting" or source.relname not in REPORTS:
        raise ValueError("Reporting view is not approved")

    for node in nodes(query):
        if type(node).__name__ not in NODES:
            raise ValueError("SQL contains an unsupported feature")
        if isinstance(node, ast.SelectStmt) and (
            node is not query or node.intoClause or node.lockingClause
        ):
            raise ValueError("Only a simple read-only SELECT is allowed")
        if isinstance(node, ast.FuncCall):
            function = names(node.funcname)
            if len(function) != 1 or function[0] not in FUNCTIONS:
                raise ValueError("SQL function is not approved")
        if isinstance(node, ast.A_Expr) and node.name:
            operator = names(node.name)
            if len(operator) != 1 or operator[0] not in OPERATORS:
                raise ValueError("SQL operator is not approved")
        if isinstance(node, ast.SortBy) and node.useOp:
            raise ValueError("Custom sort operators are not supported")
        if isinstance(node, ast.TypeName):
            type_names = names(node.names or ())
            if not type_names or type_names[:-1] not in ((), ("pg_catalog",)) or type_names[-1] not in TYPES:
                raise ValueError("SQL type is not approved")
        if isinstance(node, ast.SQLValueFunction) and node.op.name not in {
            "SVFOP_CURRENT_DATE", "SVFOP_CURRENT_TIMESTAMP",
        }:
            raise ValueError("SQL value expression is not approved")

    return RawStream()(query)
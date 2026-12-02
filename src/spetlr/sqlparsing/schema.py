"""Turn sql column definitions, like "a int, b struct<c: string>",
into a pyspark StructType."""

from pyspark.sql import types as t
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError

from spetlr.sqlparsing.dialect import SpetlrDatabricks


class SchemaExtractionError(Exception):
    pass


class _SchemaDialect(SpetlrDatabricks):
    # Unknown type names are parsed instead of failing,
    # so that the error can name the type.
    SUPPORTS_USER_DEFINED_TYPES = True


_DIALECT = _SchemaDialect()

# Sql type names, as sqlglot writes them, that map directly to a pyspark type
# without parameters. sqlglot normalises aliases, e.g. INTEGER -> INT,
# LONG -> BIGINT, SHORT -> SMALLINT, BYTE -> TINYINT, REAL -> FLOAT.
_SIMPLE_TYPES = dict(
    BOOLEAN=t.BooleanType,
    TINYINT=t.ByteType,
    SMALLINT=t.ShortType,
    INT=t.IntegerType,
    BIGINT=t.LongType,
    FLOAT=t.FloatType,
    DOUBLE=t.DoubleType,
    DATE=t.DateType,
    TIMESTAMP=t.TimestampType,
    STRING=t.StringType,
    BINARY=t.BinaryType,
)

# Types that only newer pyspark versions provide.
# They are supported whenever the installed pyspark has them,
# so that an older pyspark can still parse every other type.
_OPTIONAL_TYPES = dict(
    TIMESTAMP_NTZ="TimestampNTZType",
    VARIANT="VariantType",
)
for _sql_name, _class_name in _OPTIONAL_TYPES.items():
    if hasattr(t, _class_name):
        _SIMPLE_TYPES[_sql_name] = getattr(t, _class_name)

_DType = exp.DataType.Type


def get_schema(sql: str) -> t.StructType:
    """from sql table schema to structType"""
    sql = sql.strip()
    if sql.startswith("(") and sql.endswith(")"):
        sql = sql[1:-1]

    try:
        create = _DIALECT.parse(f"CREATE TABLE __spetlr_schema ({sql}\n)")
    except (ParseError, TokenError) as e:
        raise SchemaExtractionError(f"Unable to parse the schema: {e}") from e

    create = [c for c in create if c is not None]
    if (
        len(create) != 1
        or not isinstance(create[0], exp.Create)
        or not isinstance(create[0].this, exp.Schema)
    ):
        raise SchemaExtractionError(f"Unable to parse the schema: {sql}")

    return _struct(create[0].this.expressions)


def _struct(columns) -> t.StructType:
    struct = t.StructType()
    for column in columns:
        if not isinstance(column, exp.ColumnDef) or column.args.get("kind") is None:
            raise SchemaExtractionError(
                f"Expected a column name and type, got: {column.sql()}"
            )
        nullable = True
        metadata = {}
        for constraint in column.args.get("constraints") or []:
            kind = constraint.args.get("kind")
            if isinstance(kind, exp.NotNullColumnConstraint):
                nullable = bool(kind.args.get("allow_null"))
            elif isinstance(kind, exp.CommentColumnConstraint):
                metadata.setdefault("comment", kind.this.this)
            # GENERATED, DEFAULT and other constraints don't affect the schema.

        struct.add(column.name, _data_type(column.args["kind"]), nullable, metadata)
    return struct


def _data_type(dt: exp.DataType) -> t.DataType:
    kind = dt.this

    if kind == _DType.STRUCT:
        return _struct(dt.expressions)

    if kind == _DType.ARRAY:
        (element,) = dt.expressions
        return t.ArrayType(_data_type(element))

    if kind == _DType.MAP:
        key, value = dt.expressions
        return t.MapType(_data_type(key), _data_type(value))

    if kind == _DType.DECIMAL:
        params = [int(p.this.this) for p in dt.expressions]
        return t.DecimalType(*params)

    if kind == _DType.USERDEFINED:
        type_name = dt.args.get("kind", "")
        raise NotImplementedError(f"Data type not implemented: {type_name.upper()}")

    type_name = dt.sql(dialect=_DIALECT).upper()

    if type_name in _SIMPLE_TYPES:
        return _SIMPLE_TYPES[type_name]()

    if type_name in _OPTIONAL_TYPES:
        raise NotImplementedError(
            f"Data type {type_name} needs pyspark.sql.types."
            f"{_OPTIONAL_TYPES[type_name]}, "
            "which this pyspark version does not provide."
        )

    raise NotImplementedError(f"Data type not implemented: {type_name}")

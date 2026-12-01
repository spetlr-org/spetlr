# Functions documentation

Functions in spetlr:

* [Drop table cascade](#drop-table-cascade)

## Drop table cascade
Deprecated: use `DeltaHandle.drop_and_delete()` instead.

The function drops a databricks database table.
It raises `NoTableException` if the table does not exist.

```python
def drop_table_cascade(DBDotTableName: str) -> None:
    ...
```
Usage example:
``` python
drop_table_cascade("test.testTable")
```

With Unity Catalog, dropping a managed table also removes its data files,
so the function no longer deletes the table directory itself.
See the [Databricks documentation](https://docs.databricks.com/sql/language-manual/sql-ref-syntax-ddl-drop-table.html).

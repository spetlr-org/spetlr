-- spetlr.Configurator key: VariantDb
CREATE SCHEMA IF NOT EXISTS variant_test_db{ID}
COMMENT "Tests tables with VARIANT columns";

-- spetlr.Configurator key: VariantTable
CREATE TABLE IF NOT EXISTS {VariantDb}.variant_tbl
(
  id int NOT NULL,
  payload variant COMMENT "raw json payload",
  nested struct<label: string, extra: variant>,
  items array<variant>,
  loaded_at timestamp_ntz
)
USING DELTA
COMMENT "Table with VARIANT columns";

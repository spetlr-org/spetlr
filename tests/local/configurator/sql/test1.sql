-- spetlr.Configurator key: MySparkDb
CREATE DATABASE IF NOT EXISTS my_db1{ID}
COMMENT "Dummy Database 1"
LOCATION "/tmp/foo/bar/my_db1/"
WITH DBPROPERTIES ("property_name"="property_value");

-- COMMAND ----------

-- spetlr.Configurator key: MyDetailsTable
CREATE TABLE IF NOT EXISTS my_db1{ID}.details
(
  {MyAlias_schema},
  another int
  -- comment with ;
)
USING DELTA
COMMENT "Dummy Database 1 details"
LOCATION "/Volumes/cat/sch/vol/foo/bar/my_db1/details/";

-- pure configurator magic in this statement
-- spetlr.Configurator key: MyAlias
-- spetlr.Configurator alias: MySqlTable
;


-- SPETLR.CONFIGURATOR key: MySqlTable
-- spetlr.Configurator delete_on_delta_schema_mismatch: true
CREATE TABLE IF NOT EXISTS {MySparkDb}.tbl1
(
  a int,
  b int,
  c string,
  d timestamp
)
USING DELTA
OPTIONS (key1='val1', key2="val2")
PARTITIONED BY ( a, b )
CLUSTER BY ( a, b )
CLUSTERED BY ( c,d )
         SORTED BY ( a, b DESC )
        INTO 5 BUCKETS
COMMENT "Dummy Database 1 table 1"
LOCATION "/Volumes/cat/sch/vol/foo/bar/my_db1/tbl1/"
TBLPROPERTIES ( key1='val1', key2='val2', my.key.3=true )
;


-- SPETLR.CONFIGURATOR key: MyVolume
-- This path property should not be necessary, since it follows from the SQL.
-- SPETLR.CONFIGURATOR path: /Volumes/{CATALOG}/{MySparkDb}/my_volume
CREATE VOLUME IF NOT EXISTS {MySparkDb}.my_volume
COMMENT "Dummy Database 1 volume";


-- SPETLR.CONFIGURATOR key: MyVolumeTable
-- spetlr.Configurator delete_on_delta_schema_mismatch: true
CREATE TABLE IF NOT EXISTS delta.`{MyVolume_path}/tbl1`
(
  a int,
  b int,
  c string,
  d timestamp
)
;

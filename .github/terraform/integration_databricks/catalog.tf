## This module is to create the unity catalog 3-levels namespace components (catalog.schema.volume) ##
## Data componenets like tables and views will not be created here. as they will be handled during ETL ##

# Create catalog for catalog data ---------------------------------------------------------------------------------
resource "databricks_catalog" "catalog" {
  provider = databricks.workspace

  name           = module.config.integration.resource_name
  comment        = "Catalog to encapsulate all catalog data schema"
  isolation_mode = "ISOLATED"
  # force_destroy  = true
  storage_root = databricks_external_location.catalog.url
  owner        = databricks_group.catalog_users.display_name
  depends_on = [
    databricks_external_location.catalog,
    data.databricks_group.db_metastore_admin_group
  ]
}

# Make the test catalog the workspace default,
# so unqualified schema and table names are created in it.
resource "databricks_default_namespace_setting" "default_catalog" {
  provider = databricks.workspace

  namespace {
    value = databricks_catalog.catalog.name
  }
  depends_on = [databricks_workspace_binding.bind_ws]
}

resource "databricks_workspace_binding" "bind_ws" {
  provider = databricks.workspace

  securable_name = databricks_catalog.catalog.name
  workspace_id   = data.azurerm_databricks_workspace.db_workspace.workspace_id
  binding_type   = "BINDING_TYPE_READ_WRITE"
}

# Catalogs created through the API have no default schema,
# unlike catalogs created in the UI or with SQL.
# Unqualified names such as views in the tests go to the default schema.
resource "databricks_schema" "default" {
  provider = databricks.workspace

  catalog_name = databricks_catalog.catalog.name
  name         = "default"
  comment      = "Default schema for unqualified names"
  owner        = databricks_group.catalog_users.display_name
  depends_on = [
    databricks_catalog.catalog,
    databricks_grants.catalog
  ]
}

resource "databricks_schema" "volumes" {
  provider = databricks.workspace

  catalog_name = databricks_catalog.catalog.name
  name         = "volumes"
  comment      = "this schema is for all volumes"
  properties = {
    kind = "various"
  }
  owner = databricks_group.catalog_users.display_name
  depends_on = [
    databricks_catalog.catalog,
    databricks_grants.catalog
  ]
}

# Managed volume for files written by the integration tests,
# such as streaming checkpoints and file based test data.
# The tests use it as /Volumes/<catalog>/volumes/tests
resource "databricks_volume" "tests" {
  provider = databricks.workspace

  name         = "tests"
  catalog_name = databricks_catalog.catalog.name
  schema_name  = databricks_schema.volumes.name
  volume_type  = "MANAGED"
  comment      = "Managed volume for files written by the integration tests"
  owner        = databricks_group.catalog_users.display_name
  depends_on = [
    databricks_schema.volumes,
  ]
}

## This module is for creating keyvault secrets ##

# Create secrets for the created captain spn credentials ----------------
resource "azurerm_key_vault_secret" "captain_id" {
  key_vault_id = azurerm_key_vault.key_vault.id
  name         = module.config.integration.captain.kv_secret_id
  value        = azuread_service_principal.captain.client_id
  depends_on = [
    azuread_service_principal.captain,
    azurerm_key_vault.key_vault,
    # azurerm_key_vault_access_policy.user_access,
    azurerm_key_vault_access_policy.spn_access
  ]
}

resource "azurerm_key_vault_secret" "captain_secret" {
  key_vault_id = azurerm_key_vault.key_vault.id
  name         = module.config.integration.captain.kv_secret_pass
  value        = azuread_application_password.captain.value
  depends_on = [
    azuread_application_password.captain,
    azurerm_key_vault.key_vault,
    # azurerm_key_vault_access_policy.user_access,
    azurerm_key_vault_access_policy.spn_access
  ]
}

resource "azurerm_key_vault_secret" "captain_tenant_id" {

  key_vault_id = azurerm_key_vault.key_vault.id
  name         = module.config.integration.captain.kv_secret_tenant
  value        = azuread_service_principal.captain.application_tenant_id
  depends_on = [
    azuread_service_principal.captain,
    # azurerm_key_vault_access_policy.user_access,
    azurerm_key_vault.key_vault,
    azurerm_key_vault_access_policy.spn_access
  ]
}

# Create secrets for the cosmos db account --------------------------------
resource "azurerm_key_vault_secret" "cosmos_key" {
  key_vault_id = azurerm_key_vault.key_vault.id
  name         = "Cosmos--AccountKey"
  value        = data.azurerm_cosmosdb_account.cosmos.primary_key
  depends_on = [
    data.azurerm_cosmosdb_account.cosmos,
    # azurerm_key_vault_access_policy.user_access,
    azurerm_key_vault.key_vault,
    azurerm_key_vault_access_policy.spn_access
  ]
}

resource "azurerm_key_vault_secret" "cosmos_endpoint" {
  key_vault_id = azurerm_key_vault.key_vault.id
  name         = "Cosmos--Endpoint"
  value        = data.azurerm_cosmosdb_account.cosmos.endpoint
  depends_on = [
    data.azurerm_cosmosdb_account.cosmos,
    # azurerm_key_vault_access_policy.user_access,
    azurerm_key_vault.key_vault,
    azurerm_key_vault_access_policy.spn_access
  ]
}

resource "azurerm_key_vault_secret" "cosmos_rg" {
  key_vault_id = azurerm_key_vault.key_vault.id
  name         = "Cosmos--Resourcegroup"
  value        = data.azurerm_cosmosdb_account.cosmos.resource_group_name
  depends_on = [
    data.azurerm_cosmosdb_account.cosmos,
    # azurerm_key_vault_access_policy.user_access,
    azurerm_key_vault.key_vault,
    azurerm_key_vault_access_policy.spn_access
  ]
}

resource "azurerm_key_vault_secret" "cosmos_subid" {
  key_vault_id = azurerm_key_vault.key_vault.id
  name         = "Cosmos--Subscriptionid"
  value        = data.azurerm_subscription.primary.subscription_id
  depends_on = [
    data.azurerm_cosmosdb_account.cosmos,
    azurerm_key_vault.key_vault,
    azurerm_key_vault_access_policy.spn_access
  ]
}


resource "azurerm_key_vault_secret" "cosmos_name" {
  key_vault_id = azurerm_key_vault.key_vault.id
  name         = "Cosmos--Accountname"
  value        = data.azurerm_cosmosdb_account.cosmos.name
  depends_on = [
    data.azurerm_cosmosdb_account.cosmos,
    # azurerm_key_vault_access_policy.user_access,
    azurerm_key_vault.key_vault,
    azurerm_key_vault_access_policy.spn_access
  ]
}

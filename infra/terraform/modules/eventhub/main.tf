data "azurerm_client_config" "current" {}

resource "azurerm_resource_group" "poc" {
  name     = var.resource_group_name
  location = var.location
  tags     = var.tags
}

resource "azurerm_eventhub_namespace" "poc" {
  name                = var.namespace_name
  location            = azurerm_resource_group.poc.location
  resource_group_name = azurerm_resource_group.poc.name
  sku                 = "Basic"
  capacity            = 1
  tags                = var.tags
}

resource "azurerm_eventhub" "poc_events" {
  name                = var.eventhub_name
  namespace_name      = azurerm_eventhub_namespace.poc.name
  resource_group_name = azurerm_resource_group.poc.name
  partition_count     = 2
  message_retention   = 1
}

resource "azurerm_role_assignment" "deployer_data_sender" {
  scope                = azurerm_eventhub_namespace.poc.id
  role_definition_name = "Azure Event Hubs Data Sender"
  principal_id         = data.azurerm_client_config.current.object_id
}

resource "azurerm_role_assignment" "deployer_data_receiver" {
  scope                = azurerm_eventhub_namespace.poc.id
  role_definition_name = "Azure Event Hubs Data Receiver"
  principal_id         = data.azurerm_client_config.current.object_id
}

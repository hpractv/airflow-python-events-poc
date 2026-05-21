output "eventhub_namespace_fqdn" {
  value = "${azurerm_eventhub_namespace.poc.name}.servicebus.windows.net"
}

output "eventhub_name" {
  value = azurerm_eventhub.poc_events.name
}

output "resource_group_name" {
  value = azurerm_resource_group.poc.name
}

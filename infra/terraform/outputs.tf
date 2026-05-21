output "eventhub_namespace_fqdn" {
  description = "Event Hubs namespace FQDN (azure only)"
  value       = var.eventhub_target == "azure" ? module.eventhub[0].eventhub_namespace_fqdn : null
}

output "eventhub_name" {
  description = "Event Hub name"
  value       = var.eventhub_name
}

output "eventhub_target" {
  description = "Active Event Hub target"
  value       = var.eventhub_target
}

output "eventhub_connection_string" {
  description = "Emulator connection string (local only)"
  value       = var.eventhub_target == "local" ? module.local_docker[0].eventhub_connection_string : null
  sensitive   = true
}

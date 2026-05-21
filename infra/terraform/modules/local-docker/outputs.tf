output "eventhub_connection_string" {
  value     = local.emulator_conn_str
  sensitive = true
}

output "outbox_database_url" {
  value = "postgresql://airflow:airflow@localhost:5432/app"
}

module "eventhub" {
  count  = var.eventhub_target == "azure" ? 1 : 0
  source = "./modules/eventhub"

  resource_group_name = var.resource_group_name
  location            = var.location
  namespace_name      = var.namespace_name
  eventhub_name       = var.eventhub_name
}

module "local_docker" {
  count  = var.eventhub_target == "local" ? 1 : 0
  source = "./modules/local-docker"

  eventhub_name = var.eventhub_name
}

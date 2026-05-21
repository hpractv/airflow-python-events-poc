variable "eventhub_target" {
  description = "Target Event Hub: 'local' (emulator) or 'azure' (real namespace)"
  type        = string
  default     = "local"

  validation {
    condition     = contains(["local", "azure"], var.eventhub_target)
    error_message = "eventhub_target must be 'local' or 'azure'."
  }
}

variable "resource_group_name" {
  description = "Azure resource group name (azure target only)"
  type        = string
  default     = "rg-airflow-poc"
}

variable "location" {
  description = "Azure region (azure target only)"
  type        = string
  default     = "eastus2"
}

variable "namespace_name" {
  description = "Event Hubs namespace name (azure target only)"
  type        = string
  default     = "airflow-poc-ns"
}

variable "eventhub_name" {
  description = "Event Hub name"
  type        = string
  default     = "poc-events"
}

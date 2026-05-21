variable "resource_group_name" {
  type = string
}

variable "location" {
  type = string
}

variable "namespace_name" {
  type = string
}

variable "eventhub_name" {
  type    = string
  default = "poc-events"
}

variable "tags" {
  type    = map(string)
  default = {}
}

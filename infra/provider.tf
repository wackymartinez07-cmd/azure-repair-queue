terraform {
  required_version = "= 1.13.11"
  required_providers {
    azurerm = {
      source  = "registry.opentofu.org/hashicorp/azurerm"
      version = "= 3.117.1"
    }
  }
}

variable "run_id" {
  type = string
  validation {
    condition     = can(regex("^[a-f0-9]{16}$", var.run_id))
    error_message = "Expected a 16-character lowercase hexadecimal run ID."
  }
}

locals {
  name = "arq${var.run_id}"
}

provider "azurerm" {
  features {}
  use_cli                    = false
  skip_provider_registration = true
  environment                = "stack"
  metadata_host              = "localhost:4577"
  subscription_id            = "00000000-0000-0000-0000-000000000001"
  tenant_id                  = "00000000-0000-0000-0000-000000000002"
  client_id                  = "11111111-1111-1111-1111-111111111111"
  client_secret              = "floci-az-dev-secret"
}

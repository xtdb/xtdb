# Resource group setup
resource "azurerm_resource_group" "xtdb_infra" {
  name     = var.resource_group_name
  location = var.resource_group_location
}

# User Assigned Identity to assign roles to resources
resource "azurerm_user_assigned_identity" "xtdb_infra" {
  location            = azurerm_resource_group.xtdb_infra.location
  name                = "xtdb-identity"
  resource_group_name = azurerm_resource_group.xtdb_infra.name
}

# Sets up storage account/storage container used by XTDB
# For more configuration options, see:
# https://registry.terraform.io/modules/Azure/avm-res-storage-storageaccount/azurerm/latest
module "xtdb_storage" {
  depends_on = [
    azurerm_resource_group.xtdb_infra,
    azurerm_user_assigned_identity.xtdb_infra
  ]
  source  = "Azure/avm-res-storage-storageaccount/azurerm"
  version = "0.4.0"

  # Resource group settings
  location            = azurerm_resource_group.xtdb_infra.location
  resource_group_name = azurerm_resource_group.xtdb_infra.name

  # Storage account settings
  account_tier             = var.storage_account_tier
  account_replication_type = var.storage_account_replication_type
  name                     = var.storage_account_name

  containers = {
    xtdbstorage = {
      name                  = var.storage_account_container_name
      container_access_type = "private"
      role_assignments = {
        xtdbstorage = {
          principal_id               = azurerm_user_assigned_identity.xtdb_infra.principal_id
          role_definition_id_or_name = "Storage Blob Data Contributor"
        }
      }
    }
  }

  # Telemetry
  enable_telemetry = false

  # Public network access for storage account
  public_network_access_enabled = true
  network_rules                 = null
}

# Sets up an AKS cluster to be used by XTDB
# For more configuration options, see:
# https://github.com/Azure/terraform-azurerm-aks/tree/9.3.0
module "aks" {
  depends_on = [
    azurerm_resource_group.xtdb_infra,
    azurerm_user_assigned_identity.xtdb_infra
  ]
  # The commit tagged 9.3.0: the Terraform registry no longer serves Azure/aks/azurerm
  source = "git::https://github.com/Azure/terraform-azurerm-aks.git?ref=778b76529f7e94e3754269ba25782453b7305bbe"

  # Resource group settings
  location            = azurerm_resource_group.xtdb_infra.location
  resource_group_name = azurerm_resource_group.xtdb_infra.name

  # Cluster name and prefix
  cluster_name = var.aks_cluster_name
  prefix       = var.aks_cluster_name


  # Identity
  identity_type = "UserAssigned"
  identity_ids  = [azurerm_user_assigned_identity.xtdb_infra.id]

  oidc_issuer_enabled       = true
  workload_identity_enabled = true

  # Default/System node pool config
  agents_size               = var.aks_system_pool_vm_size
  agents_max_count          = var.aks_system_pool_node_max_count
  agents_min_count          = var.aks_system_pool_node_min_count
  agents_availability_zones = var.aks_system_pool_availability_zones
  enable_auto_scaling       = true

  # Node pools
  node_pools = {
    application = {
      name                = "xtdbpool"
      mode                = "User"
      vm_size             = var.aks_application_pool_vm_size
      max_count           = var.aks_application_pool_node_max_count
      min_count           = var.aks_application_pool_node_min_count
      zones               = var.aks_application_pool_availability_zones
      os_disk_type        = var.aks_application_pool_os_disk_type
      os_disk_size_gb     = var.aks_application_pool_os_disk_size_gb
      enable_auto_scaling = true
      kubelet_config = var.aks_application_pool_cpu_manager_policy == null ? null : {
        cpu_manager_policy = var.aks_application_pool_cpu_manager_policy
        # The azurerm provider sends false when this is unset, which stops the kubelet enforcing CPU limits
        cpu_cfs_quota_enabled = true
      }
      node_taints = var.aks_application_pool_node_taints
      node_labels = {
        "node_pool" = "xtdbpool"
      }
      upgrade_settings = {
        max_surge                     = "10%"
        drain_timeout_in_minutes      = 0
        node_soak_duration_in_minutes = 0
      }
    }
  }

  # Application insights
  log_analytics_workspace_enabled = var.create_log_analytics_workspace || var.log_analytics_workspace != null
  log_analytics_workspace = var.create_log_analytics_workspace ? {
    id                  = azurerm_log_analytics_workspace.aks[0].id
    name                = azurerm_log_analytics_workspace.aks[0].name
    location            = azurerm_log_analytics_workspace.aks[0].location
    resource_group_name = azurerm_log_analytics_workspace.aks[0].resource_group_name
  } : var.log_analytics_workspace
  oms_agent_enabled = var.create_log_analytics_workspace || var.log_analytics_workspace != null

  # Network
  rbac_aad = false
}

resource "azurerm_log_analytics_workspace" "aks" {
  count               = var.create_log_analytics_workspace ? 1 : 0
  name                = coalesce(var.log_analytics_workspace_name, "${var.aks_cluster_name}-law")
  location            = azurerm_resource_group.xtdb_infra.location
  resource_group_name = azurerm_resource_group.xtdb_infra.name
  sku                 = var.log_analytics_workspace_sku
  retention_in_days   = var.log_analytics_workspace_retention_days
}

variable "location" {
  description = "Azure region, e.g., westeurope"
  type        = string
}

variable "resource_group_name" {
  description = "Resource group name (where cluster LAW resides)"
  type        = string
}

variable "cluster_law_name" {
  description = "Name of the existing cluster Log Analytics Workspace"
  type        = string
}

# Action Group (Slack) configuration
variable "action_group_name" {
  description = "Name for the Azure Monitor Action Group"
  type        = string
  default     = "xtdb-benchmark-alerts"
}

variable "action_group_short_name" {
  description = "Short name for Action Group"
  type        = string
  default     = "xtdbbench"
}

variable "slack_webhook_url" {
  description = "Slack Incoming Webhook URL the alert relay and anomaly Logic Apps post to"
  type        = string
  sensitive   = true

  validation {
    condition     = startswith(var.slack_webhook_url, "https://hooks.slack.com/")
    error_message = "slack_webhook_url must be a https://hooks.slack.com/ URL: set TF_VAR_slack_webhook_url, see modules/bench/README.adoc."
  }
}

# Optional Slack subteam mention (e.g., <!subteam^S012345|@xtdb-team>)
variable "slack_subteam_id" {
  description = "Slack subteam (user group) ID to mention in alert messages (e.g., S012345). Leave empty to disable mention."
  type        = string
  default     = ""
}

variable "slack_subteam_label" {
  description = "Human-friendly label for the Slack subteam mention (used in fallback text), e.g., @xtdb-team"
  type        = string
  default     = "@xtdb-team"
}

# TPC-H anomaly detection configuration
variable "tpch_anomaly_logic_app_name" {
  description = "Logic App name for scheduled TPC-H anomaly detection"
  type        = string
  default     = "xtdb-bench-tpch-anomaly-schedule"
}

variable "tpch_anomaly_alert_enabled" {
  description = "Whether the TPC-H anomaly detection Logic App is enabled"
  type        = bool
  default     = true
}

variable "tpch_anomaly_scale_factor" {
  description = "TPC-H scale factor to scope anomaly detection to (e.g., 0.5)"
  type        = number
  default     = 1.0
}

variable "anomaly_repo" {
  description = "Repository (owner/name) for filtering benchmark logs and run links in alerts"
  type        = string
  default     = "xtdb/xtdb"
}

variable "anomaly_branch" {
  description = "Git branch for filtering benchmark logs (e.g., main)"
  type        = string
  default     = "main"
}

variable "anomaly_schedule_frequency" {
  description = "Recurrence frequency for anomaly detection (Minute|Hour|Day|Week|Month)"
  type        = string
  default     = "Day"
}

variable "anomaly_schedule_interval" {
  description = "Recurrence interval for anomaly detection"
  type        = number
  default     = 1
}

variable "anomaly_schedule_hour" {
  description = "Hour of day to run anomaly detection (0-23, in specified timezone)"
  type        = number
  default     = 9
}

variable "anomaly_schedule_timezone" {
  description = "Timezone for anomaly detection schedule (e.g., UTC, Europe/London)"
  type        = string
  default     = "UTC"
}

variable "anomaly_timespan" {
  description = "Time span for Logs Query API (ISO8601, e.g., P30D)"
  type        = string
  default     = "P30D"
}

variable "anomaly_baseline_n" {
  description = "Number of previous runs to average for the baseline"
  type        = number
  default     = 30
}

variable "anomaly_baseline_since" {
  description = "Ignore runs before this time (ISO8601, e.g. 2027-01-04T00:00:00Z) when detecting anomalies. Set it when a change such as new hardware makes earlier runs incomparable. Null considers every run in anomaly_timespan."
  type        = string
  default     = null
}

variable "anomaly_min_baseline_n" {
  description = "Minimum number of baseline runs, not counting the confirmation window, before an anomaly can be reported"
  type        = number
  default     = 5
}

variable "anomaly_sigma" {
  description = "Sigma multiplier for the stddev-based threshold (e.g., 2.0 for 2σ)"
  type        = number
  default     = 2
}

variable "anomaly_confirm_window" {
  description = "Number of recent runs to check for confirmation (e.g., 3 means 'last 3 runs')"
  type        = number
  default     = 3
}

variable "anomaly_confirm_threshold" {
  description = "Minimum number of runs within the confirmation window that must exceed the threshold (e.g., 2 means '2-of-3')"
  type        = number
  default     = 2
}

variable "dashboard_name" {
  description = "Name of the Azure Portal dashboard to create"
  type        = string
  default     = "xtdb-benchmark-dashboard"
}

# Yakbench anomaly detection configuration
variable "yakbench_anomaly_logic_app_name" {
  description = "Logic App name for scheduled Yakbench anomaly detection"
  type        = string
  default     = "xtdb-bench-yakbench-anomaly-schedule"
}

variable "yakbench_anomaly_alert_enabled" {
  description = "Whether the Yakbench anomaly detection Logic App is enabled"
  type        = bool
  default     = true
}

variable "yakbench_anomaly_scale_factor" {
  description = "Yakbench scale factor to scope anomaly detection to"
  type        = number
  default     = 1.0
}

# AuctionMark anomaly detection configuration
variable "auctionmark_anomaly_logic_app_name" {
  description = "Logic App name for scheduled AuctionMark anomaly detection"
  type        = string
  default     = "xtdb-bench-auctionmark-anomaly-schedule"
}

variable "auctionmark_anomaly_alert_enabled" {
  description = "Whether the AuctionMark anomaly detection Logic App is enabled"
  type        = bool
  default     = true
}

variable "auctionmark_anomaly_duration" {
  description = "AuctionMark duration (ISO 8601, e.g. PT30M) to scope anomaly detection to"
  type        = string
  default     = "PT30M"
}

# Clickbench anomaly detection configuration
variable "clickbench_anomaly_logic_app_name" {
  description = "Logic App name for scheduled Clickbench anomaly detection"
  type        = string
  default     = "xtdb-bench-clickbench-anomaly-schedule"
}

variable "clickbench_anomaly_alert_enabled" {
  description = "Whether the Clickbench anomaly detection Logic App is enabled"
  type        = bool
  default     = true
}

variable "clickbench_anomaly_size" {
  description = "Clickbench dataset size to scope anomaly detection to (tiny, small, medium, full)"
  type        = string
  default     = "medium"
}

# TSBS IoT anomaly detection configuration
variable "tsbs_iot_anomaly_logic_app_name" {
  description = "Logic App name for scheduled TSBS IoT anomaly detection"
  type        = string
  default     = "xtdb-bench-tsbs-iot-anomaly-schedule"
}

variable "tsbs_iot_anomaly_alert_enabled" {
  description = "Whether the TSBS IoT anomaly detection Logic App is enabled"
  type        = bool
  default     = true
}

variable "tsbs_iot_anomaly_devices" {
  description = "TSBS IoT devices count to scope anomaly detection to"
  type        = number
  default     = 2000
}

# Ingest TX Overhead anomaly detection configuration
variable "ingest_tx_overhead_anomaly_logic_app_name" {
  description = "Logic App name for scheduled Ingest TX Overhead anomaly detection"
  type        = string
  default     = "xtdb-bench-ingest-tx-overhead-anomaly-schedule"
}

variable "ingest_tx_overhead_anomaly_alert_enabled" {
  description = "Whether the Ingest TX Overhead anomaly detection Logic App is enabled"
  type        = bool
  default     = true
}

variable "ingest_tx_overhead_anomaly_doc_count" {
  description = "Ingest TX Overhead doc count to scope anomaly detection to"
  type        = number
  default     = 100000
}

# Patch anomaly detection configuration
variable "patch_anomaly_logic_app_name" {
  description = "Logic App name for scheduled Patch anomaly detection"
  type        = string
  default     = "xtdb-bench-patch-anomaly-schedule"
}

variable "patch_anomaly_alert_enabled" {
  description = "Whether the Patch anomaly detection Logic App is enabled"
  type        = bool
  default     = true
}

variable "patch_anomaly_doc_count" {
  description = "Patch doc count to scope anomaly detection to"
  type        = number
  default     = 500000
}

# Products anomaly detection configuration
variable "products_anomaly_logic_app_name" {
  description = "Logic App name for scheduled Products anomaly detection"
  type        = string
  default     = "xtdb-bench-products-anomaly-schedule"
}

variable "products_anomaly_alert_enabled" {
  description = "Whether the Products anomaly detection Logic App is enabled"
  type        = bool
  default     = true
}

# Scan Perf anomaly detection configuration
variable "scan_perf_anomaly_logic_app_name" {
  description = "Logic App name for scheduled Scan Perf anomaly detection"
  type        = string
  default     = "xtdb-bench-scan-perf-anomaly-schedule"
}

variable "scan_perf_anomaly_alert_enabled" {
  description = "Whether the Scan Perf anomaly detection Logic App is enabled"
  type        = bool
  default     = true
}

variable "scan_perf_anomaly_n_items" {
  description = "Scan Perf n-items count to scope anomaly detection to"
  type        = number
  default     = 10000000
}

variable "name" {
  description = "Prefix for all resource names."
  type        = string
  default     = "parcel-lake"
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "alert_email" {
  description = "Receives failure and budget alerts. AWS sends a confirmation email first."
  type        = string
  default     = ""
}

variable "monthly_budget_usd" {
  description = "Sends a warning at 80% of this amount. It does not stop spending."
  type        = number
  default     = 5
}

variable "enable_schedule" {
  description = "Run every day at 23:30 UTC. Off by default, so nothing runs unnoticed."
  type        = bool
  default     = false
}

variable "enable_redshift" {
  description = "Create Redshift Serverless and load it. This is the most expensive part."
  type        = bool
  default     = false
}

variable "redshift_daily_rpu_hours" {
  description = "Redshift stops running queries for the day after this much use."
  type        = number
  default     = 2
}

variable "force_destroy" {
  description = "Let terraform destroy delete the bucket with all its data. Only for demos."
  type        = bool
  default     = false
}

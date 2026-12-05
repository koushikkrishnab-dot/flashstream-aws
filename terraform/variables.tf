variable "aws_region" {
  description = "AWS deployment region"
  type        = string
  default     = "ap-south-1"
}

variable "project_name" {
  description = "Resource naming prefix"
  type        = string
  default     = "flashstream"
}

variable "admin_passcode" {
  description = "Custom passcode protecting dashboard chaos and reset buttons"
  type        = string
  sensitive   = true
}

variable "alert_email" {
  description = "Email address for real-time SNS stockout and error alerts"
  type        = string
  sensitive   = true
}

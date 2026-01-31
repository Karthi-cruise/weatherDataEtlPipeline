# MSK (Managed Kafka) for AURORA-WX
# Requires aws_msk_cluster; simplified for local Terraform validation

variable "kafka_broker_node_count" {
  default = 3
}

# Placeholder - full MSK config requires subnet IDs, security groups
# resource "aws_msk_cluster" "main" {
#   cluster_name           = "aurora-wx-${var.environment}"
#   kafka_version          = "3.5.1"
#   number_of_broker_nodes = var.kafka_broker_node_count
#   ...
# }

output "msk_bootstrap_brokers" {
  value     = "placeholder - configure MSK manually or via module"
  sensitive = true
}

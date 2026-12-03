resource "aws_cloudwatch_log_group" "orchestrator" {
  # The log group name is parameterized via local.log_group, which includes
  # var.environment. This avoids the "all environments log to the same group"
  # problem and makes filtering in the console trivial.
  name              = local.log_group
  retention_in_days = var.log_retention_days
  tags              = local.common_tags
}

resource "aws_cloudwatch_log_stream" "initial" {
  # count, not for_each, because there is either 0 or 1 stream.
  # Using count here is fine: a scalar toggle has no "middle element"
  # to shift, so the count-anti-pattern doesn't apply.
  count = var.enable_log_stream ? 1 : 0

  name           = "${var.environment}-initial"
  log_group_name = aws_cloudwatch_log_group.orchestrator.name
}

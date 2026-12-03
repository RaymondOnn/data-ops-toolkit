

resource "aws_secretsmanager_secret" "this" {
  # for_each over a map of objects handles BOTH scenarios you asked about:
  #
  # 1. Same secret names, different values across environments:
  #    The map has the same keys in local/dev/prod, but each environment's
  #    terraform.tfvars supplies different `value` strings.
  #
  # 2. Different numbers of secrets:
  #    local might pass 2 entries, dev might pass 3, prod might pass 1.
  #    The map length differs, so the number of resources differs.
  #
  # ⚠️  SAME for_each TRAP APPLIES HERE:
  # The secret NAME (each.key) is the resource identity. Renaming a secret
  # key in tfvars destroys the old secret and creates a new one. Choose
  # secret names that are stable contracts, not values you tweak casually.
  for_each = nonsensitive(toset(keys(var.secrets)))

  name        = each.key
  description = nonsensitive(var.secrets[each.key].description)
  tags        = local.common_tags
}

resource "aws_secretsmanager_secret_version" "this" {
  # The version resource shares the same for_each map, so each secret gets
  # exactly one initial version. No orphan versions, no manual indexing.
  for_each = nonsensitive(toset(keys(var.secrets)))

  secret_id     = aws_secretsmanager_secret.this[each.key].id
  secret_string = var.secrets[each.key].value
}

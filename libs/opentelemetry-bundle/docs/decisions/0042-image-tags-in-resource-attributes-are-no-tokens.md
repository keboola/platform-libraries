# 0042. Image tags in resource attributes are not searched for tokens

## Context

The `token` area (record [0035](0035-redaction-areas.md)) replaces a Manage-shaped token: digits, `-`, then 40 letters
or digits. A `pr-test` build is tagged `pr-test-<build number>-<40-character git SHA>`, which has that shape. The
`service.version` of every such build was exported as `pr-test-[redacted]`. Production tags,
`production-<sha>`, have no number before the SHA and were not affected.

## Decision

The token rule skips the resource attributes `service.version`, `deployment.environment*`, `k8s.*` and
`container.image.*`. Every other resource attribute, and every text of a span, keeps the rule. The token pattern does
not change.

## Why

- The pattern cannot tell a SHA from a token: tests of record 0027 require that `9-8-` followed by 40 lower case
  letters or 40 digits is a token, and a SHA is 40 lower case letters and digits.
- These attributes name the build and the place where it runs. The platform or the operator sets them, and no secret
  belongs there.
- The skip is by key, so a token in any other attribute, such as one that the service adds, is still replaced.

What is lost: a token written into one of these attributes is exported.

## Alternatives rejected

- **A narrower pattern:** it would stop masking real tokens that look like a SHA.
- **Skipping all of `deployment.*` and `service.*`:** `deployment.*` has no fixed meaning outside the keys of the
  semantic conventions, and the tests of the package use one of them for a secret.

## Date

2026-12-07

# 0042. Image tags in resource attributes are not searched for numbered tokens

## Context

The `token` area (record [0035](0035-redaction-areas.md)) replaces a Manage-shaped token: digits, `-`, then 40 letters
or digits. A `pr-test` build is tagged `pr-test-<build number>-<40-character git SHA>`, which has that shape. The
`service.version` of every such build was exported as `pr-test-[redacted]`. Production tags,
`production-<sha>`, have no number before the SHA and were not affected.

## Decision

For these resource keys, the token rule skips the **classic and Manage shapes** and keeps the prefixed shape
(`kbc_<type>_…`), which a tag never has:

- `service.version`
- `deployment.environment` and `deployment.environment.name`
- `container.image.name`, `container.image.tag`, `container.image.tags`, `container.image.id` and
  `container.image.repo_digests`
- `k8s.<resource>.name` and `k8s.<resource>.uid`, such as `k8s.pod.name` and `k8s.namespace.name`

The keys are matched whole. Every other resource attribute keeps both shapes: so do `service.namespace`, a key that
only starts like one of these, `k8s.<resource>.label.<key>` and `k8s.<resource>.annotation.<key>`, whose values an
operator writes freely, and every text of a span. The token pattern does not change.

## Why

- The pattern cannot tell a SHA from a token: tests of record 0027 require that `9-8-` followed by 40 lower case
  letters or 40 digits is a token, and a SHA is 40 lower case letters and digits.
- These keys name the build and the place where it runs. The platform or the operator sets them from pod labels and
  fields of the pod, and no secret belongs there. Labels and annotations are free text, so they are not on the list.
- The skip is by whole key and by shape, so a token in any other attribute, and a prefixed token anywhere, is still
  replaced.

What is lost: a classic or Manage token written into one of the listed keys is exported. The canary run shows it as a
known leak.

## Alternatives rejected

- **A narrower pattern:** it would stop masking real tokens that look like a SHA.
- **Skipping the whole of `service.*`, `deployment.*` or `k8s.*`:** `deployment.*` has no fixed meaning outside the
  keys of the semantic conventions, and the tests of the package use one of them for a secret. The labels and
  annotations of `k8s.*` are free text.
- **Skipping the keys for both shapes:** the prefixed shape cannot collide with a tag, so skipping it only widens the
  loss.

## Date

2026-12-07

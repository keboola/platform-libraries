# Job configuration schema changes

Read this before changing a configuration node in `libs/input-mapping/src/Configuration/` or
`libs/output-mapping/src/Configuration/`.

## Why

The job configuration trees (`ConfigurationDefinition` in keboola/job-queue-job-configuration, `Container` in
keboola/docker-bundle) embed these nodes and reject an unknown key
(`Unrecognized option "<key>" under "configuration.storage.output.tables.0"`). In the job pod, the service
container parses the job configuration with `Configuration::fromArray()` and passes `$configuration->toArray()`
to the input and output mapping components (`JobStepConfigsProvider::prepareInputMappingConfig()` and
`prepareOutputMappingConfig()`), which parse it again with their own library version. A schema default thus
puts the key into every configuration that has the parent node, and a component still on the old library
rejects all of them. The job pod images and the other services using these libraries are deployed separately,
so for a while they run different versions (2026-11-16: 82 failed jobs after output-mapping 27.13.0 gave
`import_method` a `defaultValue()`).

## Rules

- A new key gets no default in the schema. Apply the default where the value is read
  (`$config['key'] ?? 'auto'`).
- These add a missing key and so count as a default: `defaultValue()`, `addDefaultsIfNotSet()` (adds the node
  even when no child has a default), and a new `arrayNode()` with `prototype()` or `arrayPrototype()` (added as
  `[]`). `beforeNormalization()->ifNull()->then(...)` alone only rewrites a key that is present as `null`.
- If a schema default cannot be avoided, ship the key in two releases: first without the default, then add the
  default once every reader runs a version that knows the key.
- List the readers before the change, including those that get the nodes through the two job configuration
  trees:

  ```sh
  for lib in input-mapping output-mapping job-queue-job-configuration docker-bundle; do gh search code --owner keboola "keboola/$lib" --filename composer.json --limit 100 --json repository -q '.[].repository.nameWithOwner'; done | sort -u
  ```

- The rollout order and the job pod release steps are in the
  [mapping components release runbook](https://github.com/keboola/job-queue/blob/main/docs/runbooks/mapping-components-release.md)
  in keboola/job-queue.

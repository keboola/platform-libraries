# Changelog

## 0.7.0 (not released)

- A `CLIENT` span inside a `CLIENT` span is exported. `SERVER`, `PRODUCER` and `CONSUMER` spans inside a span of the
  same kind stay suppressed ([record 0051](docs/decisions/0051-nested-client-spans-are-exported.md)).

# Changelog

Notable changes, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## Unreleased

### Added

- AGPL-3.0-or-later license, code of conduct, changelog, and citation file.
- `make lint` and `make format`; CI checks code style.
- Ebed Meleck Makoso named as author, with the HISP RDC Engineering Team, in the citation file, the
  package metadata, and the README; the copyright line names the author.

### Fixed

- CI passes again: it lists the jobs of the example configuration, because runtime YAML files are
  no longer in the repository.
- Remove a stray command from the weekly climate guide, and instance identifiers from the
  documentation.

### Security

- Update `certifi` (PYSEC-2026-4320).

## 0.1.0

First public version: weekly climate import through Open Climate Service, Data Set transfer between
two DHIS2 instances, systemd units, and email notifications.

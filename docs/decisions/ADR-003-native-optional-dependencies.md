# ADR-003: Optional native dependency policy

**Status**: Accepted
**Date**: 2026-12-19

## Context

omniload supports macOS x86_64 and arm64, Linux x86_64 and aarch64 on glibc,
and Windows x64. The base distribution installs on all of them.
`omniload[full]` adds optional connector and feature dependencies, so users
expect one command to cover the batteries-included install.

One existing dependency in `full`, `ibm-db`, has a narrower platform floor:
since 3.3.0 its Linux x86_64 wheels need glibc 2.34. On older glibc Linux
x86_64, such as Ubuntu 20.04 (glibc 2.31), `omniload[full]` needs a compiler
and libxml2 to build `ibm-db` from source. It remains in `full` as a known
exception.

Native optional plugins can have narrower wheel coverage than the base
distribution. Apache Pulsar support for the mq-bridge source is one example:
`mq-bridge-py` has no Pulsar dependency, and `mq-bridge-pulsar` publishes wheels
only for macOS x86_64/arm64, Linux x86_64 with glibc 2.34 or newer, Linux
aarch64 with glibc 2.38 or newer, and Windows x64. It publishes no source
distribution. The base distribution still installs on older glibc Linux
releases, such as Ubuntu 20.04 x86_64 (glibc 2.31) and Ubuntu 22.04 arm64
(glibc 2.35).

PEP 508 environment markers expose the operating system, machine
architecture, Python version, and extra feature. They do not expose the glibc
version, so a marker cannot exclude only the Linux platforms that fall below a
native wheel's glibc floor.

## Decision

1. Base dependencies install on every platform the base distribution supports.
2. `omniload[full]` includes an optional dependency only when that dependency
   supports every base platform, or when standard PEP 508 environment markers
   exclude every platform it does not support. The existing `ibm-db`
   dependency stays in `full` as a known exception: on Linux x86_64, `full`
   needs glibc 2.34, or a compiler and libxml2.
3. When support depends on a condition that standard markers cannot express,
   such as a glibc floor, the dependency stays in its own extra and out of the
   base install and `full`. The `pulsar` extra follows this rule.
4. On a supported platform, users who want all optional dependencies combine
   extras: `pip install 'omniload[full,pulsar]'`. Deployment images with a
   known base platform may install that combination directly.
5. On an unsupported platform, package resolution fails with "no matching
   distribution" and does not attempt a source build. An ingest that needs a
   missing plugin fails before connecting and names the extra to install.
6. Revisit when upstream publishes coverage matching the base platforms, or
   when standard environment markers can express the platform constraint. Then
   the dependency can join `full` under rule 2.

## Alternatives considered

- **Include Pulsar in `full` without markers**: rejected because
  `pip install 'omniload[full]'` would fail to resolve on supported older glibc
  Linux releases. The separate extra keeps `full` installable across supported
  platforms while Pulsar remains available on its supported platforms.
- **Include Pulsar in `full` with platform markers**: rejected because markers
  can identify macOS, Linux, Windows, and the machine architecture, but cannot
  distinguish glibc versions. Including Linux breaks older glibc releases;
  excluding Linux removes Pulsar from a primary platform, including the
  container image. Including Pulsar only on macOS and Windows x64 would make
  `full` contain different connectors per operating system.
- **Move Pulsar into the base install**: rejected because it causes the same
  resolution failures and forces the native plugin on users who do not use
  Pulsar.
- **Add a second catch-all extra**: rejected because `omniload[full,pulsar]`
  already composes the existing extras without another extra name to document
  and maintain.
- **Change the upstream distribution or copy the native client into the
  repository**: the upstream wheel coverage is outside this repository's
  control. Maintainers can ask upstream for broader wheels or a source
  distribution, and this policy admits the dependency into `full` once its
  coverage matches. Copying the native client adds maintenance and security
  updates to omniload.
- **Drop Pulsar support**: rejected because the source works on supported
  platforms, and the separate extra already gives install-time and runtime
  failures that name the missing plugin.

## Consequences

- `omniload[full]` remains a single install command across supported platforms;
  on Linux x86_64, `full` needs glibc 2.34, or a compiler and libxml2, for
  `ibm-db`.
- Pulsar requires `omniload[pulsar]`, or `omniload[full,pulsar]` together with
  the other extras, on supported platforms.
- The OCI image installs `omniload[full,pulsar]`, because its Debian 13 base
  provides glibc 2.41 on both linux/amd64 and linux/arm64 and covers the
  Pulsar wheels.
- The same rule applies to future native optional plugins. Each dedicated
  extra documents its installation command and platform limitations, and its
  runtime check names the extra when the plugin is missing.

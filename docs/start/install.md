(installation)=

# Installation

omniload requires Python 3.10 or newer. The base installation includes the
connectors and drivers that most pipelines use.

## Run on demand with uv

[uv] can run omniload without a permanent install:

```shell
uvx omniload --help
```

To install `uv` itself:

```shell
pip install uv
```

## Install globally

Install omniload as a tool with `uv`:

```shell
uv tool install omniload
```

Or install it into the active Python environment:

```shell
uv pip install omniload
```

Using vanilla `pip` works too, but dependency resolution is an order of
magnitude slower:

```shell
pip install omniload
```

## Optional extras

Some connectors and features have dependencies that are not part of the base
install. Install the matching extra when you need one, for example:

```shell
pip install 'omniload[notify]'
```

The {ref}`feature pages <features>` and each {ref}`connector page <connectors>`
name the extra they need. `omniload[full]` includes the common optional
connectors, features, and drivers in one install. On Linux x86_64,
`omniload[full]` needs glibc 2.34, or a compiler and libxml2, for `ibm-db`.

Some native plugins publish wheels for fewer platforms than the base
distribution, and standard environment markers cannot describe every platform
constraint. Those plugins use a separate extra, such as `omniload[pulsar]` for
Apache Pulsar. On a supported platform, combine extras to install everything:

```shell
pip install 'omniload[full,pulsar]'
```

See {ref}`Apache Pulsar → Installation <pulsar-installation>` and the
[optional dependency policy](../decisions/ADR-003-native-optional-dependencies.md).

## Container image

For a container environment, use the published OCI image. See
{ref}`Deployment <deploy>` for running omniload in a container or on a managed
runtime.

[uv]: https://docs.astral.sh/uv/

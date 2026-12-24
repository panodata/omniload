(development-containers)=

# Development containers

The repository includes a [Development Containers] configuration in
`.devcontainer/`. VS Code, JetBrains IDEs, GitHub Codespaces, and the
[Dev Container CLI] read this configuration and open a checkout with the
Python environment, system libraries, and test services ready.

## What the container provides

The image builds on `mcr.microsoft.com/devcontainers/python:3.14` (Debian 13)
and adds:

- `uv` and a virtual environment at `/home/vscode/omniload-venv`, backed by a
  container volume and installed with `omniload[full,develop,test]` by the
  post-create command.
- Native build tools and `libpq-dev` for dependencies built from source.
- unixODBC with the PostgreSQL and Microsoft SQL Server ODBC drivers.
- `tursodb` v0.8.3 for the remote Turso tests, exposed as
  `OMNILOAD_TEST_TURSODB`.
- Docker-in-Docker for integration tests that start containers with
  `testcontainers`.

The container sets `TZ=Europe/Berlin`, matching the test workflows.

## Open the container

In VS Code, install the [Dev Containers extension] and run
**Reopen in Container** from the Dev Containers menu. JetBrains IDEs with
Development Containers support open the checkout through their Dev Containers
integration.
GitHub Codespaces and other supporting tools use the same
`.devcontainer/devcontainer.json`.

Open a regular clone, not a Git worktree. A worktree stores `.git` as a file
that points outside the mounted workspace, so package version resolution fails
during post-create.

From a shell, use the [Dev Container CLI]:

```shell
npm install --global @devcontainers/cli
devcontainer up --workspace-folder .
devcontainer exec --workspace-folder . omniload version
```

The container puts `/home/vscode/omniload-venv/bin` on `PATH`, so `omniload`,
`pytest`, and `poe` resolve inside the container. `UV_NO_SYNC=1` makes `poe`
reuse this environment instead of syncing it on every task.

## Run checks

Run the same tasks as on a workstation:

```shell
poe lint
poe test-fast
poe test
```

The VS Code test panel runs the Docker-free lane (`not integration`) so test
discovery does not start databases. `poe test` runs the integration suite
against Docker-in-Docker and pulls the database images on first use. To
refresh the virtual environment after a dependency change, rebuild the
container or run:

```shell
uv pip install --upgrade --editable='.[full,develop,test]'
```

## Continuous integration

`.github/workflows/devcontainer.yml` builds the container on pull requests that
change the configuration, the package, or the tests, and on a daily schedule.
It runs `omniload version`, starts a Docker container, and runs `poe lint` and
`poe test-fast` inside the container. The workflow uses
[devcontainers/ci], so CI and local editors exercise the same configuration.

## Distribution

Supporting tools discover `.devcontainer/devcontainer.json` directly from the
repository, so using the configuration needs no registry or marketplace entry.
To publish a reusable template for other repositories, the Development
Containers specification packages templates as OCI artifacts in a container
registry, which [Dev Container Templates] and community collections such as
[Awesome Dev Containers] index.

[Awesome Dev Containers]: https://github.com/manekinekko/awesome-devcontainers
[Dev Container CLI]: https://github.com/devcontainers/cli
[Dev Container Templates]: https://containers.dev/templates
[Dev Containers extension]: https://marketplace.visualstudio.com/items?itemName=ms-vscode-remote.remote-containers
[Development Containers]: https://containers.dev/
[devcontainers/ci]: https://github.com/devcontainers/ci

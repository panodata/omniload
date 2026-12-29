"""Container and service for the goccy BigQuery emulator."""

import os
import socket
from typing import Any

from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import HttpWaitStrategy

from tests.util.container.model import DockerService


def _free_port() -> int:
    """Return an available TCP port on the host."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class BigQueryEmulatorContainer(DockerContainer):
    """Run the BigQuery emulator with its REST port bound to the same host port.

    The emulator advertises resumable upload URLs using its own HTTP port and
    ``0.0.0.0`` host. Binding the same port on the host keeps those URLs reachable
    without rewriting responses in the client.
    """

    def __init__(self, image: str, *, project: str = "test", **kwargs) -> None:
        """Initialize the container with a host-visible REST port and readiness probe."""
        super().__init__(image=image, **kwargs)
        self.service_port = _free_port()
        self.project = project
        # Docker's SDK accepts (host_ip, host_port) here; testcontainers types only int.
        self.ports[f"{self.service_port}/tcp"] = (  # ty: ignore[invalid-assignment]
            "127.0.0.1",
            self.service_port,
        )
        self.with_command([f"--project={project}", f"--port={self.service_port}"])
        self.waiting_for(
            HttpWaitStrategy(
                self.service_port,
                f"/bigquery/v2/projects/{project}/datasets",
            ).for_status_code(200)
        )

    def get_endpoint_url(self) -> str:
        """Return the local REST endpoint for the emulator."""
        return f"http://127.0.0.1:{self.service_port}"


def _bigquery_endpoint(container: Any) -> str:
    """Return the REST endpoint for the running emulator container."""
    return container.get_endpoint_url()


class BigQueryEmulatorService(DockerService):
    """Expose the emulator as a BigQuery URI and configure the client env var."""

    def __init__(self, image: str) -> None:
        """Register the BigQuery emulator service under the ``bigquery`` id."""
        super().__init__(
            "bigquery",
            lambda: BigQueryEmulatorContainer(image),
            connection_getter=_bigquery_endpoint,
        )

    def start(self) -> str:
        """Start the emulator, set ``BIGQUERY_EMULATOR_HOST``, and return a BigQuery URI."""
        endpoint = super().start()
        os.environ["BIGQUERY_EMULATOR_HOST"] = endpoint
        from omniload.util.bigquery import ensure_emulator_compatibility

        ensure_emulator_compatibility()
        return "bigquery://test"

    def endpoint(self) -> str:
        """Return the running emulator's REST endpoint without changing its environment."""
        return super().start()

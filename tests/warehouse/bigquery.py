"""Container for the goccy BigQuery emulator."""

import socket

from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import HttpWaitStrategy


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
        super().__init__(image=image, **kwargs)
        self.service_port = _free_port()
        self.project = project
        self.with_bind_ports(self.service_port, self.service_port)
        self.with_command([f"--project={project}", f"--port={self.service_port}"])
        self.waiting_for(
            HttpWaitStrategy(
                self.service_port,
                f"/bigquery/v2/projects/{project}/datasets",
            ).for_status_code(200)
        )

    def get_endpoint_url(self) -> str:
        """Return the REST endpoint the emulator advertises to upload clients."""
        return f"http://0.0.0.0:{self.service_port}"

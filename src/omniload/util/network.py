"""Network addressing helpers shared by URI-based connectors."""

from __future__ import annotations


def host_for_url(host: str) -> str:
    """Render a host for a URI authority, bracketing IPv6 literals.

    ``urlparse`` strips the brackets around an IPv6 literal from ``hostname``,
    so rebuilding a URL from that host needs them added back. Hosts that
    already carry brackets are returned unchanged.
    """
    if ":" in host and not host.startswith("["):
        return f"[{host}]"
    return host

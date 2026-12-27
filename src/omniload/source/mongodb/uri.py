"""Read the TLS options of a MongoDB URI."""

import re
from urllib.parse import unquote_plus

from omniload.error import ValidationError
from omniload.util.uri import boolean_value, unknown_value

# `ssl` is the older name of `tls`.
_SWITCHES = ("tls", "ssl")
# These relax the certificate check with `true`, and turn TLS on with `false`.
_CHECKS = (
    "tlsInsecure",
    "tlsAllowInvalidCertificates",
    "tlsAllowInvalidHostnames",
    "tlsDisableOCSPEndpointCheck",
)
_TLS_OPTIONS = {name.lower(): name for name in _SWITCHES + _CHECKS}
# `tls` or `ssl` somewhere after a separator, where the name of the database belongs.
_SWITCH_IN_PATH = re.compile(
    r"[&;#,](?:.*[^a-z0-9])?(tls|ssl)[^a-z0-9=]*=", re.IGNORECASE | re.DOTALL
)


def readable_tls_options(uri: str, *, side: str) -> str:
    """Return a MongoDB ``uri`` whose TLS options pymongo does not drop.

    pymongo reads only ``true`` and ``false`` in lower case. It drops an option with
    any other value, with a warning, and can then connect without TLS. So write
    ``tls`` and ``ssl`` the way it reads them, and refuse what is not clear. The rest
    of the URI stays as it is, character by character.

    ``side`` is ``source`` or ``destination``, for the message.
    """
    # Split like pymongo does. `urlsplit` would hide what comes after a `#`.
    head, mark, query = uri.partition("?")
    # With `&` in place of the `?`, pymongo takes the options as the database's name.
    path = head.partition("://")[2].partition("/")[2]
    if misplaced := _SWITCH_IN_PATH.search(path):
        raise ValidationError(
            f"The {side} URI gives '{misplaced[1].lower()}' before the '?' that starts "
            "the options."
        )

    # Without `&` and `;`, whitespace separates the options.
    separator = "&" if "&" in query else ";" if ";" in query else r"\s+"
    # Options at the even positions, and the separators between them, kept as given.
    parts = re.split(f"({separator})", query)
    seen = set()
    for index in range(0, len(parts), 2):
        option = parts[index]
        key, _, value = option.partition("=")
        # Find the name also next to other characters, as in `??tls=true`, `/tls=true` or
        # `w tls=true`, and refuse it below.
        words = re.findall("[a-z]+", unquote_plus(key).lower())
        name = _TLS_OPTIONS.get(words[-1]) if words else None
        if name is None:
            continue
        if name in seen:
            raise ValidationError(f"The {side} URI gives '{name}' more than once.")
        seen.add(name)
        if key.lower() != name.lower():
            raise ValidationError(
                f"The {side} URI must write '{name}' without spaces, escapes, "
                "or other characters next to it."
            )

        decoded = unquote_plus(value)
        if name in _CHECKS:
            if decoded not in ("true", "false"):
                raise unknown_value(uri, name, decoded, ("true", "false"), side=side)
            continue
        enabled = boolean_value(uri, name, decoded, side=side)
        if not enabled and decoded != "false" and uri.startswith("mongodb+srv://"):
            # pymongo drops these too, but here TLS is on without the option.
            raise ValidationError(
                f"The {side} URI must write '{name}=false' to turn off the TLS that "
                "mongodb+srv:// uses by default."
            )
        parts[index] = option[: len(option) - len(value)] + (
            "true" if enabled else "false"
        )
    return head + mark + "".join(parts)

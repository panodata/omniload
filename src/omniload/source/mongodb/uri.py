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
# These turn TLS on too. Their values are for pymongo to read.
_FILES = (
    "tlsCAFile",
    "tlsCertificateKeyFile",
    "tlsCertificateKeyFilePassword",
    "tlsCRLFile",
)
_TLS_OPTIONS: dict[str, str] = {
    name.lower(): name for name in _SWITCHES + _CHECKS + _FILES
}
_IN_DATABASE_NAME = re.compile(
    rf"(?<![a-z])({'|'.join(_TLS_OPTIONS)})[^a-z=]*=", re.IGNORECASE | re.ASCII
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
    # Without `&` and `;`, whitespace separates the options.
    separator = "&" if "&" in query else ";" if ";" in query else r"\s+"
    # Options at the even positions, and the separators between them, kept as given.
    parts = re.split(f"({separator})", query)
    seen = set()
    for index in range(0, len(parts), 2):
        option = parts[index]
        key, _, value = option.partition("=")
        # Find the name also next to other characters, as in `??tls=true`, `/tls=true`,
        # `w tls=true` or `tls%26w=true`, and refuse it below.
        words = re.findall("[a-z]+", unquote_plus(key).lower())
        name = next(
            (_TLS_OPTIONS[word] for word in words if word in _TLS_OPTIONS), None
        )
        if name is None:
            continue
        if key.lower() != name.lower():
            raise ValidationError(
                f"The {side} URI must write '{name}' without spaces, escapes, "
                "or other characters next to it."
            )
        if name in _FILES:
            continue
        if name in seen:
            raise ValidationError(f"The {side} URI gives '{name}' more than once.")
        seen.add(name)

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

    # Without the `?`, or with `&` in its place, pymongo takes the options as the name of
    # the database, and decodes it.
    database = unquote_plus(head.partition("://")[2].partition("/")[2])
    misplaced = _IN_DATABASE_NAME.search(database)
    if misplaced and seen.isdisjoint(_SWITCHES):
        name = _TLS_OPTIONS[misplaced[1].lower()]
        raise ValidationError(
            f"The {side} URI gives '{name}' before the '?' that starts the options."
        )
    return head + mark + "".join(parts)

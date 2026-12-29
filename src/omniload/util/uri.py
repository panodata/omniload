"""Read options from the query string of a connector URI."""

from urllib.parse import parse_qsl, urlsplit

from omniload.error import ValidationError

TRUE_VALUES = ("true", "1", "yes")
FALSE_VALUES = ("false", "0", "no")


def boolean_option(
    uri: str, name: str, *, default: bool, side: str, on_off: bool = False
) -> bool:
    """Return the yes-or-no option ``name`` of a connector ``uri``.

    Without the option, return ``default``. For options that turn TLS on or off:
    reading an unknown value as either one could connect without TLS, so a blank or
    unknown value, a repeated option, and a name in another case or with spaces are
    all refused.

    ``side`` is ``source`` or ``destination``, for the message, which must not show
    any part of a password. ``on_off`` accepts the values ``on`` and ``off`` as well.
    """
    given = [
        (key, value)
        for key, value in parse_qsl(urlsplit(uri).query, keep_blank_values=True)
        if key.strip().lower() == name
    ]
    if not given:
        return default

    if len(given) > 1:
        accepted = ", ".join(_accepted_values(on_off))
        raise ValidationError(
            f"The {side} URI gives '{name}' more than once. "
            f"Give it once, as one of {accepted}."
        )
    key, value = given[0]
    if key != name:
        raise ValidationError(
            f"The {side} URI must write '{name}' in lower case and without spaces."
        )
    return boolean_value(uri, name, value, side=side, on_off=on_off)


def boolean_value(
    uri: str, name: str, value: str, *, side: str, on_off: bool = False
) -> bool:
    """Read ``value``, which ``uri`` gives for its yes-or-no option ``name``.

    Refuse a blank or unknown value. See ``boolean_option`` for ``side`` and ``on_off``.
    """
    lowered = value.lower()
    if lowered in TRUE_VALUES or (on_off and lowered == "on"):
        return True
    if lowered in FALSE_VALUES or (on_off and lowered == "off"):
        return False
    raise unknown_value(uri, name, value, _accepted_values(on_off), side=side)


def unknown_value(
    uri: str, name: str, value: str, accepted: tuple[str, ...], *, side: str
) -> ValidationError:
    """Return the error for a ``value`` that is not ``accepted``."""
    choices = ", ".join(accepted)
    if "@" in uri.partition("?")[2] or "=" in value:
        # A `?` that is not escaped in a password starts the query early, so the value
        # can be the rest of the password. After a wrong separator, as in
        # `ssl=true;password=...`, the value holds the next option.
        return ValidationError(f"The {side} URI's '{name}' is not one of {choices}.")
    return ValidationError(
        f"The {side} URI's '{name}' is {value!r}, which is not one of {choices}."
    )


def _accepted_values(on_off: bool) -> tuple[str, ...]:
    if on_off:
        return (*TRUE_VALUES, "on", *FALSE_VALUES, "off")
    return TRUE_VALUES + FALSE_VALUES

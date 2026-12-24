"""Read options from the query string of a connector URI."""

from urllib.parse import parse_qsl

from omniload.error import ValidationError

TRUE_VALUES = ("true", "1", "yes")
FALSE_VALUES = ("false", "0", "no")


def boolean_option(query: str, name: str, *, default: bool, side: str) -> bool:
    """Return the yes-or-no option ``name`` of a URI's ``query``.

    Without the option, return ``default``. For options that turn TLS on or off:
    reading an unknown value as either one could connect without TLS, so a blank or
    unknown value, a repeated option, and a name in another case are all refused.

    ``side`` is ``source`` or ``destination``, for the message. The message never
    holds the rest of the URI, which may carry a password.
    """
    given = [
        (key, value)
        for key, value in parse_qsl(query, keep_blank_values=True)
        if key.lower() == name
    ]
    if not given:
        return default

    accepted = ", ".join(TRUE_VALUES + FALSE_VALUES)
    if len(given) > 1:
        raise ValidationError(
            f"The {side} URI gives '{name}' more than once. "
            f"Give it once, as one of {accepted}."
        )
    key, value = given[0]
    if key != name:
        raise ValidationError(
            f"The {side} URI's {key!r} must be written '{name}', in lower case."
        )
    if value.lower() in TRUE_VALUES:
        return True
    if value.lower() in FALSE_VALUES:
        return False
    raise ValidationError(
        f"The {side} URI's '{name}' is {value!r}, which is not one of {accepted}."
    )

"""Read options from the query string of a connector URI."""

from urllib.parse import parse_qsl, urlsplit

from omniload.error import ValidationError

TRUE_VALUES = ("true", "1", "yes")
FALSE_VALUES = ("false", "0", "no")


def boolean_option(uri: str, name: str, *, default: bool, side: str) -> bool:
    """Return the yes-or-no option ``name`` of a connector ``uri``.

    Without the option, return ``default``. For options that turn TLS on or off:
    reading an unknown value as either one could connect without TLS, so a blank or
    unknown value, a repeated option, and a name in another case or with spaces are
    all refused.

    ``side`` is ``source`` or ``destination``, for the message, which must not show
    any part of a password.
    """
    given = [
        (key, value)
        for key, value in parse_qsl(urlsplit(uri).query, keep_blank_values=True)
        if key.strip().lower() == name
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
            f"The {side} URI must write '{name}' in lower case and without spaces."
        )
    if value.lower() in TRUE_VALUES:
        return True
    if value.lower() in FALSE_VALUES:
        return False
    if "@" in uri.partition("?")[2]:
        # A `?` that is not escaped in a password starts the query early, so the value
        # can be the rest of the password.
        raise ValidationError(f"The {side} URI's '{name}' is not one of {accepted}.")
    raise ValidationError(
        f"The {side} URI's '{name}' is {value!r}, which is not one of {accepted}."
    )

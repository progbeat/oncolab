"""Validate environment assignments and expand variable references.

This module interprets the assignments; the launcher and VM runner choose
which environment to provide and when to apply the result.
"""

import os
import re

from .config import ConfigError


def _validate(name, value, where):
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ConfigError(f"{where} requires a valid variable name")
    if not isinstance(value, str):
        raise ConfigError(f"{where} values must be strings")
    if "\0" in value:
        raise ConfigError(f"{where} values cannot contain NUL bytes")


def parse_env(assignments):
    """Parse literal values and explicitly forwarded local variables."""
    environment = {}
    for assignment in assignments:
        name, separator, value = assignment.partition("=")
        _validate(name, value, "--env")
        environment[name] = value if separator else os.environ.get(name)
    return environment


def parse_config_env(value, where="env"):
    """Validate an [env] table before it is sent to the VM."""
    if not isinstance(value, dict):
        raise ConfigError(f"{where} must be a table")
    for name, entry in value.items():
        _validate(name, entry, where)
    return dict(value)



def expand_profile_env(profile, inherited, table="env"):
    """Resolve simple references once against the VM environment, not the host."""
    import re

    pattern = re.compile(r"(\$?)\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
    expanded = {}
    for name, value in profile.items():
        def replace(match):
            escaped, reference = match.groups()
            if escaped:
                return match[0][1:]
            if reference not in inherited or (name == "PATH" and not inherited[reference]):
                raise RuntimeError(f"[{table}].{name} requires a value for ${{{reference}}} on the VM.")
            return inherited[reference]

        expanded[name] = pattern.sub(replace, value)
    return expanded

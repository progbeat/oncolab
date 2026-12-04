"""Turn config files, profiles, and CLI overrides into a static launch plan.

Schema, normalization, and structural setup selection belong here. Env
syntax and expansion belong to env.py, runtime readiness to remote.py.
Do not allocate a VM, start SSH, or execute setup here.
"""

import asyncio
import graphlib
import json
import os
import re
import tomllib
from fnmatch import fnmatchcase
from pathlib import Path, PurePosixPath
from shutil import which

from .processes import command_result
from .standard import STANDARD_SETUP


class ConfigError(ValueError):
    pass


def table(value, allowed, where):
    if not isinstance(value, dict):
        raise ConfigError(f"{where} must be a table")
    if extra := value.keys() - set(allowed):
        raise ConfigError(f"{where}: unknown key {min(extra)!r}")
    return value


def string(value, where):
    if not isinstance(value, str) or not value or "\0" in value:
        raise ConfigError(f"{where} must be a nonempty string")
    return value


def strings(value, where):
    if not isinstance(value, list):
        raise ConfigError(f"{where} must be an array")
    return [string(item, where) for item in value]


def boolean(value, where):
    if type(value) is not bool:
        raise ConfigError(f"{where} must be true or false")
    return value


def local_path(value, base, where):
    try:
        return base / Path(string(value, where)).expanduser()
    except RuntimeError:
        raise ConfigError(f"{where}: could not expand home directory") from None


def argv(value, where):
    if isinstance(value, str):
        return ["bash", "-eo", "pipefail", "-c", string(value, where)]
    if not isinstance(value, list):
        raise ConfigError(f"{where} must be an array")
    if not value:
        raise ConfigError(f"{where} cannot be empty")
    string(value[0], where)
    if any(not isinstance(arg, str) or "\0" in arg for arg in value[1:]):
        raise ConfigError(f"{where} arguments must be strings without NUL bytes")
    return value


def ports(values):
    result = {}
    for value in strings(values, "ports"):
        if not re.fullmatch(r"[0-9]{1,5}:[0-9]{1,5}", value):
            raise ConfigError("ports and --publish require LOCAL_PORT:REMOTE_PORT")
        local, remote = map(int, value.split(":"))
        if not (1 <= local <= 65535 and 1 <= remote <= 65535):
            raise ConfigError("Port numbers must be between 1 and 65535")
        if local in result and result[local] != remote:
            raise ConfigError(f"Conflicting remote ports for local port {local}")
        result[local] = remote
    return list(result.items())


def mount_option(value):
    options = {}
    for option in value.split(","):
        key, sep, val = option.partition("=")
        if key in options or (not sep and key != "readonly"):
            raise ConfigError("--mount requires source=REMOTE:PATH,target=PATH[,readonly]")
        if key == "readonly":
            if sep and val not in ("true", "false"):
                raise ConfigError("--mount readonly must be true or false")
            options[key] = not sep or val == "true"
        else:
            options[key] = val
    return options


def task_copies(value, base, where):
    entries = value if isinstance(value, list) else [value]
    if not entries:
        raise ConfigError(f"{where} cannot be empty")
    copies = []
    for entry in entries:
        mode = None
        if isinstance(entry, str):
            local, sep, remote = string(entry, where).partition(":")
            if sep:
                from .copy import literal_exists
                whole = local_path(entry, base, where)
                if literal_exists(str(whole)):
                    raise ConfigError(f"{where}: use a table for literal paths containing ':'")
            else:
                remote = None
        else:
            table(entry, ("source", "target", "chmod"), where)
            local = entry.get("source")
            remote = entry["target"] if "target" in entry else None
            if "chmod" in entry:
                mode = entry["chmod"]
                if type(mode) is not int or not 0 <= mode <= 0o777:
                    raise ConfigError(f"{where}.chmod must be an integer between 0o000 and 0o777")
        if remote is not None:
            remote = string(remote, f"{where}.target")
        if remote == "-" and mode is not None:
            raise ConfigError(f"{where}: chmod does not apply to stdin")
        copies.append((str(local_path(local, base, f"{where}.source")), remote, mode))
    if sum(remote == "-" for _, remote, _ in copies) > 1:
        raise ConfigError(f"{where}: only one source may stream into stdin")
    return copies


def directory_span(path):
    """Filesystem identity of a directory and its ancestors, including aliases."""
    def identity(entry):
        st = entry.stat()
        return st.st_dev, st.st_ino

    return identity(path), {identity(parent) for parent in path.parents}


def directories_overlap(left, right):
    left_id, left_ancestors = left
    right_id, right_ancestors = right
    return left_id == right_id or left_id in right_ancestors or right_id in left_ancestors


def launch_settings(root, profile):
    from .env import parse_config_env

    base = table(root.get("launch", {}), ("needs", "env", "entrypoint"), "launch")
    if "entrypoint" in base and "entrypoint" in root:
        raise ConfigError("Use either top-level entrypoint or launch.entrypoint, not both")
    profiles = root.get("profiles", {})
    if not isinstance(profiles, dict):
        raise ConfigError("profiles must be a table")
    if profile is not None and profile not in profiles:
        raise ConfigError(f"Unknown profile {profile!r}")
    where = f"profiles.{profile}"
    overlay = profiles[profile] if profile is not None else {}
    if isinstance(overlay, dict) and "command" in overlay:
        raise ConfigError(f"Profile {profile!r}: rename the command table to launch")
    table(overlay, ("workdir", "ports", "env", "launch"), where)
    overrides = table(overlay.get("launch", {}), ("needs", "env", "entrypoint"), where + ".launch")

    def merged_env(base, override, name):
        return (parse_config_env(base.get("env", {}), name)
                | parse_config_env(override.get("env", {}), where + "." + name))

    command = base | overrides
    command["env"] = (parse_config_env(base.get("env", {}), "launch.env")
                      | parse_config_env(overrides.get("env", {}), where + ".launch.env"))
    command.setdefault("entrypoint", root.get("entrypoint", []))
    return (
        root | overlay, command, merged_env(root, overlay, "env"),
    )


def selected_setup(entries, command, cli_needs, cli_volume_names):
    graph = {}
    for name, entry in entries.items():
        if not re.fullmatch(r"[A-Za-z0-9_-]+", name):
            raise ConfigError(f"Invalid setup step name: {name!r}")
        where = f"setup.{name}"
        table(entry, ("run", "description", "needs", "start", "ready",
                      "teardown", "copy", "mount", "volume", "skip_if"), where)
        graph[name] = strings(entry.get("needs", []), f"{where}.needs")
    graph.update((name, []) for name in (*cli_volume_names, *STANDARD_SETUP))
    roots = strings(command["needs"], "launch.needs") if "needs" in command else list(entries)
    for name in roots:
        if name not in entries and name not in STANDARD_SETUP:
            raise ConfigError(f"launch.needs: unknown setup step {name!r}")
    for group in cli_needs:
        for selector in group.split(","):
            selector = selector.strip()
            matches = ([selector] if selector in STANDARD_SETUP else
                       [name for name in entries if fnmatchcase(name, selector)])
            if not matches:
                raise ConfigError(f"--needs: no setup steps match {selector!r}")
            roots.extend(matches)
    selected = set()
    roots = list(dict.fromkeys([*roots, *cli_volume_names]))
    pending = roots[:]
    while pending:
        name = pending.pop()
        if name not in selected:
            selected.add(name)
            for dependency in graph[name]:
                if dependency not in graph:
                    raise ConfigError(f"setup.{name}: unknown dependency {dependency!r}")
                pending.append(dependency)
    graph = {name: needs for name, needs in graph.items() if name in selected}
    try:
        return {name: graph[name] for name in graphlib.TopologicalSorter(graph).static_order()}
    except graphlib.CycleError as exc:
        raise ConfigError("Setup dependencies contain a cycle") from exc


def parse_plan(path, *, cli_mounts=(), cli_ports=(), cli_volumes=(), profile=None, cli_needs=()):
    if path is None:
        path = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config") / "oncolab/config.toml"
        if not path.exists():
            path = None
    if path is None:
        root, base = {}, Path.cwd()
    else:
        path = local_path(str(path), Path(), "--config")
        with path.open("rb") as file:
            root = tomllib.load(file)
        base = path.absolute().parent
    if "copy" in root:
        raise ConfigError("Top-level copy is not supported; use copy in a named [setup.<name>] task")
    if "mounts" in root:
        raise ConfigError("Legacy [mounts.*] entries must be migrated to [setup.<name>].mount. "
                          "Select a dedicated [rclone].config: oncolab transfers the whole file.")
    if "command" in root:
        raise ConfigError("Rename [command] to [launch]")
    table(root, ("rclone", "setup", "entrypoint", "ssh", "workdir", "env", "ports", "launch", "profiles"), str(path))
    root, command, env = launch_settings(root, profile)
    workdir = PurePosixPath(string(root.get("workdir", "/content"), "workdir"))
    if workdir.anchor != "/" or ".." in workdir.parts:
        raise ConfigError("workdir must be an absolute VM path without '..'")
    rclone = table(root.get("rclone", {}), ("config",), "rclone")
    forwards = ports([*strings(root.get("ports", []), "ports"), *cli_ports])
    ssh = table(root.get("ssh", {}), ("known_hosts",), "ssh")
    known_hosts = local_path(ssh["known_hosts"], base, "ssh.known_hosts") if "known_hosts" in ssh else None
    if known_hosts is not None and not known_hosts.is_file():
        raise ConfigError(f"Known hosts file not found: {known_hosts}")

    mounts, targets, env_names, volumes, identities = {}, [], set(), {}, {}

    def mount_target(value, where):
        target = PurePosixPath(string(value, where + ".target"))
        if not target.is_absolute():
            target = workdir / target
        if (target.anchor != "/" or ".." in target.parts
                or not any(target.is_relative_to(p) and target != PurePosixPath(p)
                           for p in ("/content", "/mnt", "/home", "/root"))):
            raise ConfigError(f"{where}.target must be beneath /content, /mnt, /home or /root")
        return target

    def add_volume(name, entry, where, source_base):
        table(entry, ("source", "target", "readonly"), where)
        source = local_path(entry.get("source"), source_base, where + ".source").resolve()
        if not source.is_dir():
            raise ConfigError(f"{where}.source must be an existing local directory: {source}")
        target = mount_target(entry.get("target"), where)
        if any(target.is_relative_to(p) or p.is_relative_to(target) for p in targets):
            raise ConfigError(f"{where}.target overlaps another mount")
        read_only = boolean(entry.get("readonly", False), where + ".readonly")
        span = identities[name] = directory_span(source)
        for other, other_span in identities.items():
            if other != name and not (read_only and volumes[other]["read_only"]) and directories_overlap(span, other_span):
                raise ConfigError(f"{where}.source overlaps another local volume with write access")
        targets.append(target)
        volumes[name] = {"source": str(source), "target": str(target), "read_only": read_only}

    def add_mount(name, entry, where, *, alternate=False):
        if not re.fullmatch(r"[A-Za-z0-9_-]+", name):
            raise ConfigError(f"Invalid mount name: {name!r}")
        key = f"mounts.{name}"
        table(entry, ("source", "target", "readonly"), where)
        source = string(entry.get("source"), where + ".source")
        remote, separator, _ = source.partition(":")
        if not separator or not re.fullmatch(r"[\w.+@][\w.+@ -]*(?<! )", remote):
            raise ConfigError(f"{where}.source must be REMOTE:PATH")
        target = mount_target(entry.get("target"), where)
        mount = {"source": source, "target": str(target),
                 "read_only": boolean(entry.get("readonly", False), f"{where}.readonly")}
        if alternate:
            for previous, old in mounts.items():
                if old == mount:
                    return previous
        mount_env = name.upper().replace("-", "_")
        if mount_env in env_names:
            raise ConfigError(f"Mount {name!r} conflicts with another mount's environment variable")
        env_names.add(mount_env)
        if any(target.is_relative_to(p) or p.is_relative_to(target) for p in targets):
            raise ConfigError(f"{where}.target overlaps another mount")
        targets.append(target)
        mounts[key] = mount
        return key

    setup = {}
    entries = root.get("setup", {})
    if not isinstance(entries, dict):
        raise ConfigError("setup must be a table")
    volume_specs = {}
    for index, spec in enumerate(cli_volumes, 1):
        fields = spec.split(":")
        if len(fields) not in (2, 3) or (len(fields) == 3 and fields[2] not in ("ro", "rw")):
            raise ConfigError("--volume must be LOCAL:TARGET[:ro|rw]")
        name = f"local-volume-{index}"
        while name in entries:
            name += "-local"
        volume_specs[name] = {"source": fields[0], "target": fields[1], "readonly": fields[2:] == ["ro"]}
    jobs = selected_setup(entries, command, cli_needs, volume_specs)
    for name, needs in jobs.items():
        if name in STANDARD_SETUP:
            setup[name] = {"description": STANDARD_SETUP[name][0], "needs": []}
            continue
        if name in volume_specs:
            continue
        entry = entries[name]
        where = f"setup.{name}"
        if "volume" in entry and {"run", "start", "ready", "copy", "mount", "teardown"} & entry.keys():
            raise ConfigError(f"{where}: volume manages its own setup and teardown")
        if len({"run", "start", "mount"} & entry.keys()) > 1:
            raise ConfigError(f"{where}: run, start and mount are mutually exclusive")
        if "mount" in entry and "copy" in entry:
            raise ConfigError(f"{where}: define copies and mounts as separate tasks")
        if "ready" in entry and "start" not in entry:
            raise ConfigError(f"{where}.ready requires start")
        if not {"run", "start", "copy", "mount", "volume"} & entry.keys():
            raise ConfigError(f"{where}: expected run, start, copy, mount or volume")
        step = {"description": string(entry.get("description", name), f"{where}.description"),
                "needs": needs}
        for field in ("run", "start", "ready", "teardown", "skip_if"):
            if field in entry:
                step["argv" if field == "run" else field] = argv(entry[field], f"{where}.{field}")
        if "copy" in entry:
            step["copies"] = task_copies(entry["copy"], base, f"{where}.copy")
            if any(remote == "-" for _, remote, _ in step["copies"]) and not {"argv", "start"} & step.keys():
                raise ConfigError(f"{where}.copy: target '-' requires run or start")
        if "mount" in entry:
            step["mount"] = add_mount(name, entry["mount"], f"{where}.mount")
        if "volume" in entry:
            add_volume(name, entry["volume"], where + ".volume", base)
        setup[name] = step
    explicit_mounts = []
    for index, value in enumerate(cli_mounts, 1):
        name = f"cli-{index}"
        while name.upper().replace("-", "_") in env_names:
            name = "cli-" + name
        explicit_mounts.append(add_mount(name, mount_option(value), "--mount", alternate=True))
    for name, spec in volume_specs.items():
        add_volume(name, spec, "--volume", Path.cwd())
        setup[name] = {"description": f"Mounting {volumes[name]['target']}…", "needs": []}
    setup = {name: setup[name] for name in jobs}
    if any(workdir.is_relative_to(target) for target in targets):
        raise ConfigError("workdir must be on the VM filesystem, outside mounts")
    entrypoint = strings(command["entrypoint"], "entrypoint")
    config = {"mounts": mounts, "setup": setup, "entrypoint": entrypoint,
              "workdir": str(workdir), "env": env}
    if explicit_mounts and any(step.get("mount") in explicit_mounts and "skip_if" in step for step in setup.values()):
        config["explicit_mounts"] = explicit_mounts
    if command["env"]:
        config["profile_command_env"] = command["env"]
    if volumes:
        config["volumes"] = volumes
    if forwards:
        config["ports"] = forwards
    rclone_path = local_path(rclone["config"], base, "rclone.config") if mounts and "config" in rclone else None
    return config, rclone_path, known_hosts


def plan(path, **options):
    config, rclone_path, known_hosts = parse_plan(path, **options)
    if config["mounts"] and rclone_path is None:
        rclone_path = asyncio.run(default_rclone_config())
    return config, rclone_path, known_hosts


async def default_rclone_config():
    if "RCLONE_CONFIG" in os.environ:
        path = os.environ["RCLONE_CONFIG"]
        if not path or path == os.devnull or Path(path).name == "notfound":
            raise ConfigError("RCLONE_CONFIG disables the local config; set [rclone].config for mounts")
        # rclone uses lexical filepath.Abs for this setting, not shell/home expansion.
        return Path(os.path.abspath(path))

    if executable := which("rclone"):
        try:
            result = await command_result([executable, "rc", "--loopback", "config/paths"], timeout=5)
        except TimeoutError:
            raise ConfigError("rclone rc --loopback config/paths timed out after 5 seconds") from None
        if status := result.returncode:
            detail = f"terminated by signal {-status}" if status < 0 else f"exited with status {status}"
            # rclone can print credential values while parsing its environment.
            raise ConfigError(f"rclone rc --loopback config/paths {detail}. Run it directly to see rclone's stderr.")
        try:
            reply = json.loads(result.stdout)
        except ValueError as exc:
            raise ConfigError(f"rclone config/paths: invalid JSON: {exc}") from exc
        path = reply.get("config") if isinstance(reply, dict) else None
        if isinstance(path, str) and Path(path).is_absolute():
            return Path(path)
        raise ConfigError("rclone config/paths returned no absolute config path; set [rclone].config or RCLONE_CONFIG")

    candidates = []
    if xdg := os.environ.get("XDG_CONFIG_HOME"):
        candidates.append(Path(xdg) / "rclone/rclone.conf")
    try:
        home = Path.home()
    except RuntimeError:
        pass
    else:
        candidates.extend((home / ".config/rclone/rclone.conf", home / ".rclone.conf"))
    found = {path.resolve() for path in candidates if path.is_file()}
    if len(found) == 1:
        return found.pop()
    if found:
        raise ConfigError("Multiple local rclone configs found; select one with [rclone].config or RCLONE_CONFIG")
    raise ConfigError("No local rclone config found; create one with rclone config or set [rclone].config")


def read_rclone_config(path):
    if not path.is_file():
        raise ConfigError(f"Rclone config file not found or not a regular file: {path}")
    return path.read_bytes()

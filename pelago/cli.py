"""Unified command-line dispatcher for pelago and pelago-top."""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Sequence
from dataclasses import dataclass

from pelago import __version__
from pelago.conf import ConfigError, list_presets, load_pool_config, load_vault_config
from pelago.ctl import (
    run_branch_add_cli,
    run_branch_remove_cli,
    run_config_cli,
    run_conflicts_cli,
    run_db_cli,
    run_hot_add_cli,
    run_hot_remove_cli,
    run_init_cli,
    run_mirror_add_cli,
    run_mirror_remove_cli,
    run_pool_cli,
    run_seed_add_cli,
    run_seed_remove_cli,
    run_stage_add_cli,
    run_stage_evict_cli,
    run_stage_remove_cli,
    run_status_cli,
)
from pelago.models import parse_size
from pelago.setup import run_setup_cli
from pelago.sys_ops import SystemBackend, get_backend
from pelago.top import run_top_cli

_SUBCOMMANDS: frozenset[str] = frozenset(
    {
        "status",
        "init",
        "setup",
        "rebalance",
        "reconcile",
        "scrub",
        "conflicts",
        "db",
        "migrate",
        "pool",
        "hot-add",
        "hot-remove",
        "seed-add",
        "seed-remove",
        "branch-add",
        "branch-remove",
        "mirror-add",
        "mirror-remove",
        "stage-add",
        "stage-remove",
        "stage-evict",
        "config",
        "top",
        "presets",
        "help",
    }
)


__all__ = [
    "ParsedCliArgs",
    "dispatch_command",
    "main",
    "parse_cli_args",
    "print_usage",
    "run_presets_cli",
    "run_reconcile_cli",
]


@dataclass(frozen=True)
class ParsedCliArgs:
    """Result of splitting global pelago flags from subcommand arguments."""

    command: str
    command_args: tuple[str, ...]
    vault_name: str | None
    simulate: bool
    json_output: bool
    show_version: bool
    show_global_help: bool


def print_usage(prog: str = "pelago") -> None:
    """Print top-level Pelago CLI usage summary."""
    print(f"pelago {__version__} - Adaptive Storage Pool Manager")
    print()
    print(f"Usage: {prog} [global options] <command> [command options]")
    print()
    print("Global options (accepted before or after <command>):")
    print("  -v, --vault <name>    Target vault name")
    print("      --simulate        Preview mutating actions without applying changes")
    print("      --dry-run         Alias for --simulate")
    print("      --json            Emit machine-readable JSON output where supported")
    print("  -V, --version         Print version and exit")
    print("  -h, --help            Show help")
    print()
    print("Commands:")
    print("  status                Show vault, branch, mirror, staging, and service status")
    print("  init <vault>          Initialize a new vault TOML configuration from a preset")
    print("  setup [<vault>]       Prepare disks, mount units, directories, and timers")
    print("  reconcile [<vault>]   Run full vault (or --pool) reconciliation pass")
    print("  rebalance             Run disk rebalance, replication, and equalization pass")
    print("  scrub [<vault>]       Verify BLAKE2b replica integrity and optionally repair bit-rot")
    print("  conflicts <subcmd>    Inspect, restore, dismiss, or prune replica conflicts")
    print("  db <subcmd>           Inspect or repair vault SQLite state databases")
    print("  migrate               Drain configured migration.sources into a vault")
    print("  pool <subcmd>         Manage shared physical disk pools")
    print("  hot-add <disk>        Format/mount and attach a hot-added disk branch")
    print("  hot-remove <disk>     Detach a disk branch cleanly")
    print("  seed-add <path>       Attach a read-only external seed branch")
    print("  seed-remove <path>    Detach a read-only seed branch")
    print("  mirror-add <path>     Attach an outbound mirror target")
    print("  mirror-remove <path>  Detach an outbound mirror target")
    print("  stage-add <path>      Attach or update a fast-tier staging directory")
    print("  stage-remove <path>   Flush and detach a staging directory")
    print("  stage-evict           Reclaim eligible cold/replicated files from staging")
    print("  config                Configuration utilities (reserved)")
    print("  top                   Live terminal I/O and vault status dashboard")
    print("  presets               List built-in vault initialization presets")
    print("  help [<command>]      Show help")


def parse_cli_args(
    raw_args: Sequence[str],
    *,
    default_top: bool = False,
) -> tuple[int, ParsedCliArgs | None]:
    """Parse global options cleanly before or after a subcommand."""
    simulate = os.environ.get("PELAGO_SIMULATE", "") == "1"
    vault_name: str | None = None
    json_output = False
    show_version = False
    show_global_help = False
    command = "top" if default_top else ""
    cmd_args: list[str] = []

    idx = 0
    raw = list(raw_args)
    while idx < len(raw):
        arg = raw[idx]
        if arg in ("-V", "--version"):
            show_version = True
            idx += 1
            continue
        if arg in ("--simulate", "--dry-run"):
            simulate = True
            idx += 1
            continue
        if arg == "--json":
            json_output = True
            idx += 1
            continue
        if arg in ("-v", "--vault"):
            if idx + 1 >= len(raw) or not raw[idx + 1] or raw[idx + 1].startswith("-"):
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1, None
            vault_name = raw[idx + 1]
            idx += 2
            continue
        if arg.startswith("--vault="):
            val = arg.split("=", 1)[1]
            if not val:
                print("ERROR: Option '--vault=' requires a vault name.", file=sys.stderr)
                return 1, None
            vault_name = val
            idx += 1
            continue
        if arg in ("-h", "--help"):
            if not command and not default_top:
                show_global_help = True
            else:
                cmd_args.append(arg)
            idx += 1
            continue
        if not command and not arg.startswith("-"):
            command = arg
            idx += 1
            continue
        cmd_args.append(arg)
        idx += 1

    return 0, ParsedCliArgs(
        command=command,
        command_args=tuple(cmd_args),
        vault_name=vault_name,
        simulate=simulate,
        json_output=json_output,
        show_version=show_version,
        show_global_help=show_global_help,
    )


def _print_reconcile_usage() -> None:
    print(
        "Usage: pelago reconcile [<vault> | --pool <pool>] [--plan | --status | --once] "
        "[--full-scan] [--sync-dirs] [--mirrors-only] [--force-prune] "
        "[--incoming-size <size>] [--verbose] [--simulate|--dry-run] [--json]"
    )


def run_reconcile_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    json_output: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago reconcile`."""
    vault_arg: str | None = vault_name
    pool_arg: str | None = None
    plan_only = False
    status_only = False
    once = False
    verbose = False
    use_full_scan = False
    sync_dirs_only = False
    mirrors_only = False
    force_prune = False
    incoming_size = 0
    use_sim = simulate
    use_json = json_output

    idx = 0
    args = list(argv)
    while idx < len(args):
        arg = args[idx]
        if arg in ("-h", "--help"):
            _print_reconcile_usage()
            return 0
        if arg == "--plan":
            plan_only = True
        elif arg == "--status":
            status_only = True
        elif arg == "--once":
            once = True
        elif arg == "--verbose":
            verbose = True
        elif arg == "--full-scan":
            use_full_scan = True
        elif arg in ("--sync-dirs", "--sync-dirs-only"):
            sync_dirs_only = True
        elif arg == "--mirrors-only":
            mirrors_only = True
        elif arg == "--force-prune":
            force_prune = True
        elif arg in ("--simulate", "--dry-run"):
            use_sim = True
        elif arg == "--json":
            use_json = True
        elif arg in ("--pool", "-p"):
            if idx + 1 >= len(args) or not args[idx + 1] or args[idx + 1].startswith("-"):
                print(f"ERROR: Option '{arg}' requires a pool name.", file=sys.stderr)
                return 1
            idx += 1
            pool_arg = args[idx]
        elif arg.startswith("--pool="):
            pool_arg = arg.split("=", 1)[1]
            if not pool_arg:
                print("ERROR: Option '--pool=' requires a pool name.", file=sys.stderr)
                return 1
        elif arg == "--incoming-size":
            if idx + 1 >= len(args) or not args[idx + 1]:
                print("ERROR: Option '--incoming-size' requires a size.", file=sys.stderr)
                return 1
            idx += 1
            try:
                incoming_size = parse_size(args[idx])
            except ValueError as exc:
                print(f"ERROR: Invalid --incoming-size '{args[idx]}': {exc}", file=sys.stderr)
                return 1
        elif arg.startswith("--incoming-size="):
            raw_sz = arg.split("=", 1)[1]
            try:
                incoming_size = parse_size(raw_sz)
            except ValueError as exc:
                print(f"ERROR: Invalid --incoming-size '{raw_sz}': {exc}", file=sys.stderr)
                return 1
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for reconcile.", file=sys.stderr)
            return 1
        elif vault_arg is None or not vault_arg:
            vault_arg = arg
        else:
            print(f"ERROR: Unexpected positional argument '{arg}' for reconcile.", file=sys.stderr)
            return 1
        idx += 1

    if pool_arg and vault_arg:
        print("ERROR: --pool cannot be combined with a vault name.", file=sys.stderr)
        return 1

    active_backend = backend or get_backend()
    from pelago.reconcile import reconcile_pool, reconcile_vault

    if pool_arg:
        try:
            pcfg = load_pool_config(pool_arg)
        except (ConfigError, FileNotFoundError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        rc = reconcile_pool(
            pcfg.name,
            backend=active_backend,
            simulate=use_sim,
            plan_only=plan_only,
            json_output=use_json,
            force_prune=force_prune,
            full_scan=use_full_scan,
        )
        return int(rc)

    try:
        vcfg = load_vault_config(vault_arg)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    extra_kwargs: dict[str, bool] = {}
    if once:
        extra_kwargs["once"] = True
    if status_only:
        extra_kwargs["status_only"] = True
    if verbose:
        extra_kwargs["verbose"] = True

    rc = reconcile_vault(
        vcfg.name,
        backend=active_backend,
        simulate=use_sim,
        plan_only=plan_only,
        sync_dirs_only=sync_dirs_only,
        mirrors_only=mirrors_only,
        force_prune=force_prune,
        incoming_size=incoming_size,
        json_output=use_json,
        full_scan=use_full_scan,
        **extra_kwargs,
    )
    return int(rc)


def run_presets_cli(
    argv: Sequence[str],
    *,
    json_output: bool = False,
) -> int:
    """CLI entrypoint for `pelago presets`."""
    use_json = json_output
    for arg in argv:
        if arg in ("-h", "--help"):
            print("Usage: pelago presets [--json]")
            return 0
        if arg == "--json":
            use_json = True
        else:
            print(f"ERROR: Unknown option '{arg}' for presets.", file=sys.stderr)
            return 1

    presets = list_presets()
    if use_json:
        print(json.dumps({"presets": presets}, indent=2))
    else:
        for name in presets:
            print(name)
    return 0


def dispatch_command(
    cmd: str,
    cmd_args: list[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    json_output: bool = False,
) -> int:
    """Dispatch a single parsed Pelago subcommand."""
    if cmd == "status":
        return run_status_cli(cmd_args, vault_name=vault_name, json_output=json_output)
    if cmd == "init":
        return run_init_cli(cmd_args, vault_name=vault_name, simulate=simulate)
    if cmd == "setup":
        return run_setup_cli(cmd_args, vault_name=vault_name, simulate=simulate)
    if cmd == "reconcile":
        return run_reconcile_cli(
            cmd_args, vault_name=vault_name, simulate=simulate, json_output=json_output
        )
    if cmd == "rebalance":
        from pelago.reconcile import run_rebalance_cli

        rc = run_rebalance_cli(
            cmd_args, vault_name=vault_name, simulate=simulate, json_output=json_output
        )
        return int(rc)
    if cmd == "scrub":
        from pelago.reconcile import run_scrub_cli

        return int(
            run_scrub_cli(
                cmd_args, vault_name=vault_name, simulate=simulate, json_output=json_output
            )
        )
    if cmd == "conflicts":
        return run_conflicts_cli(
            cmd_args, vault_name=vault_name, simulate=simulate, json_output=json_output
        )
    if cmd == "db":
        return run_db_cli(
            cmd_args, vault_name=vault_name, simulate=simulate, json_output=json_output
        )
    if cmd == "migrate":
        from pelago.migrate import run_migrate_cli

        rc = run_migrate_cli(
            cmd_args, vault_name=vault_name, simulate=simulate, json_output=json_output
        )
        return int(rc)
    if cmd == "pool":
        return run_pool_cli(cmd_args, simulate=simulate, json_output=json_output)
    if cmd == "hot-add":
        return run_hot_add_cli(cmd_args, vault_name=vault_name, simulate=simulate)
    if cmd == "hot-remove":
        return run_hot_remove_cli(cmd_args, vault_name=vault_name, simulate=simulate)
    if cmd == "seed-add":
        return run_seed_add_cli(cmd_args, vault_name=vault_name, simulate=simulate)
    if cmd == "seed-remove":
        return run_seed_remove_cli(cmd_args, vault_name=vault_name, simulate=simulate)
    if cmd == "branch-add":
        return run_branch_add_cli(cmd_args, vault_name=vault_name, simulate=simulate)
    if cmd == "branch-remove":
        return run_branch_remove_cli(cmd_args, vault_name=vault_name, simulate=simulate)
    if cmd == "mirror-add":
        return run_mirror_add_cli(cmd_args, vault_name=vault_name, simulate=simulate)
    if cmd == "mirror-remove":
        return run_mirror_remove_cli(cmd_args, vault_name=vault_name, simulate=simulate)
    if cmd == "stage-add":
        return run_stage_add_cli(cmd_args, vault_name=vault_name, simulate=simulate)
    if cmd == "stage-remove":
        return run_stage_remove_cli(cmd_args, vault_name=vault_name, simulate=simulate)
    if cmd == "stage-evict":
        return run_stage_evict_cli(cmd_args, vault_name=vault_name, simulate=simulate)
    if cmd == "config":
        return run_config_cli(cmd_args, simulate=simulate, json_output=json_output)
    if cmd == "top":
        return run_top_cli(cmd_args, vault_name=vault_name, json_output=json_output)
    if cmd == "presets":
        return run_presets_cli(cmd_args, json_output=json_output)
    if cmd == "help":
        if cmd_args and cmd_args[0] in _SUBCOMMANDS and cmd_args[0] != "help":
            return dispatch_command(
                cmd_args[0],
                ["--help"],
                vault_name=vault_name,
                simulate=simulate,
                json_output=json_output,
            )
        print_usage()
        return 0

    print(f"ERROR: Unknown command '{cmd}'. Run 'pelago --help' for usage.", file=sys.stderr)
    return 1


def main(argv: Sequence[str] | None = None) -> int:
    """Unified entry point for `bin/pelago` and `bin/pelago-top`."""
    if argv is None:
        prog_base = os.path.basename(sys.argv[0]) if sys.argv else "pelago"
        raw_args = sys.argv[1:]
    else:
        prog_base = "pelago"
        raw_args = list(argv)

    default_top = prog_base == "pelago-top"
    rc, parsed = parse_cli_args(raw_args, default_top=default_top)
    if rc != 0 or parsed is None:
        return rc

    if parsed.show_version:
        print(f"pelago {__version__}")
        return 0

    if parsed.show_global_help or not parsed.command:
        print_usage(prog_base if default_top else "pelago")
        return 0

    return dispatch_command(
        parsed.command,
        list(parsed.command_args),
        vault_name=parsed.vault_name,
        simulate=parsed.simulate,
        json_output=parsed.json_output,
    )

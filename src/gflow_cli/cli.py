"""CLI entry point — Click app exposing the gflow commands."""

from __future__ import annotations

import importlib
import json
import os
import re
import sys
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any, NoReturn, TypeVar, cast

import click

from gflow_cli import __version__

if TYPE_CHECKING:
    from rich.console import Console

    from gflow_cli import profile_store as _profile_store_mod
    from gflow_cli.config import LogFormat, LogLevel

_CommandT = TypeVar("_CommandT", bound=click.Command)
_LazyLoader = Callable[[], click.Command]
_SPENDS_CREDITS_ATTR = "gflow_spends_credits"


def _spends_credits(value: bool) -> Callable[[_CommandT], _CommandT]:
    def mark(cmd: _CommandT) -> _CommandT:
        setattr(cmd, _SPENDS_CREDITS_ATTR, value)
        return cmd

    return mark


def configure_logging(log_format: LogFormat, log_level: LogLevel) -> None:
    """Process-boundary logging hook (kept at module scope for test monkeypatching)."""
    from gflow_cli.observability import configure_logging as _configure

    _configure(log_format, log_level)


def _console() -> Console:
    cached = globals().get("console")
    if cached is not None:
        return cast("Console", cached)
    from rich.console import Console as RichConsole

    inst = RichConsole()
    globals()["console"] = inst
    return inst


def _asyncio() -> Any:
    cached = globals().get("asyncio")
    if cached is not None:
        return cached
    import asyncio as _asyncio_mod

    globals()["asyncio"] = _asyncio_mod
    return _asyncio_mod


def _profile_store() -> Any:
    cached = globals().get("profile_store")
    if cached is not None:
        return cached
    from gflow_cli import profile_store as _ps

    globals()["profile_store"] = _ps
    return _ps


def _auth_mod() -> Any:
    cached = globals().get("auth_mod")
    if cached is not None:
        return cached
    from gflow_cli import auth as _auth

    globals()["auth_mod"] = _auth
    return _auth


def _logger() -> Any:
    cached = globals().get("logger")
    if cached is not None:
        return cached
    import structlog

    log = structlog.get_logger(__name__)
    globals()["logger"] = log
    return log


def __getattr__(name: str) -> Any:
    if name == "asyncio":
        return _asyncio()
    if name == "console":
        return _console()
    if name == "profile_store":
        return _profile_store()
    if name == "auth_mod":
        return _auth_mod()
    if name == "logger":
        return _logger()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def _escape(text: str) -> str:
    from rich.markup import escape

    return escape(text)


def _telemetry_env_disabled() -> bool:
    raw = os.environ.get("GFLOW_CLI_TELEMETRY")
    if raw is not None and raw.strip().lower() not in ("1", "true", "on", ""):
        return True
    dnt = os.environ.get("DO_NOT_TRACK")
    return dnt is not None and dnt.strip().lower() not in ("", "0", "false")


def _default_marker_glyph(encoding: str | None) -> str:
    """Return a default-profile marker glyph safe to render on `encoding`.

    Falls back to ASCII ``*`` when the console codec cannot encode ``●``
    (e.g. Windows ``cp1252`` PowerShell / cmd default). See issue #82.
    """
    if not encoding:
        return "*"
    try:
        "●".encode(encoding)
    except (UnicodeEncodeError, LookupError):
        return "*"
    return "●"


def _profile_name_from_account(account: str) -> str | None:
    """Derive a filesystem-safe profile name from a Google account email.

    Takes the local-part (before ``@``), replaces every run of characters
    outside ``[A-Za-z0-9_-]`` with a single ``-``, and trims leading/trailing
    ``-``. Returns ``None`` when nothing usable remains so the caller keeps the
    existing name. The result always satisfies
    ``profile_store._SAFE_PROFILE_NAME_RE``; without this, dotted/aliased emails
    (``flavio.oliva@``, ``user+flow@``) would make ``rename_profile`` raise.
    """
    local_part = account.split("@", 1)[0]
    slug = re.sub(r"[^\w\-]+", "-", local_part).strip("-")[:128]
    return slug or None


def _render_profiles_table(profiles: list[_profile_store_mod.ProfileMeta]) -> None:
    """Pretty-print the profile inventory."""
    con = _console()
    if not profiles:
        con.print("[yellow]No profiles found.[/yellow]")
        return
    from rich.table import Table

    root = _auth_mod().default_profile_root()
    con.print(f"\n[bold]Profiles in[/bold] {root}\n")
    marker_glyph = _default_marker_glyph(getattr(sys.stdout, "encoding", None))
    table = Table(show_header=True, header_style="bold cyan")
    table.add_column("Default", justify="center")
    table.add_column("Name", style="bold")
    table.add_column("Google account")
    table.add_column("Session")
    table.add_column("Last used (UTC)")
    table.add_column("Profile dir", overflow="fold")
    for p in profiles:
        marker = f"[bold green]{marker_glyph}[/bold green]" if p.is_default else ""
        account = p.google_account or "unknown"
        session = "[green]present[/green]" if p.cookies_present else "[red]missing[/red]"
        last = p.last_used_at.strftime("%Y-%m-%d %H:%M:%S") if p.last_used_at else "-"
        table.add_row(marker, p.name, account, session, last, str(p.profile_dir))
    con.print(table)
    con.print("\nUse [bold]gflow auth use <name>[/bold] to set the default profile.")
    con.print(
        "Use [bold]gflow auth login --profile <name>[/bold] to add or refresh a profile.\n",
    )


class _LazyCommands(dict[str, click.Command]):
    """Dict-compatible lazy command table preserving full Click introspection."""

    def __init__(self) -> None:
        super().__init__()
        self._loaders: dict[str, _LazyLoader] = {}
        self._order: list[str] = []

    def register_lazy(self, name: str, loader: _LazyLoader) -> None:
        if name not in self._order:
            self._order.append(name)
        self._loaders[name] = loader

    def _resolve(self, name: str) -> click.Command:
        if super().__contains__(name):
            return super().__getitem__(name)
        loader = self._loaders.pop(name, None)
        if loader is None:
            raise KeyError(name)
        cmd = loader()
        super().__setitem__(name, cmd)
        return cmd

    def _materialize_all(self) -> None:
        if not self._loaders:
            return
        for name in list(self._order):
            if name in self._loaders:
                self._resolve(name)
        ordered = [
            (name, super().__getitem__(name)) for name in self._order if super().__contains__(name)
        ]
        extra = [(k, v) for k, v in super().items() if k not in self._order]
        super().clear()
        for k, v in ordered + extra:
            super().__setitem__(k, v)

    def __setitem__(self, key: str, value: click.Command) -> None:
        self._loaders.pop(key, None)
        if key not in self._order:
            self._order.append(key)
        super().__setitem__(key, value)

    def __delitem__(self, key: str) -> None:
        had_loader = self._loaders.pop(key, None) is not None
        if key in self._order:
            self._order.remove(key)
        if super().__contains__(key):
            super().__delitem__(key)
        elif not had_loader:
            raise KeyError(key)

    def __contains__(self, key: object) -> bool:
        return super().__contains__(key) or (isinstance(key, str) and key in self._loaders)

    def __len__(self) -> int:
        return len(self._order)

    def __getitem__(self, key: str) -> click.Command:
        return self._resolve(key)

    def get(self, key: str, default: Any = None) -> Any:
        if super().__contains__(key):
            return super().__getitem__(key)
        if key in self._loaders:
            return self._resolve(key)
        return default

    def __iter__(self) -> Iterator[str]:
        return iter(self._order)

    def keys(self) -> Any:  # type: ignore[override]
        return dict.fromkeys(self._order).keys()

    def items(self) -> Any:  # type: ignore[override]
        self._materialize_all()
        return super().items()

    def values(self) -> Any:  # type: ignore[override]
        self._materialize_all()
        return super().values()

    def copy(self) -> dict[str, click.Command]:
        self._materialize_all()
        return super().copy()


class _RootGroup(click.Group):
    """Lazy root Click group supporting ``--help --json`` and telemetry counting."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        lazy = _LazyCommands()
        for name, cmd in self.commands.items():
            lazy[name] = cmd
        self.commands = lazy

    def register_lazy(self, name: str, loader: _LazyLoader) -> None:
        if isinstance(self.commands, _LazyCommands):
            self.commands.register_lazy(name, loader)
        else:
            self.commands[name] = loader()

    def list_commands(self, ctx: click.Context) -> list[str]:
        return sorted(self.commands)

    def get_command(self, ctx: click.Context, cmd_name: str) -> click.Command | None:
        return self.commands.get(cmd_name)

    def parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        ctx.meta["telemetry_argv"] = list(args)
        # Fast gate: --help --json can only trigger when both tokens are present.
        if (
            not ctx.resilient_parsing
            and "--json" in args
            and any(a in ("--help", "-h") or a in ctx.help_option_names for a in args)
        ):
            from gflow_cli import json_output
            from gflow_cli._cli_helpers import command_tree, help_json_path

            path = help_json_path(self, args)
            if path is not None:
                tree = command_tree(self, path)
                if tree["commands"]:  # a hidden-only prefix falls through to Click's usage error
                    json_output.emit(tree)
                    ctx.exit(0)
        return super().parse_args(ctx, args)

    def invoke(self, ctx: click.Context) -> object:
        if _telemetry_env_disabled():
            return super().invoke(ctx)
        from gflow_cli import telemetry

        argv = ctx.meta.get("telemetry_argv", [])
        command, flags = telemetry.leaf_and_flags(self, argv)
        started = time.monotonic()
        outcome = "0"
        try:
            return super().invoke(ctx)
        except BaseException as exc:
            outcome = telemetry._invocation_outcome(exc)  # pyright: ignore[reportPrivateUsage]
            raise
        finally:
            telemetry._record_cli_invocation(  # pyright: ignore[reportPrivateUsage]
                self, ctx, argv, command, flags, outcome, started
            )


def _load_attr(module_path: str, attr_name: str) -> click.Command:
    mod = importlib.import_module(module_path)
    return cast("click.Command", getattr(mod, attr_name))


def _lazy_module_loader(module_path: str, attr_name: str) -> _LazyLoader:
    def _load() -> click.Command:
        return _load_attr(module_path, attr_name)

    return _load


def _load_bridged_group(
    group_module: str,
    group_attr: str,
    gen_attr: str,
) -> click.Command:
    group = cast("click.Group", _load_attr(group_module, group_attr))
    gen_cmd = _load_attr("gflow_cli.cli_gen", gen_attr)
    for alias in ("generate", "gen"):  # bridge verbs (#1193), kept in cli_gen; `gen` is an alias
        if alias not in group.commands:
            group.add_command(gen_cmd, name=alias)
    return group


@click.group(cls=_RootGroup)
@click.version_option(__version__, "-V", "--version")
@click.option("--verbose", "-v", is_flag=True, help="Verbose logging.")
@click.option(
    "--env-file",
    "env_file",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help="Load settings from this UTF-8 .env file instead of ./.env.",
)
@click.pass_context
def main(ctx: click.Context, verbose: bool, env_file: Path | None = None) -> None:
    """gflow — drive Google Flow Veo I2V from the terminal."""
    import structlog
    from pydantic import ValidationError as PydanticValidationError

    from gflow_cli.config import get_settings, set_env_file, warn_if_removed_gemini_key_set
    from gflow_cli.observability import DEBUG_LEVEL

    if env_file is not None:
        set_env_file(env_file)
    elif ctx.parent is None:
        set_env_file(None)
    # Process-boundary bootstrap. Order matters:
    # 1. configure_logging() installs structlog processors (TTY-aware renderer,
    #    show_locals=False exception formatter, etc.).
    # 2. bind_contextvars() attaches process-scoped fields that flow through
    #    every event emitted in this invocation. We bind these ONLY here —
    #    binding inside async tasks risks cross-task leakage (spec C6).
    try:
        settings = get_settings()
    except PydanticValidationError as exc:
        # A bad GFLOW_CLI_* value (e.g. an unknown browser_engine / provider /
        # log_level) must fail with a clear config error (exit 11), not a raw
        # pydantic traceback. Logging is not configured yet, so render directly.
        from gflow_cli.errors import ConfigurationError

        first = exc.errors()[0]
        field = ".".join(str(p) for p in first.get("loc", ())) or "(unknown)"
        con = _console()
        con.print(
            f"[red]{ConfigurationError.title}:[/red] "
            f"GFLOW_CLI_{field.upper()} — "
            f"{first.get('msg', 'invalid value').removeprefix('Value error, ')}"
        )
        con.print("[dim]Set a valid value, or unset it to use the default.[/dim]")
        sys.exit(11)
    configure_logging(settings.log_format, settings.log_level)
    structlog.contextvars.clear_contextvars()
    structlog.contextvars.bind_contextvars(
        cli_version=__version__,
        correlation_id=str(uuid.uuid4()),
    )
    if verbose:
        # Lower the structlog filter to DEBUG. We DO NOT call
        # `logging.basicConfig` — structlog owns logging in v0.4+. The
        # `DEBUG_LEVEL` constant is defined in `observability.py` so this
        # module doesn't need to `import logging` solely for one constant.
        structlog.configure(
            wrapper_class=structlog.make_filtering_bound_logger(DEBUG_LEVEL),
        )
    # GFLOW_CLI_GEMINI_API_KEY was removed in v0.46.0 and is not forwarded. The
    # prompt tools never raise, so an unmigrated user would otherwise see no
    # error at all — just silently un-rewritten prompts on full-price
    # generations. config.py also emits a DeprecationWarning for library/MCP
    # consumers; this stderr line is what a CLI user actually sees, since
    # DeprecationWarning is hidden by default and structlog may be JSON-piped.
    if warn_if_removed_gemini_key_set():
        click.secho(
            "warning: GFLOW_CLI_GEMINI_API_KEY is no longer read. Set "
            "GFLOW_CLI_LLM_API_KEY instead (your existing key still works "
            "against the default endpoint) — until then --tool leaves prompts "
            "unchanged. See docs/CONFIGURATION.md.",
            err=True,
            fg="yellow",
        )
    if ctx.invoked_subcommand and ctx.invoked_subcommand != "telemetry":
        if not _telemetry_env_disabled():
            from gflow_cli import telemetry, telemetry_upload

            notice_at_command = sys.argv[1:3]
            if notice_at_command not in (["auth", "login"], ["mcp", "setup"]):
                telemetry.maybe_show_notice()
            telemetry_upload.maybe_upload()
    ctx.ensure_object(dict)


# --- auth -------------------------------------------------------------------


@_spends_credits(False)
@click.group(name="auth", invoke_without_command=True)
@click.pass_context
def auth(ctx: click.Context) -> None:
    """Manage Google sessions for Flow.

    Bare `gflow auth` shows the profile inventory. If no profiles exist yet,
    it kicks off `gflow auth login` automatically.
    """
    if ctx.invoked_subcommand is not None:
        return
    profiles = _profile_store().list_profiles()
    if not profiles:
        _console().print("[yellow]No profiles found.[/yellow] Launching first-time login...\n")
        ctx.invoke(auth_login)
        return
    _render_profiles_table(profiles)


def _maybe_rename_first_profile(
    profile: str | None,
    profiles: list[_profile_store_mod.ProfileMeta],
) -> list[_profile_store_mod.ProfileMeta]:
    """Auto-rename an opaque 'default' profile to the email local-part on first login.

    Only fires when no explicit ``--profile`` was given, there is exactly one
    profile, it is still named ``"default"``, and a google_account is present.
    Returns the (possibly refreshed) profiles list.
    """
    if not (
        profile is None
        and len(profiles) == 1
        and profiles[0].name == "default"
        and profiles[0].google_account
    ):
        return profiles
    local_part = _profile_name_from_account(profiles[0].google_account)
    if not local_part or local_part == "default":
        return profiles
    con = _console()
    ps = _profile_store()
    try:
        ps.rename_profile("default", local_part)
        profiles = ps.list_profiles()
        con.print(
            f"[dim]Renamed profile from [bold]default[/bold] to "
            f"[bold]{local_part}[/bold] (derived from Google account).[/dim]",
        )
    except FileExistsError:
        con.print(
            f"[dim]Profile [bold]{local_part}[/bold] already exists — "
            "keeping name [bold]default[/bold].[/dim]",
        )
    return profiles


@_spends_credits(False)
@auth.command("login")
@click.option(
    "--profile",
    default=None,
    help="Profile name. Defaults to the resolved default (env > config > auto).",
)
@click.option(
    "--browser",
    default=None,
    type=click.Choice(["auto", "chrome", "internal"], case_sensitive=False),
    help="Browser strategy for login. 'chrome' bypasses Google secure blocks.",
    envvar="GFLOW_CLI_AUTH_BROWSER",
)
@click.option(
    "--account",
    default=None,
    help="Assert that login authenticates as this exact Google account (email address).",
)
@click.option(
    "--music",
    is_flag=True,
    default=False,
    help="Sign in to Google Flow Music (www.flowmusic.app) in this profile.",
)
def auth_login(
    profile: str | None,
    browser: str | None,
    account: str | None = None,
    music: bool = False,
) -> None:
    """One-time interactive sign-in. Opens a browser window."""
    from gflow_cli import telemetry
    from gflow_cli.errors import GFlowError, exit_code_for

    if music and account:
        raise click.UsageError("--account cannot be combined with --music.")

    name = profile or _resolve_or_prompt(default_for_first_run="default")
    # Resolve browser strategy: CLI > Env > auto
    selected_browser = browser or "auto"
    _announce_login_browser(selected_browser)

    if music:
        _run_music_login(name, selected_browser)
        return

    con = _console()
    ps = _profile_store()
    try:
        pdir = _asyncio().run(_auth_mod().login(name, browser=selected_browser))
        if account:
            from gflow_cli.errors import FlowAccountChooserError

            actual_account = ps.read_account_file(pdir)
            if actual_account is None or actual_account.lower() != account.strip().lower():
                held = actual_account or "nothing recorded"
                _logger().warning(
                    "auth.account_assert_failed",
                    # Not the addresses: redact_sensitive_text maps every address to
                    # one constant, so those two fields were identical tokens and no
                    # signal, while the console prints both in the clear below. What
                    # the event can carry is the distinction it exists to make.
                    held_recorded=actual_account is not None,
                )
                raise FlowAccountChooserError(
                    detail=(
                        f"Login completed but the profile now holds '{held}', which does not "
                        f"match required --account '{account}'. Re-run "
                        f"`gflow auth login --profile {name} --account {account.strip()}` "
                        f"while signed in as the required account."
                    )
                )
    except GFlowError as e:
        # Escape: Rich silently drops an unrecognised `[...]` tag, which would
        # eat the extra out of any "install gflow-cli[extra]" hint (#813).
        con.print(f"[red]{_escape(str(e))}[/red]")
        if e.remediation:
            con.print(f"[dim]{_escape(e.remediation)}[/dim]")
        sys.exit(exit_code_for(e))
    except Exception as e:
        con.print(f"[red]Unexpected error during login: {_escape(str(e))}[/red]")
        sys.exit(1)
    con.print(f"[green]Session saved.[/green] Profile dir: {pdir}")
    telemetry.maybe_show_notice()

    # Auto-rename an opaque "default" profile to the email local-part on first
    # login so the profile inventory is immediately human-readable. Only fires
    # when no explicit --profile was given (profile is None), so `gflow auth
    # login --profile default` never silently renames the user's named profile.
    profiles = ps.list_profiles()
    profiles = _maybe_rename_first_profile(profile, profiles)

    # If this was the very first profile, set it as default automatically so
    # subsequent commands work without explicit --profile / GFLOW_CLI_PROFILE.
    if len(profiles) == 1:
        ps.set_default_profile(profiles[0].name)
        con.print(f"[dim]Set [bold]{profiles[0].name}[/bold] as default profile.[/dim]")


def _announce_login_browser(selected_browser: str) -> None:
    """Print which browser strategy ``gflow auth login`` will launch."""
    from gflow_cli.browser_manager import is_chrome_available

    con = _console()
    if selected_browser == "internal":
        con.print("Launching internal Chromium...")
    elif selected_browser == "chrome":
        con.print("Launching real Chrome...")
    else:
        con.print(
            "Launching real Chrome..."
            if is_chrome_available()
            else "Launching internal Chromium...",
        )


def _run_music_login(name: str, selected_browser: str) -> None:
    """Sign in to www.flowmusic.app in profile *name* and persist the session."""
    from gflow_cli import telemetry
    from gflow_cli.errors import GFlowError, exit_code_for

    con = _console()
    con.print("Sign in with Google on www.flowmusic.app in the opened browser window...")
    try:
        pdir = _asyncio().run(_auth_mod().login_flow_music(name, browser=selected_browser))
    except GFlowError as e:
        con.print(f"[red]{_escape(str(e))}[/red]")
        if e.remediation:
            con.print(f"[dim]{_escape(e.remediation)}[/dim]")
        sys.exit(exit_code_for(e))
    except Exception as e:
        con.print(f"[red]Unexpected error during Flow Music login: {_escape(str(e))}[/red]")
        sys.exit(1)
    con.print(f"[green]Flow Music session saved.[/green] Profile dir: {pdir}")
    telemetry.maybe_show_notice()


@_spends_credits(False)
@auth.command("status")
@click.option("--profile", default=None)
def auth_status(profile: str | None) -> None:
    """Show whether a profile has a saved session and verify it against Flow.

    Probes the Flow session endpoint with the profile's cookies (no browser,
    no credits). Exits 0 when the session is verified, 1 otherwise.
    """
    from gflow_cli._cli_helpers import (
        _handle_gflow_error,  # pyright: ignore[reportPrivateUsage]
    )
    from gflow_cli.config import get_settings

    con = _console()
    am = _auth_mod()
    name = profile or _resolve_or_exit()
    s = am.status(name)
    for k, v in s.items():
        con.print(f"  {k}: {v}")
    # Surface the active browser engine so a two-engine setup is debuggable.
    con.print(f"  browser_engine: {get_settings().browser_engine}")

    if not (s["exists"] and s["cookies_present"]):
        con.print(
            f"[yellow]Profile '{name}' has no session.[/yellow] "
            f"Run [bold]gflow auth login --profile {name}[/bold].",
        )
        sys.exit(1)

    # Files on disk say nothing about whether the session still works — prove
    # it (issue #471). Fail-closed: only a verified session exits 0.
    from gflow_cli.auth import verification

    con.print("[dim]Probing Flow session (may take up to ~2 min on a slow network)...[/dim]")
    from gflow_cli.errors import ProfileLockedError

    try:
        status_result = _asyncio().run(
            verification.verify_flow_profile(am.profile_dir(name), source="status")
        )
    except ProfileLockedError as exc:
        # #1400: held by another gflow process or a Chrome window; its own hint says which.
        sys.exit(_handle_gflow_error(exc, cli_command="auth status"))
    if not status_result.authenticated:
        if status_result.outcome is verification.FlowSessionOutcome.PROFILE_MARKER_MISSING:
            # #796: local profile state, not the network. Sending this user to
            # "check connectivity" is the wrong place to look — and it is exactly
            # the state a failed first login leaves behind (real_chrome.py:433).
            con.print(
                f"[yellow]{_escape(str(status_result.detail))}[/yellow] "
                f"Re-run [bold]gflow auth login --browser chrome --profile {name}[/bold] "
                "to rewrite it.",
            )
        elif status_result.outcome is verification.FlowSessionOutcome.COOKIE_STORE_UNREADABLE:
            # #796: a corrupt cookie DB on disk, not the network.
            con.print(
                f"[yellow]{_escape(str(status_result.detail))}[/yellow] "
                "Close any Chrome window using this profile, then re-run "
                f"[bold]gflow auth login --profile {name}[/bold].",
            )
        elif status_result.outcome is verification.FlowSessionOutcome.PROFILE_UNAVAILABLE:
            # #1400: the headless cookie read could not run; local, not the network.
            con.print(
                f"[yellow]{_escape(str(status_result.detail))}[/yellow] "
                "The cause is on this machine, not the network. Close any Chrome window "
                "using this profile, then retry.",
            )
        elif status_result.outcome is verification.FlowSessionOutcome.VERIFICATION_ERROR:
            # Re-login cannot fix an unreachable endpoint — don't send the
            # user into an interactive browser flow for a network problem.
            con.print(
                f"[yellow]{_escape(str(status_result.detail))}[/yellow] "
                "Check network connectivity and retry; re-login is only needed "
                "if the session is actually dead.",
            )
        else:
            con.print(
                f"[yellow]{_escape(str(status_result.detail))}[/yellow] "
                f"Run [bold]gflow auth login --profile {name}[/bold] to refresh the session.",
            )
        sys.exit(1)
    who = (
        f" as [bold]{_escape(status_result.user_email)}[/bold]" if status_result.user_email else ""
    )
    con.print(f"[green]Flow session verified{who}.[/green]")


def _render_renew_row(
    r: dict[str, Any],
    authenticated: str,
    about: str,
    console: Console,
) -> None:
    from gflow_cli.auth.verification import FlowSessionOutcome

    name = _escape(str(r["profile"]))
    if r["result"] == authenticated:
        who = f" as [bold]{_escape(r['email'])}[/bold]" if r["email"] else ""
        console.print(f"[green]{name}: session renewed and verified{who}.[/green]")
    elif r["result"] == "in_use":
        console.print(
            f"[dim]{name}: in use by another gflow process or a Chrome window — skipped.[/dim]"
        )
    elif r["result"] in ("engine_downgrade", "launch_error"):
        reason = (
            "profile was written by a newer browser"
            if r["result"] == "engine_downgrade"
            else "the browser could not start"
        )
        console.print(f"[yellow]{name}: {reason} — skipped.[/yellow]")
        if r["hint"]:
            console.print(f"[dim]{_escape(r['hint'])}[/dim]")
    elif r["result"] == "public_landing":
        console.print(
            f"[yellow]{name}: not renewed — Flow is holding this account at its public "
            f"page, waiting for Google to confirm it's you.[/yellow] Run "
            f'[bold]gflow auth login --profile {name}[/bold] and finish the "Confirm '
            f"it's you\" step ({about}).",
        )
    elif r["result"] in ("labs_stale", "labs_unverified"):
        reason = (
            "labs.google did not finish its silent sign-in in time"
            if r["result"] == "labs_stale"
            else "labs.google did not return a readable session"
        )
        console.print(
            f"[yellow]{name}: not renewed — {reason}.[/yellow] Retry later; if it "
            f"persists, run [bold]gflow auth login --profile {name}[/bold].",
        )
    elif r["result"] == FlowSessionOutcome.PROFILE_UNAVAILABLE.value:
        console.print(
            f"[yellow]{name}: the session check could not run on this machine.[/yellow] "
            "Close any Chrome window using this profile, then retry.",
        )
    elif r["result"] == FlowSessionOutcome.VERIFICATION_ERROR.value:
        console.print(
            f"[yellow]{name}: could not verify the session.[/yellow] Check network "
            "connectivity and retry; re-login is only needed if the session is dead.",
        )
    else:
        console.print(
            f"[yellow]{name}: session could not be renewed.[/yellow] "
            f"Run [bold]gflow auth login --profile {name}[/bold].",
        )


def _render_renew_results(
    results: list[dict[str, Any]],
    output_format: str,
    authenticated: str,
    failed: bool,
    console: Console,
) -> None:
    if output_format == "json":
        click.echo(json.dumps(results))
        sys.exit(1 if failed else 0)
    elif output_format == "id":
        for r in results:
            if r["result"] == authenticated:
                click.echo(r["profile"])
        sys.exit(1 if failed else 0)

    about = "see KNOWN_ISSUES.md, 'Every command lands on flow.google.com/about'"
    for r in results:
        _render_renew_row(r, authenticated, about, console)
    sys.exit(1 if failed else 0)


def auth_renew(profile: str | None, renew_all: bool, output_format: str, as_json: bool) -> None:
    """Refresh saved sessions headlessly, without signing in again.

    Opens each profile in a hidden browser, loads Flow and labs.google so Google
    and Flow can rotate their session cookies, then verifies the session like
    `gflow auth status`. No credits are spent. A session Google has revoked, or
    an account Flow holds at its public /about page, still needs `gflow auth login`.

    Exits 0 when every renewed profile verifies, 1 otherwise. A profile that
    another gflow process is using is skipped, not failed.
    """
    from playwright.async_api import Error as PlaywrightError

    from gflow_cli._cli_helpers import OutputFormat
    from gflow_cli.auth import renew
    from gflow_cli.auth.verification import FlowSessionOutcome
    from gflow_cli.errors import ProfileEngineDowngradeError, ProfileLockedError

    def _refuse(message: str, code: int) -> NoReturn:
        if as_json:
            click.echo(json.dumps({"status": "error", "error": message}))
        else:
            _console().print(
                f"[red]{_escape(message)}[/red]" if code == 2 else f"[yellow]{message}[/yellow]"
            )
        sys.exit(code)

    if renew_all and profile:
        _refuse("Use either --profile or --all, not both.", 2)
    if renew_all:
        names = [p.name for p in _profile_store().list_profiles() if p.cookies_present]
        if not names:
            _refuse("No profiles with a saved session.", 1)
    else:
        names = [profile or _resolve_or_exit()]

    authenticated = FlowSessionOutcome.AUTHENTICATED.value
    results: list[dict[str, str | None]] = []
    for name in names:
        row: dict[str, str | None] = {"profile": name, "result": "", "email": None, "hint": None}
        results.append(row)
        s = _auth_mod().status(name)
        if not (s["exists"] and s["cookies_present"]):
            row["result"] = FlowSessionOutcome.NO_SESSION.value
            continue
        if not (as_json or output_format == OutputFormat.ID.value):
            _console().print(f"[dim]Renewing {_escape(name)}...[/dim]")
        try:
            renewal = _asyncio().run(renew.renew_profile(_auth_mod().profile_dir(name)))
        except ProfileLockedError:
            row["result"] = "in_use"
            continue
        except ProfileEngineDowngradeError as exc:
            row["result"] = "engine_downgrade"
            row["hint"] = exc.remediation
            continue
        except PlaywrightError as exc:
            # The browser never started: the user's own Chrome holds the profile, or
            # the channel is not installed. One profile's failure must not drop the
            # rows already collected.
            row["result"] = "launch_error"
            row["hint"] = (
                f"The browser could not start ({type(exc).__name__}). "
                "Close any Chrome window using this profile and retry."
            )
            continue
        row["email"] = renewal.verdict.user_email
        row["result"] = renewal.result

    failed = any(r["result"] not in (authenticated, "in_use") for r in results)
    _render_renew_results(results, output_format, authenticated, failed, _console())


def auth_list(output_format: str, as_json: bool) -> None:
    """List every profile and indicate the current default."""
    profiles = _profile_store().list_profiles()
    if output_format == "json":
        click.echo(
            json.dumps(
                [
                    {
                        "name": p.name,
                        "google_account": p.google_account,
                        "is_default": p.is_default,
                        "cookies_present": p.cookies_present,
                        "last_used_at": p.last_used_at.isoformat() if p.last_used_at else None,
                        "profile_dir": str(p.profile_dir),
                    }
                    for p in profiles
                ],
            ),
        )
        return
    elif output_format == "id":
        for p in profiles:
            click.echo(p.name)
        return
    _render_profiles_table(profiles)


@_spends_credits(False)
@auth.command("use")
@click.argument("name")
def auth_use(name: str) -> None:
    """Set NAME as the default profile."""
    con = _console()
    try:
        cfg = _profile_store().set_default_profile(name)
    except FileNotFoundError as e:
        con.print(f"[red]{_escape(str(e))}[/red]")
        sys.exit(2)
    con.print(
        f"[green]Default profile set to[/green] [bold]{name}[/bold]\n[dim]Persisted in {cfg}[/dim]",
    )


@_spends_credits(False)
@auth.command("logout")
@click.option("--profile", default=None)
@click.option("--yes", "-y", is_flag=True, help="Skip the confirmation prompt.")
def auth_logout(profile: str | None, yes: bool) -> None:
    """Delete a profile's saved session (irreversible)."""
    con = _console()
    name = profile or _resolve_or_exit()
    if not yes:
        click.confirm(
            f"Delete profile '{name}' and all cookies/state?",
            abort=True,
        )
    try:
        deleted = _profile_store().delete_profile(name)
    except FileNotFoundError as e:
        con.print(f"[red]{_escape(str(e))}[/red]")
        sys.exit(2)
    con.print(f"[yellow]Profile '{name}' removed.[/yellow]\n[dim]Deleted dir: {deleted}[/dim]")


def _build_auth_group() -> click.Group:
    """Attach output-format-decorated ``auth`` subcommands on first ``auth`` access."""
    if "renew" not in auth.commands:
        from gflow_cli._cli_helpers import output_format_option

        renew_fn = output_format_option()(auth_renew)
        renew_fn = click.option(
            "--all", "renew_all", is_flag=True, help="Renew every saved profile, one at a time."
        )(renew_fn)
        renew_fn = click.option(
            "--profile", default=None, help="Profile to renew. Defaults to the default profile."
        )(renew_fn)
        _spends_credits(False)(auth.command("renew")(renew_fn))

        list_fn = output_format_option()(auth_list)
        _spends_credits(False)(auth.command("list")(list_fn))
    return auth


def _resolve_or_exit() -> str:
    """Resolve the active profile or print a friendly error and exit."""
    ps = _profile_store()
    con = _console()
    try:
        return ps.resolve_profile(None)
    except ps.NoProfilesError as e:
        con.print(f"[yellow]{_escape(str(e))}[/yellow]")
        sys.exit(2)
    except ps.NoDefaultProfileError as e:
        con.print(f"[yellow]{_escape(str(e))}[/yellow]")
        sys.exit(2)


def _resolve_or_prompt(default_for_first_run: str) -> str:
    """Like _resolve_or_exit but for `auth login` — accept any name to create."""
    ps = _profile_store()
    try:
        return ps.resolve_profile(None)
    except ps.NoProfilesError:
        return default_for_first_run
    except ps.NoDefaultProfileError:
        return click.prompt(
            "Multiple profiles exist; pick a name to login or refresh",
            default=default_for_first_run,
        )


main.register_lazy("auth", _build_auth_group)
for _cmd_name, _mod_path, _attr_name in (
    ("cancel", "gflow_cli.cli_cancel", "cancel"),
    ("audio", "gflow_cli.cli_audio", "audio"),
    ("capabilities", "gflow_cli.cli_capabilities", "capabilities"),
    ("character", "gflow_cli.cli_character", "character"),
    ("credits", "gflow_cli.cli_credits", "credits"),
    ("data", "gflow_cli.cli_data", "data"),
    ("doctor", "gflow_cli.cli_doctor", "doctor"),
    ("docs", "gflow_cli.cli_docs", "docs"),
    ("movie", "gflow_cli.cli_movie", "movie"),
    ("project", "gflow_cli.cli_project", "project"),
):
    main.register_lazy(_cmd_name, _lazy_module_loader(_mod_path, _attr_name))

main.register_lazy(
    "video",
    lambda: _load_bridged_group("gflow_cli.cli_video", "video", "video_gen"),
)
main.register_lazy(
    "image",
    lambda: _load_bridged_group("gflow_cli.cli_image", "image", "image_gen"),
)

for _cmd_name, _mod_path, _attr_name in (
    ("media", "gflow_cli.cli_media", "media"),
    ("instructions", "gflow_cli.cli_instructions", "instructions"),
    ("request-key", "gflow_cli.cli_request_key", "request_key"),
    ("run", "gflow_cli.cli_run", "run"),
    ("models", "gflow_cli.cli_models", "models"),
    ("scene", "gflow_cli.cli_scene", "scene"),
    ("telemetry", "gflow_cli.cli_telemetry", "telemetry"),
    ("tools", "gflow_cli.cli_tools", "tools"),
    ("plus", "gflow_cli.plus.cli_plus", "plus"),
):
    main.register_lazy(_cmd_name, _lazy_module_loader(_mod_path, _attr_name))


# --- mcp --------------------------------------------------------------------


@main.group()
def mcp() -> None:
    """Model Context Protocol server for IDE/agent integration."""


# One flag definition for both server entry points (#496 post-merge review).
# Deliberately NO envvar= here: Click's boolean parsing ('off' -> False,
# junk -> UsageError) disagrees with the server-side no_spend_active() reader,
# and two parsers of one variable meant the flag state could contradict the
# actual registration policy. The flag sets the env var; only
# gflow_cli.mcp.server.no_spend_active() ever reads it.
_no_spend_option = click.option(
    "--no-spend",
    is_flag=True,
    help=(
        "Do not register the credit-spending generate tools (image AND video "
        "— image generation is only empirically free). Connected agents "
        "cannot see them in tools/list. Also settable via GFLOW_MCP_NO_SPEND=1."
    ),
)


def _activate_no_spend(no_spend: bool) -> None:
    if no_spend:
        os.environ["GFLOW_MCP_NO_SPEND"] = "1"
    from gflow_cli.mcp.server import no_spend_active  # noqa: PLC0415 - server's own reader

    if no_spend_active():
        sys.stderr.write("[gflow] no-spend mode: generate tools not registered\n")


@_spends_credits(False)
@mcp.command("run")
@click.option(
    "--profile",
    default=None,
    envvar="GFLOW_CLI_PROFILE",
    help=(
        "Profile to use for generation tools. "
        "Defaults to the profile set as default (gflow auth use <name>). "
        "Can also be set via the GFLOW_CLI_PROFILE environment variable."
    ),
)
@_no_spend_option
def mcp_run(profile: str | None, no_spend: bool) -> None:
    """Start the MCP server over stdio transport.

    Use this with Claude Desktop, Cursor, or other MCP-aware clients.
    The server communicates via stdin/stdout JSON-RPC.

    The server auto-selects your default profile (set via `gflow auth use`).
    Pass --profile or set GFLOW_CLI_PROFILE to pin a specific profile.

    \b
    Configuration example (claude_desktop_config.json):
      {
        "mcpServers": {
          "gflow": {
            "command": "gflow",
            "args": ["mcp", "run"]
          }
        }
      }
    """
    from gflow_cli.mcp.server import main_stdio

    # Pin the profile for all tool calls in this server process.
    # _resolve_and_validate_profile() in tools.py reads GFLOW_CLI_PROFILE.
    if profile:
        os.environ["GFLOW_CLI_PROFILE"] = profile
        sys.stderr.write(f"[gflow] MCP server using profile: {profile}\n")

    _activate_no_spend(no_spend)
    main_stdio()


@_spends_credits(False)
@mcp.command("setup")
@click.option(
    "--target",
    type=click.Choice(["claude-desktop", "cursor", "vscode"]),
    default="claude-desktop",
    help="Target IDE/agent to configure.",
)
def mcp_setup(target: str) -> None:
    """Auto-configure the gflow MCP server for a supported IDE/agent.

    Merges the server entry into the target's config file (existing content
    is preserved; a pre-existing file is backed up as <name>.gflow-backup).
    """
    from gflow_cli import telemetry
    from gflow_cli.errors import ConfigurationError
    from gflow_cli.mcp import setup as setup_mod

    con = _console()
    try:
        path, changed = setup_mod.apply(target)
    except ConfigurationError as exc:
        con.print(f"[red]{ConfigurationError.title}:[/red] {_escape(str(exc.detail or exc))}")
        con.print(
            "[dim]Fix (or move away) the existing config file and re-run "
            "gflow mcp setup — it never overwrites a file it cannot parse.[/dim]"
        )
        sys.exit(11)
    except OSError as exc:
        # Read-only/locked config file, permission problems, disk errors.
        con.print(
            f"[red]Could not write the client config:[/red] "
            f"{type(exc).__name__}: {_escape(str(exc))}"
        )
        sys.exit(11)
    if changed:
        con.print(f"[green]gflow MCP server configured for {target}.[/green]")
        con.print(f"  config: {path}")
        con.print(f"[dim]Restart {target} to load the server.[/dim]")
    else:
        con.print(
            f"[green]Already configured[/green] — an existing gflow entry in {path} "
            "was left untouched."
        )
    telemetry.maybe_show_notice()


# --- serve ------------------------------------------------------------------


@_spends_credits(False)
@main.command()
@click.option("--port", default=8000, show_default=True, help="Port to bind the daemon to.")
@click.option(
    "--host",
    default="127.0.0.1",
    show_default=True,
    help=(
        "Host to bind. Use 0.0.0.0 with caution (requires GFLOW_DAEMON_TOKEN, "
        "which every request must then present as 'Authorization: Bearer <token>')."
    ),
)
@click.option("--profile", default=None, help="Profile for the background worker.")
@click.option(
    "--transport",
    type=click.Choice(["http", "sse"]),
    default="http",
    show_default=True,
    help="MCP HTTP transport. 'sse' is deprecated by the MCP 2026-07-28 spec.",
)
@_no_spend_option
def serve(port: int, host: str, profile: str | None, transport: str, no_spend: bool) -> None:
    """Start the gflow MCP server over HTTP.

    \b
    Foundation for Gflow Studio and external API consumers:
      • MCP Streamable HTTP at /mcp — the current spec transport (default)
      • MCP-SSE at /sse — DEPRECATED (--transport sse), one cycle only
      • REST /api/v1/* — CRUD + generation queue (planned)
      • Background FlowWorker — sequential generation (planned)

    \b
    Auth: when GFLOW_DAEMON_TOKEN (or GFLOW_CLI_DAEMON_TOKEN) is set, EVERY
    request must carry 'Authorization: Bearer <token>' or it is answered 401.
    A non-loopback --host requires the token and is refused without one; a
    loopback bind with no token serves unauthenticated requests, as before.

    \b
    Example:
      gflow serve --port 8000
      gflow serve --transport sse --port 8000   # deprecated transport
      gflow serve --host 0.0.0.0 --port 8000  # requires GFLOW_DAEMON_TOKEN
    """
    from gflow_cli.config import get_settings

    _activate_no_spend(no_spend)
    if profile:
        os.environ["GFLOW_CLI_PROFILE"] = profile
        sys.stderr.write(f"[gflow] server using profile: {profile}\n")

    con = _console()
    if host != "127.0.0.1":
        token = get_settings().daemon_token if hasattr(get_settings(), "daemon_token") else None
        if not token:
            con.print(
                "[red]Error:[/red] Binding to a non-localhost address requires "
                "[bold]GFLOW_DAEMON_TOKEN[/bold] to be set.\n"
                "[dim]Set it in .env (CWD or $GFLOW_CLI_HOME) or as an environment variable.[/dim]"
            )
            sys.exit(11)

    if transport == "sse":
        con.print(
            f"\n[bold]🎬 gflow daemon[/bold] starting on [cyan]{host}:{port}[/cyan]\n"
            f"  MCP-SSE: [cyan]http://{host}:{port}/sse[/cyan]\n"
            "[yellow]Warning:[/yellow] HTTP+SSE is deprecated by the MCP 2026-07-28 spec.\n"
            "[dim]Drop --transport sse to serve Streamable HTTP at /mcp instead.[/dim]\n"
        )

        from gflow_cli.mcp.server import main_sse

        main_sse(host=host, port=port)
        return

    from gflow_cli.mcp.server import HTTP_PATH, main_http

    con.print(
        f"\n[bold]🎬 gflow daemon[/bold] starting on [cyan]{host}:{port}[/cyan]\n"
        f"  MCP (Streamable HTTP): [cyan]http://{host}:{port}{HTTP_PATH}[/cyan]\n"
    )

    main_http(host=host, port=port)


if __name__ == "__main__":
    main()

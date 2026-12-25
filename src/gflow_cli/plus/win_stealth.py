"""Windows taskbar stealth helper for off-screen headed Chrome windows.

Google Flow's reCAPTCHA Enterprise rejects headless browsers, so gflow launches
real headed Chrome placed off-screen (``--window-position=-30000,-30000``). On
Windows, off-screen ``WS_EX_APPWINDOW`` windows still occupy taskbar buttons
and flash orange/red on focus events.

This module strips ``WS_EX_APPWINDOW`` and adds ``WS_EX_TOOLWINDOW`` ONLY on
non-minimized top-level ``Chrome_WidgetWin_1`` windows belonging to Chrome/Chromium
whose coordinates are already off-screen (``left <= -10000`` or ``top <= -10000``),
leaving the user's own visible or minimized Chrome and Electron windows completely
untouched. The window stays ``WS_VISIBLE`` (shown with ``SW_SHOWNOACTIVATE``), so
Chromium rendering and reCAPTCHA behave identically while taskbar icons disappear
completely.

Controlled by ``GFLOW_PLUS_HIDE_TASKBAR`` (default ``1`` / enabled on Windows).
Non-Windows platforms are a clean no-op.
"""

from __future__ import annotations

import asyncio
import contextlib
import ctypes
import os
import sys
import threading
import weakref
from collections.abc import AsyncGenerator
from ctypes import wintypes
from typing import Any

import structlog

log = structlog.get_logger(__name__)

_OFFSCREEN_THRESHOLD = -10000
_GWL_EXSTYLE = -20
_GW_OWNER = 4
_WS_EX_TOOLWINDOW = 0x00000080
_WS_EX_APPWINDOW = 0x00040000
_SW_HIDE = 0
_SW_SHOWNOACTIVATE = 4
_FLASHW_STOP = 0
_PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
_ALLOWED_PROCESS_NAMES = frozenset({"chrome.exe", "chromium.exe"})


def is_stealth_enabled() -> bool:
    """True when Windows taskbar hiding is active."""
    if sys.platform != "win32":
        return False
    raw = os.environ.get("GFLOW_PLUS_HIDE_TASKBAR", "1").strip().lower()
    return raw not in ("0", "false", "off", "no", "n")


def is_offscreen_rect(left: int, top: int) -> bool:
    """True when a window sits at gflow's off-screen launch coordinates."""
    return left <= _OFFSCREEN_THRESHOLD or top <= _OFFSCREEN_THRESHOLD


def is_allowed_process_image(image_path: str) -> bool:
    """True only for Chrome/Chromium executables (never Electron apps like TencentDocs)."""
    return os.path.basename(image_path.replace("\\", "/")).lower() in _ALLOWED_PROCESS_NAMES


def compute_stealth_exstyle(current_exstyle: int) -> int:
    """Return extended window style that removes a window from the taskbar."""
    return (current_exstyle | _WS_EX_TOOLWINDOW) & ~_WS_EX_APPWINDOW


def find_leaked_owned_popups(
    windows: list[tuple[int, int, int, int]],
    offscreen_owners: set[int],
) -> list[int]:
    """Return HWNDs of on-screen Chrome popups owned by an off-screen Chrome window.

    Chrome clamps owned bubble dialogs (e.g. "Translate this page?", save-password,
    restore-pages) back onto the visible desktop work area even when the owning
    browser window is placed at ``-30000,-30000``. Each tuple in ``windows`` is
    ``(hwnd, owner_hwnd, left, top)``.
    """
    return [
        hwnd
        for hwnd, owner, left, top in windows
        if owner in offscreen_owners
        and hwnd not in offscreen_owners
        and not is_offscreen_rect(left, top)
    ]


def hide_offscreen_chrome_windows() -> int:
    """Hide taskbar entries for off-screen Chrome windows on Windows.

    Returns the number of windows transitioned into taskbar-hidden tool-window
    mode. Safe no-op on non-Windows platforms.
    """
    if not is_stealth_enabled():
        return 0
    return _win32_hide_offscreen_chrome()


class _FLASHWINFO(ctypes.Structure):
    _fields_ = [
        ("cbSize", wintypes.UINT),
        ("hwnd", wintypes.HWND),
        ("dwFlags", wintypes.DWORD),
        ("uCount", wintypes.UINT),
        ("dwTimeout", wintypes.DWORD),
    ]


def _get_window_process_image(user32: Any, kernel32: Any, hwnd: int) -> str | None:
    """Return full executable path for ``hwnd``'s owning process, or ``None``."""
    pid = wintypes.DWORD(0)
    user32.GetWindowThreadProcessId(hwnd, ctypes.byref(pid))
    if pid.value == 0:
        return None
    handle = kernel32.OpenProcess(_PROCESS_QUERY_LIMITED_INFORMATION, False, pid.value)
    if not handle:
        return None
    try:
        buf = ctypes.create_unicode_buffer(1024)
        size = wintypes.DWORD(len(buf))
        if not kernel32.QueryFullProcessImageNameW(handle, 0, buf, ctypes.byref(size)):
            return None
        return buf.value
    finally:
        kernel32.CloseHandle(handle)


def _read_chrome_window(user32: Any, kernel32: Any, hwnd: int) -> tuple[int, int, int, int] | None:
    if not user32.IsWindowVisible(hwnd):
        return None
    # Minimized Windows apps report GetWindowRect == (-32000, -32000) while
    # remaining WS_VISIBLE; never hide minimized user windows.
    if user32.IsIconic(hwnd):
        return None
    class_buf = ctypes.create_unicode_buffer(64)
    user32.GetClassNameW(hwnd, class_buf, 64)
    if class_buf.value != "Chrome_WidgetWin_1":
        return None

    image_path = _get_window_process_image(user32, kernel32, hwnd)
    if not image_path or not is_allowed_process_image(image_path):
        return None

    rect = wintypes.RECT()
    if not user32.GetWindowRect(hwnd, ctypes.byref(rect)):
        return None
    owner = int(user32.GetWindow(hwnd, _GW_OWNER) or 0)
    return int(hwnd), owner, int(rect.left), int(rect.top)


_WIN32_LOCK = threading.Lock()
_win32_apis: tuple[Any, Any] | None = None

_KERNEL32_SIGS: tuple[tuple[str, list[Any], Any], ...] = (
    ("OpenProcess", [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD], wintypes.HANDLE),
    (
        "QueryFullProcessImageNameW",
        [wintypes.HANDLE, wintypes.DWORD, wintypes.LPWSTR, ctypes.POINTER(wintypes.DWORD)],
        wintypes.BOOL,
    ),
    ("CloseHandle", [wintypes.HANDLE], wintypes.BOOL),
)
_USER32_SIGS: tuple[tuple[str, list[Any], Any], ...] = (
    ("GetWindowLongPtrW", [wintypes.HWND, ctypes.c_int], ctypes.c_ssize_t),
    ("SetWindowLongPtrW", [wintypes.HWND, ctypes.c_int, ctypes.c_ssize_t], ctypes.c_ssize_t),
    ("GetWindow", [wintypes.HWND, wintypes.UINT], wintypes.HWND),
    ("GetWindowThreadProcessId", [wintypes.HWND, ctypes.POINTER(wintypes.DWORD)], wintypes.DWORD),
    ("IsWindowVisible", [wintypes.HWND], wintypes.BOOL),
    ("IsIconic", [wintypes.HWND], wintypes.BOOL),
    ("GetClassNameW", [wintypes.HWND, wintypes.LPWSTR, ctypes.c_int], ctypes.c_int),
    ("GetWindowRect", [wintypes.HWND, ctypes.POINTER(wintypes.RECT)], wintypes.BOOL),
    ("ShowWindow", [wintypes.HWND, ctypes.c_int], wintypes.BOOL),
    ("FlashWindowEx", [ctypes.POINTER(_FLASHWINFO)], wintypes.BOOL),
)


def _bind_sigs(dll: Any, sigs: tuple[tuple[str, list[Any], Any], ...]) -> None:
    for name, argtypes, restype in sigs:
        fn = getattr(dll, name)
        fn.argtypes = argtypes
        fn.restype = restype


def _get_win32_apis() -> tuple[Any, Any]:
    """Configure and cache ``(user32, kernel32)`` ctypes signatures once (Win64-safe)."""
    global _win32_apis
    if _win32_apis is not None:
        return _win32_apis
    if sys.platform != "win32":
        raise RuntimeError("Win32 APIs are only available on Windows")
    with _WIN32_LOCK:
        if _win32_apis is not None:
            return _win32_apis
        user32: Any = ctypes.windll.user32
        kernel32: Any = ctypes.windll.kernel32
        _bind_sigs(kernel32, _KERNEL32_SIGS)
        _bind_sigs(user32, _USER32_SIGS)
        _win32_apis = (user32, kernel32)
        return _win32_apis


def _win32_hide_offscreen_chrome() -> int:
    if sys.platform != "win32":
        return 0
    user32, kernel32 = _get_win32_apis()
    hidden_count = 0
    chrome_windows: list[tuple[int, int, int, int]] = []
    offscreen_owners: set[int] = set()
    enum_proc_type = ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM)

    def _callback(hwnd: int, _lparam: int) -> bool:
        window = _read_chrome_window(user32, kernel32, hwnd)
        if window is not None:
            chrome_windows.append(window)
            if is_offscreen_rect(window[2], window[3]):
                offscreen_owners.add(hwnd)
        return True

    try:
        user32.EnumWindows(enum_proc_type(_callback), 0)
        for hwnd in offscreen_owners:
            cur_style = int(user32.GetWindowLongPtrW(hwnd, _GWL_EXSTYLE))
            new_style = compute_stealth_exstyle(cur_style)
            if new_style != cur_style:
                # Windows Explorer only drops the taskbar button when the window
                # briefly hides while WS_EX_TOOLWINDOW is applied, then re-shows
                # without stealing focus (SW_SHOWNOACTIVATE).
                user32.ShowWindow(hwnd, _SW_HIDE)
                user32.SetWindowLongPtrW(hwnd, _GWL_EXSTYLE, new_style)
                user32.ShowWindow(hwnd, _SW_SHOWNOACTIVATE)
                hidden_count += 1

            flash = _FLASHWINFO(
                cbSize=ctypes.sizeof(_FLASHWINFO),
                hwnd=hwnd,
                dwFlags=_FLASHW_STOP,
                uCount=0,
                dwTimeout=0,
            )
            user32.FlashWindowEx(ctypes.byref(flash))

        for popup_hwnd in find_leaked_owned_popups(chrome_windows, offscreen_owners):
            user32.ShowWindow(popup_hwnd, _SW_HIDE)
            hidden_count += 1
    except Exception as exc:
        log.debug("plus.win_stealth.enum_failed", exc_info=exc)
    return hidden_count


class _StealthWatcher:
    """One ref-counted background taskbar watcher per asyncio event loop."""

    def __init__(self) -> None:
        self.refcount = 0
        self.poll_interval_s = 0.25
        self.task: asyncio.Task[None] | None = None
        self.stop = asyncio.Event()

    async def _watch(self) -> None:
        while not self.stop.is_set():
            await asyncio.to_thread(hide_offscreen_chrome_windows)
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=self.poll_interval_s)
            except TimeoutError:
                continue

    def acquire(self, poll_interval_s: float) -> None:
        self.refcount += 1
        if self.refcount == 1:
            self.poll_interval_s = poll_interval_s
            self.stop = asyncio.Event()
            self.task = asyncio.create_task(self._watch(), name="gflow-plus-win-stealth")
        else:
            self.poll_interval_s = min(self.poll_interval_s, poll_interval_s)

    async def release(self) -> None:
        self.refcount = max(0, self.refcount - 1)
        if self.refcount > 0:
            return
        self.stop.set()
        task, self.task = self.task, None
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


_WATCHERS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _StealthWatcher] = (
    weakref.WeakKeyDictionary()
)


@contextlib.asynccontextmanager
async def taskbar_stealth_guard(*, poll_interval_s: float = 0.25) -> AsyncGenerator[None, None]:
    """Ref-counted shared background watcher that hides newly launched off-screen Chrome windows."""
    if not is_stealth_enabled():
        yield
        return

    loop = asyncio.get_running_loop()
    watcher = _WATCHERS.get(loop)
    if watcher is None:
        watcher = _StealthWatcher()
        _WATCHERS[loop] = watcher
    watcher.acquire(poll_interval_s)
    try:
        yield
    finally:
        await watcher.release()

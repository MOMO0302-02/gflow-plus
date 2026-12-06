"""An ``@`` mention waits for what it needs, never longer than the fixed sleep it replaced.

The mention slept 1.8 s after ``@``, 2.2 s after the query and 2.5 s after Enter. Each
sleep is now a poll capped at that sleep. The fake keeps a virtual clock advanced only by
``wait_for_timeout``, so a test reads exactly how long the mention waited, and when.
"""

from __future__ import annotations

from typing import Any

import pytest

from gflow_cli.api.transports import _mc_mention_wait as mw
from gflow_cli.api.transports._mc_common import (
    MENTION_COMMIT_MS,
    MENTION_PICKER_OPEN_MS,
    MENTION_SEARCH_MS,
    MENTION_SETTLE_MS,
    PICKER_OPTION,
)

pytestmark = pytest.mark.anyio

NEVER = 10**9


class _Keyboard:
    def __init__(self, page: _ClockPage) -> None:
        self.page = page

    async def type(self, text: str, **_: Any) -> None:
        self.page.log.append((self.page.now, text))
        if text == "@":
            self.page.at_typed = self.page.now
        elif text != " ":
            self.page.query_typed = self.page.now

    async def press(self, key: str) -> None:
        self.page.log.append((self.page.now, f"<{key}>"))
        if key == "Enter":
            self.page.enter_at = self.page.now


class _Loc:
    def __init__(self, page: _ClockPage, css: str) -> None:
        self.page, self.css = page, css

    @property
    def first(self) -> _Loc:
        return self

    async def click(self, **_: Any) -> None:
        return None

    async def all_text_contents(self) -> list[str]:
        return list(self.page.options())


class _ClockPage:
    """Flow's picker on a clock: each event happens a set time after what triggers it."""

    def __init__(
        self,
        *,
        picker_after: int = 300,
        answer_after: int = 500,
        reflow_after: int | None = None,
        chip_after: int = 200,
    ) -> None:
        self.now = 0
        self.picker_after = picker_after
        self.answer_after = answer_after
        #: The options change once more this long after the answer (a late re-render).
        self.reflow_after = reflow_after
        self.chip_after = chip_after
        self.at_typed: int | None = None
        self.query_typed: int | None = None
        self.mark: int | None = None
        self.enter_at: int | None = None
        self.chips: list[dict[str, str]] = []
        self.log: list[tuple[int, str]] = []
        self.option_reads: list[int] = []
        self.keyboard = _Keyboard(self)

    def locator(self, css: str) -> _Loc:
        return _Loc(self, css)

    async def wait_for_timeout(self, ms: float) -> None:
        self.now += int(ms)
        if self.enter_at is not None and self.now - self.enter_at >= self.chip_after:
            if len(self.chips) < 1:
                self.chips.append({"text": "x", "entity_id": "", "reference_type": "media"})

    def _answered(self) -> bool:
        return self.mark is not None and self.now - self.mark >= self.answer_after

    def options(self) -> list[str]:
        if not self._answered():
            return ["recent-1", "recent-2"]  # what `@` alone lists, before the search
        assert self.mark is not None
        late = self.reflow_after is not None and (
            self.now - self.mark >= self.answer_after + self.reflow_after
        )
        return ["final"] if late else ["first-render"]

    async def evaluate(self, script: str, arg: Any = None) -> Any:
        if script == mw._SEARCH_WATCH_JS:  # noqa: SLF001
            self.mark = None
            return None
        if script == mw._SEARCH_MARK_JS:  # noqa: SLF001
            self.mark = self.now
            return None
        if script == mw._SEARCH_ANSWERED_JS:  # noqa: SLF001
            return self._answered()
        if script == mw._PICKER_OPEN_JS:  # noqa: SLF001
            return self.at_typed is not None and self.now - self.at_typed >= self.picker_after
        if script == mw._OPTIONS_SIG_JS:  # noqa: SLF001
            assert arg == [PICKER_OPTION]
            return "\n".join(self.options())
        if arg == PICKER_OPTION:
            self.option_reads.append(self.now)
            return ["tok"]
        return [dict(c) for c in self.chips]


async def _read_chips(page: Any) -> list[dict[str, str]]:
    return list(page.chips)


async def test_the_query_is_typed_once_the_picker_is_open_not_after_the_old_sleep() -> None:
    page = _ClockPage(picker_after=300)
    await mw.type_mention_query(page, "cup", delay=15)  # type: ignore[arg-type]
    assert page.query_typed == 300 + MENTION_SETTLE_MS


async def test_a_picker_that_never_shows_waits_exactly_the_old_sleep() -> None:
    page = _ClockPage(picker_after=NEVER)
    await mw.type_mention_query(page, "cup", delay=15)  # type: ignore[arg-type]
    assert page.query_typed == MENTION_PICKER_OPEN_MS


async def test_the_options_are_read_once_the_search_answered_and_they_hold_still() -> None:
    page = _ClockPage(picker_after=0, answer_after=500)
    await mw.type_mention_query(page, "cup", delay=15)  # type: ignore[arg-type]
    assert page.query_typed is not None
    waited = page.now - page.query_typed
    # Answered at 500 ms, then two more polls with the same options.
    assert 500 + mw.SEARCH_STABLE_POLLS * mw.MENTION_POLL_MS <= waited < MENTION_SEARCH_MS
    assert page.options() == ["first-render"]


async def test_options_that_re_render_after_the_answer_are_waited_out() -> None:
    page = _ClockPage(picker_after=0, answer_after=300, reflow_after=150)
    await mw.type_mention_query(page, "cup", delay=15)  # type: ignore[arg-type]
    assert page.options() == ["final"]


async def test_a_search_that_never_answers_waits_exactly_the_old_sleep() -> None:
    """A search answered from a cache, or a renamed rpc: the old timing, then the old read."""
    page = _ClockPage(picker_after=0, answer_after=NEVER)
    await mw.type_mention_query(page, "cup", delay=15)  # type: ignore[arg-type]
    assert page.query_typed is not None
    assert page.now - page.query_typed == MENTION_SEARCH_MS


async def test_a_prefix_search_answered_before_the_query_was_complete_does_not_count() -> None:
    """The mark is taken after the last keystroke; only a search started after it counts."""
    page = _ClockPage(picker_after=0, answer_after=NEVER)
    await page.evaluate(mw._SEARCH_WATCH_JS)  # noqa: SLF001
    assert not await page.evaluate(mw._SEARCH_ANSWERED_JS)  # noqa: SLF001


async def test_the_chip_wait_ends_when_the_chip_lands() -> None:
    page = _ClockPage(chip_after=200)
    page.enter_at = 0
    await mw.await_chips(page, _read_chips, 1)  # type: ignore[arg-type]
    assert page.now == 200 + MENTION_SETTLE_MS


async def test_a_chip_that_never_lands_waits_exactly_the_old_sleep() -> None:
    page = _ClockPage(chip_after=NEVER)
    page.enter_at = 0
    await mw.await_chips(page, _read_chips, 1)  # type: ignore[arg-type]
    assert page.now == MENTION_COMMIT_MS


async def test_a_condition_met_at_the_cap_adds_no_settle_past_it() -> None:
    page = _ClockPage(chip_after=MENTION_COMMIT_MS)
    page.enter_at = 0
    await mw.await_chips(page, _read_chips, 1)  # type: ignore[arg-type]
    assert page.now == MENTION_COMMIT_MS


async def test_a_mention_by_token_takes_a_fraction_of_the_old_six_and_a_half_seconds() -> None:
    from gflow_cli.api.transports.migrated_composer import MigratedComposer

    page = _ClockPage(picker_after=300, answer_after=500, chip_after=200)
    await MigratedComposer()._mention_by_token(page, "cup", "tok", "m1", expect_chips=1)  # type: ignore[arg-type]  # noqa: SLF001
    assert len(page.chips) == 1
    old = MENTION_PICKER_OPEN_MS + MENTION_SEARCH_MS + MENTION_COMMIT_MS
    assert page.now < old / 2

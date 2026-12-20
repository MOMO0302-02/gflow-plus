"""The generate-sounds use case with a fake generator (#1797)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from gflow_cli.errors import (
    ConfigurationError,
    CreditCapExceededError,
    GFlowError,
    NetworkError,
    ProviderCreditsError,
)
from gflow_cli.services.sound_generation import (
    generate_sounds,
    generate_sounds_until_cancelled,
    is_free_source,
    load_sound_plan,
)
from gflow_cli.services.sound_plan import Cost, Provenance, Sound
from gflow_cli.services.speech_ports import GeneratedSound


@dataclass
class FakeGenerator:
    """Charges 10 per second; ``fail`` maps a sound id to the error its request raises."""

    fail: dict[str, GFlowError] = field(default_factory=dict[str, GFlowError])
    report_cost: bool = True
    overcharge: int = 0  # added to the charge the reply reports, above the estimate
    variant: str = ""  # appended to the bytes, so two takes of one sound can differ
    source: str = "elevenlabs"
    made: list[str] = field(default_factory=list[str])

    def check(self, sound: Sound) -> None:
        if sound.seconds > 30:
            raise ConfigurationError(f"{sound.id}: too long", charged="no")

    def expected_cost(self, sound: Sound) -> int:
        return 0 if self.source == "openverse" else round(sound.seconds * 10)

    def generate(self, sound: Sound) -> GeneratedSound:
        if sound.id in self.fail:
            raise self.fail[sound.id]
        self.made.append(sound.id)
        return GeneratedSound(
            f"audio:{sound.id}{self.variant}".encode(),
            Provenance(
                source=self.source,
                prompt=sound.prompt,
                licence="terms",
                attribution="",
                cost=(
                    Cost(self.expected_cost(sound) + self.overcharge, "credits")
                    if self.report_cost
                    else None
                ),
                requested_seconds=sound.seconds,
                delivered_seconds=sound.seconds,
                public_url=None,
            ),
        )


def _write_plan(tmp_path: Path, *sounds: tuple[str, float], out: str = "sounds") -> Path:
    body = f'out = "{out}"\n' + "".join(
        f'[[sounds]]\nid = "{sid}"\nprompt = "{sid} sound"\nseconds = {secs}\n'
        for sid, secs in sounds
    )
    plan = tmp_path / "sounds.toml"
    plan.write_text(body, encoding="utf-8")
    return plan


def _statuses(report: Any) -> dict[str, str]:
    return {o.sound.id: o.status for o in report.outcomes}


def _manifest(plan: Path) -> dict[str, Any]:
    return json.loads((plan.parent / "sounds" / "manifest.json").read_text(encoding="utf-8"))


def test_every_sound_is_made_written_and_recorded(tmp_path: Path) -> None:
    plan = _write_plan(tmp_path, ("door", 2), ("wind", 3))
    progress: list[str] = []
    report = generate_sounds(plan, generator=FakeGenerator(), progress=progress.append)
    assert _statuses(report) == {"door": "made", "wind": "made"}
    assert (tmp_path / "sounds" / "door.mp3").read_bytes() == b"audio:door"
    assert report.spent == 50
    assert report.halted is None
    assert len(progress) == 2 and "door" in progress[0]
    manifest = _manifest(plan)
    door = manifest["sounds"]["door"]
    assert door["status"] == "made"
    assert door["file"] == "door.mp3"
    assert door["cost"] == {"amount": 20, "unit": "credits"}
    assert door["requested_seconds"] == door["delivered_seconds"] == 2.0
    assert manifest["last_run_spent"] == 50
    assert not list((tmp_path / "sounds").glob("*.tmp"))


def test_only_a_made_sound_with_a_reported_cost_shows_a_cost_in_its_progress_line(
    tmp_path: Path,
) -> None:
    plan = _write_plan(tmp_path, ("door", 2))
    made: list[str] = []
    generate_sounds(plan, generator=FakeGenerator(), progress=made.append)
    kept: list[str] = []
    generate_sounds(plan, generator=FakeGenerator(), progress=kept.append)
    unpriced: list[str] = []
    generate_sounds(
        plan, generator=FakeGenerator(report_cost=False), force=True, progress=unpriced.append
    )
    assert made == ["made    door.mp3 (2 s), 20 credits"]
    assert kept == ["kept    door.mp3 (2 s)"]
    assert unpriced == ["made    door.mp3 (2 s)"]


def test_an_existing_file_is_kept_with_its_earlier_record(tmp_path: Path) -> None:
    plan = _write_plan(tmp_path, ("door", 2), ("wind", 3))
    generate_sounds(plan, generator=FakeGenerator())
    generator = FakeGenerator()
    report = generate_sounds(plan, generator=generator)
    assert _statuses(report) == {"door": "kept", "wind": "kept"}
    assert generator.made == []
    door = _manifest(plan)["sounds"]["door"]
    assert door["status"] == "kept"
    assert door["cost"] == {"amount": 20, "unit": "credits"}


def test_force_regenerates_an_existing_file(tmp_path: Path) -> None:
    plan = _write_plan(tmp_path, ("door", 2))
    (tmp_path / "sounds").mkdir()
    (tmp_path / "sounds" / "door.mp3").write_bytes(b"old")
    report = generate_sounds(plan, generator=FakeGenerator(), force=True)
    assert _statuses(report) == {"door": "made"}
    assert (tmp_path / "sounds" / "door.mp3").read_bytes() == b"audio:door"


def test_a_dry_run_makes_no_request_and_writes_nothing(tmp_path: Path) -> None:
    plan = _write_plan(tmp_path, ("door", 2), ("wind", 3))
    generator = FakeGenerator()
    report = generate_sounds(plan, generator=generator, dry_run=True)
    assert _statuses(report) == {"door": "planned", "wind": "planned"}
    assert generator.made == []
    assert report.seconds == 5.0
    assert report.expected_cost == 50
    assert not (tmp_path / "sounds").exists()
    payload = report.payload()
    assert payload["status"] == "ok"
    assert payload["manifest"] is None
    assert payload["sounds"][0]["status"] == "planned"


def test_a_dry_run_still_checks_the_provider_limits(tmp_path: Path) -> None:
    plan = _write_plan(tmp_path, ("door", 2), ("storm", 45))
    with pytest.raises(ConfigurationError, match="storm"):
        generate_sounds(plan, generator=FakeGenerator(), dry_run=True)


def test_provider_limits_are_checked_before_the_first_request(tmp_path: Path) -> None:
    plan = _write_plan(tmp_path, ("door", 2), ("storm", 45))
    generator = FakeGenerator()
    with pytest.raises(ConfigurationError):
        generate_sounds(plan, generator=generator)
    assert generator.made == []


def test_the_cap_halts_before_the_request_that_would_exceed_it(tmp_path: Path) -> None:
    plan = _write_plan(tmp_path, ("door", 2), ("wind", 3), ("rain", 1))
    generator = FakeGenerator()
    report = generate_sounds(plan, generator=generator, max_credits=30)
    assert _statuses(report) == {"door": "made", "wind": "skipped", "rain": "skipped"}
    assert isinstance(report.halted, CreditCapExceededError)
    assert report.halted.quoted == 50
    assert report.halted.max_credits == 30
    assert generator.made == ["door"]
    assert report.payload()["status"] == "fail"
    assert _manifest(plan)["sounds"]["wind"]["status"] == "skipped"


def test_a_cap_equal_to_the_cost_lets_the_sound_through(tmp_path: Path) -> None:
    plan = _write_plan(tmp_path, ("door", 2))
    report = generate_sounds(plan, generator=FakeGenerator(), max_credits=20)
    assert _statuses(report) == {"door": "made"}


def test_an_unknown_charge_under_a_cap_stops_the_run_before_the_next_request(
    tmp_path: Path,
) -> None:
    from gflow_cli.errors import exit_code_for

    plan = _write_plan(tmp_path, ("door", 2), ("wind", 1))
    generator = FakeGenerator(report_cost=False)
    report = generate_sounds(plan, generator=generator, max_credits=100)
    assert _statuses(report) == {"door": "made", "wind": "skipped"}
    assert generator.made == ["door"]
    assert isinstance(report.halted, CreditCapExceededError)
    assert exit_code_for(report.halted) == 45
    assert "door" in report.halted.detail and "unknown" in report.halted.detail
    assert report.spent == 0
    assert report.payload()["spent_is_lower_bound"] is True
    door = _manifest(plan)["sounds"]["door"]
    assert door["cost"] is None
    assert door["estimated_cost"] == 20
    assert (tmp_path / "sounds" / "door.mp3").read_bytes() == b"audio:door"


def test_an_unknown_charge_under_a_cap_does_not_stop_a_later_free_sound(
    tmp_path: Path,
) -> None:
    plan = tmp_path / "sounds.toml"
    plan.write_text(
        'out = "sounds"\n'
        '[[sounds]]\nid = "door"\nprompt = "door sound"\nseconds = 2\n'
        '[[sounds]]\nid = "wind"\nprompt = "wind sound"\nseconds = 1\nsource = "openverse"\n',
        encoding="utf-8",
    )
    generator = FakeGenerator(report_cost=False)
    report = generate_sounds(plan, generator=generator, max_credits=100)
    assert _statuses(report) == {"door": "made", "wind": "made"}
    assert generator.made == ["door", "wind"]
    assert report.halted is None


def test_an_unknown_charge_without_a_cap_is_a_lower_bound_and_the_run_continues(
    tmp_path: Path,
) -> None:
    plan = _write_plan(tmp_path, ("door", 2), ("wind", 1))
    generator = FakeGenerator(report_cost=False)
    report = generate_sounds(plan, generator=generator)
    assert _statuses(report) == {"door": "made", "wind": "made"}
    assert report.halted is None
    assert report.spent == 0
    assert report.payload()["spent_is_lower_bound"] is True
    assert generate_sounds(plan, generator=FakeGenerator()).payload()["spent_is_lower_bound"] is (
        False
    )
    wind = _manifest(plan)["sounds"]["wind"]
    assert wind["status"] == "kept"
    assert wind["cost"] is None
    assert wind["estimated_cost"] == 10


@pytest.mark.parametrize(
    "error",
    [
        ConfigurationError("bad key", charged="no"),
        ProviderCreditsError("quota"),
        NetworkError("down", charged="maybe"),
    ],
)
def test_a_refusal_halts_the_run(tmp_path: Path, error: GFlowError) -> None:
    plan = _write_plan(tmp_path, ("door", 2), ("wind", 3), ("rain", 1))
    generator = FakeGenerator(fail={"wind": error})
    report = generate_sounds(plan, generator=generator)
    assert _statuses(report) == {"door": "made", "wind": "failed", "rain": "skipped"}
    assert report.halted is error
    assert generator.made == ["door"]
    manifest = _manifest(plan)
    assert manifest["sounds"]["wind"]["status"] == "failed"
    assert manifest["sounds"]["wind"]["error"]


def test_a_free_library_miss_fails_that_sound_only(tmp_path: Path) -> None:
    plan = tmp_path / "sounds.toml"
    plan.write_text(
        'out = "sounds"\n'
        '[[sounds]]\nid = "wind"\nprompt = "a sentence nothing matches"\nseconds = 1\n'
        'source = "openverse"\n'
        '[[sounds]]\nid = "door"\nprompt = "door sound"\nseconds = 2\n',
        encoding="utf-8",
    )
    miss = ConfigurationError("wind: Openverse has no reusable sound", charged="no")
    generator = FakeGenerator(fail={"wind": miss})
    report = generate_sounds(plan, generator=generator)
    assert _statuses(report) == {"wind": "failed", "door": "made"}
    assert generator.made == ["door"]
    assert report.halted is miss  # the run still ends in error, after the later sounds ran


@pytest.mark.parametrize("source", [["openverse"], None, 3])
def test_a_source_that_is_not_text_is_not_free(source: object) -> None:
    assert is_free_source(source) is False


def test_a_free_library_network_failure_still_halts_the_run(tmp_path: Path) -> None:
    plan = tmp_path / "sounds.toml"
    plan.write_text(
        'out = "sounds"\n'
        '[[sounds]]\nid = "wind"\nprompt = "wind"\nseconds = 1\nsource = "openverse"\n'
        '[[sounds]]\nid = "door"\nprompt = "door sound"\nseconds = 2\n',
        encoding="utf-8",
    )
    down = NetworkError("Openverse could not be reached", charged="no")
    report = generate_sounds(plan, generator=FakeGenerator(fail={"wind": down}))
    assert _statuses(report) == {"wind": "failed", "door": "skipped"}
    assert report.halted is down


def test_records_of_sounds_outside_the_plan_are_preserved(tmp_path: Path) -> None:
    generate_sounds(_write_plan(tmp_path, ("door", 2)), generator=FakeGenerator())
    plan = _write_plan(tmp_path, ("wind", 3))
    generate_sounds(plan, generator=FakeGenerator())
    assert set(_manifest(plan)["sounds"]) == {"door", "wind"}


def test_a_corrupt_manifest_is_refused_rather_than_overwritten(tmp_path: Path) -> None:
    plan = _write_plan(tmp_path, ("door", 2))
    (tmp_path / "sounds").mkdir()
    (tmp_path / "sounds" / "manifest.json").write_text("{not json", encoding="utf-8")
    generator = FakeGenerator()
    with pytest.raises(ConfigurationError, match="manifest"):
        generate_sounds(plan, generator=generator)
    assert generator.made == []


def test_an_output_folder_outside_the_plan_folder_is_refused(tmp_path: Path) -> None:
    plan = _write_plan(tmp_path, ("door", 2), out="../elsewhere")
    with pytest.raises(ConfigurationError, match="inside the plan"):
        generate_sounds(plan, generator=FakeGenerator())


def test_a_failed_write_keeps_the_paid_bytes_and_records_the_charge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan = _write_plan(tmp_path, ("door", 2), ("wind", 1))

    real_replace = os.replace

    def refuse_sounds(source: Path, target: Path) -> None:
        if Path(target).suffix == ".mp3":
            raise PermissionError("locked by a media player")
        real_replace(source, target)

    monkeypatch.setattr("gflow_cli.services.sound_generation.os.replace", refuse_sounds)
    report = generate_sounds(plan, generator=FakeGenerator())
    assert _statuses(report) == {"door": "failed", "wind": "skipped"}
    (part,) = _parts(plan)
    assert part.read_bytes() == b"audio:door"
    assert isinstance(report.halted, ConfigurationError)
    assert report.halted.charged == "yes"
    assert part.name in report.halted.detail
    hint = report.halted.remediation_hint or ""
    assert part.name in hint
    assert "run again" not in hint
    assert report.spent == 20
    door = _manifest(plan)["sounds"]["door"]
    assert door["status"] == "failed"
    (attempt,) = door["failed_attempts"]
    assert attempt["cost"] == {"amount": 20, "unit": "credits"}
    assert attempt["prompt"] == "door sound"
    assert attempt["part"] == str(part)
    assert attempt["sha256"] == hashlib.sha256(b"audio:door").hexdigest()


def _refuse_mp3_renames(monkeypatch: pytest.MonkeyPatch) -> None:
    real_replace = os.replace

    def refuse(source: Path, target: Path) -> None:
        if Path(target).suffix == ".mp3":
            raise PermissionError("locked by a media player")
        real_replace(source, target)

    monkeypatch.setattr("gflow_cli.services.sound_generation.os.replace", refuse)


def test_a_forced_sound_whose_rename_fails_keeps_the_earlier_provenance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan = _write_plan(tmp_path, ("door", 2))
    generate_sounds(plan, generator=FakeGenerator())
    _refuse_mp3_renames(monkeypatch)
    generate_sounds(plan, generator=FakeGenerator(overcharge=5), force=True)
    sounds = tmp_path / "sounds"
    assert (sounds / "door.mp3").read_bytes() == b"audio:door"
    door = _manifest(plan)["sounds"]["door"]
    assert door["status"] == "failed"
    assert door["cost"] == {"amount": 20, "unit": "credits"}
    (attempt,) = door["failed_attempts"]
    assert attempt["cost"] == {"amount": 25, "unit": "credits"}
    assert attempt["part"] == str(_parts(plan)[0])


def test_a_failed_write_says_the_charged_sound_was_not_saved_and_removes_its_partial_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan = _write_plan(tmp_path, ("door", 2))
    sounds = tmp_path / "sounds"
    real_write = Path.write_bytes

    def refuse_sound(self: Path, data: bytes) -> int:
        if self.name.endswith(".part"):
            raise OSError("disk full")
        return real_write(self, data)

    monkeypatch.setattr(Path, "write_bytes", refuse_sound)
    report = generate_sounds(plan, generator=FakeGenerator())
    assert isinstance(report.halted, ConfigurationError)
    assert report.halted.charged == "yes"
    assert "was charged and was not saved" in report.halted.detail
    assert report.spent == 20
    assert not list(sounds.glob("*.part"))  # its own partial file is removed
    door = _manifest(plan)["sounds"]["door"]
    assert door["status"] == "failed"
    (attempt,) = door["failed_attempts"]
    assert attempt["cost"] == {"amount": 20, "unit": "credits"}
    assert attempt["part"] is None


def test_a_failed_write_of_a_free_sound_says_nothing_was_charged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan = _write_plan(tmp_path, ("door", 2))
    real_write = Path.write_bytes

    def refuse_sound(self: Path, data: bytes) -> int:
        if self.name.endswith(".part"):
            raise OSError("disk full")
        return real_write(self, data)

    monkeypatch.setattr(Path, "write_bytes", refuse_sound)
    report = generate_sounds(plan, generator=FakeGenerator(source="openverse"))
    assert isinstance(report.halted, ConfigurationError)
    assert report.halted.charged == "no"
    assert "charged" not in report.halted.detail
    assert "charged" not in (report.halted.remediation_hint or "")


def test_a_paid_source_reporting_zero_cost_keeps_paid_wording_on_write_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan = _write_plan(tmp_path, ("door", 0.04))  # elevenlabs with round(0.4) = 0 cost
    real_write = Path.write_bytes

    def refuse_sound(self: Path, data: bytes) -> int:
        if self.name.endswith(".part"):
            raise OSError("disk full")
        return real_write(self, data)

    monkeypatch.setattr(Path, "write_bytes", refuse_sound)
    report = generate_sounds(plan, generator=FakeGenerator())
    assert isinstance(report.halted, ConfigurationError)
    assert report.halted.charged == "yes"
    assert "was charged and was not saved" in report.halted.detail
    assert "charged again" in (report.halted.remediation_hint or "")


def test_resuming_a_pending_free_sound_whose_rename_fails_reports_not_charged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan = _write_plan(tmp_path, ("door", 2))
    real_replace = os.replace

    def die_before_the_rename(source: Path, target: Path) -> None:
        if Path(target).suffix == ".mp3":
            raise RuntimeError("process killed")
        real_replace(source, target)

    monkeypatch.setattr("gflow_cli.services.sound_generation.os.replace", die_before_the_rename)
    with pytest.raises(RuntimeError):
        generate_sounds(plan, generator=FakeGenerator(source="openverse"))
    _refuse_mp3_renames(monkeypatch)
    report = generate_so
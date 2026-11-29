"""Control driving a list of units through a figure IN STEP: the synchronized (barriered) dance.

Each stage is fanned out to every unit at once and then barriered -- no unit begins the next step
until all have cleared `SyncDancing`. A stage any unit fails tears the whole formation down.
"""

from __future__ import annotations

import asyncio
from typing import ClassVar

import pytest
from fakes import bare_controller, make_site

import control.controller as controller_module
from common.activities import UnitActivities
from common.canonical import CanonicalResponse, CanonicalResponse_Ok
from common.dance import dance_path

SYNC_BIT = int(UnitActivities.SyncDancing)


class FakeUnitApi:
    """Answers like units. A `sync_dancing_*` put raises `SyncDancing` for `clears_after` status
    reads, then clears it (the stage finishing). A unit whose put method matches `hang_on[host]`
    holds the flag raised forever from then on (a stage that hangs). A method in `refuse[host]` is
    answered with an error."""

    calls: ClassVar[list[tuple[str, str, dict | None]]] = []
    states: ClassVar[dict[str, str]] = {}  # opstate per host
    up_after: ClassVar[dict[str, int]] = {}
    refuse: ClassVar[dict[str, set[str]]] = {}
    clears_after: ClassVar[int] = 1
    hang_on: ClassVar[dict[str, str]] = {}  # host -> the sync method it hangs on
    hung: ClassVar[set[str]] = set()
    dancing: ClassVar[dict[str, int]] = {}  # status reads SyncDancing stays raised
    polls: ClassVar[dict[str, int]] = {}

    def __init__(self, hostname: str):
        self.hostname = hostname

    async def get(self, method: str, **kwargs) -> CanonicalResponse:
        h = self.hostname
        n = FakeUnitApi.polls[h] = FakeUnitApi.polls.get(h, 0) + 1
        started = FakeUnitApi.states.get(h) == "startedup" or (
            "startup" in [c[1] for c in FakeUnitApi.calls if c[0] == h] and n > FakeUnitApi.up_after.get(h, 0)
        )
        active = h in FakeUnitApi.hung
        if not active and FakeUnitApi.dancing.get(h, 0) > 0:
            active = True
            FakeUnitApi.dancing[h] -= 1
        return CanonicalResponse(
            value={"opstate": "startedup" if started else "shutdown", "activities": SYNC_BIT if active else 0}
        )

    async def put(self, method: str, params: dict | None = None, **kwargs) -> CanonicalResponse:
        FakeUnitApi.calls.append((self.hostname, method, params))
        if method in FakeUnitApi.refuse.get(self.hostname, set()):
            return CanonicalResponse(errors=["refused"])
        if method.startswith("sync_dancing_"):
            if FakeUnitApi.hang_on.get(self.hostname) == method:
                FakeUnitApi.hung.add(self.hostname)
            FakeUnitApi.dancing[self.hostname] = FakeUnitApi.clears_after
        return CanonicalResponse_Ok


@pytest.fixture(autouse=True)
def _fake(monkeypatch):
    FakeUnitApi.calls, FakeUnitApi.states, FakeUnitApi.polls = [], {}, {}
    FakeUnitApi.up_after, FakeUnitApi.refuse = {}, {}
    FakeUnitApi.dancing, FakeUnitApi.hang_on, FakeUnitApi.hung = {}, {}, set()
    FakeUnitApi.clears_after = 1
    monkeypatch.setattr(controller_module, "UnitApi", FakeUnitApi)
    monkeypatch.setattr(controller_module.Controller, "DANCE_POLL_SECONDS", 0.001)
    monkeypatch.setattr(controller_module.Controller, "SYNC_DANCE_STEP_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(controller_module.Controller, "SYNC_DANCE_HOME_TIMEOUT_SECONDS", 0.05)


def _controller(monkeypatch, **site_fields):
    return bare_controller(monkeypatch, [make_site(deployed_units=["mast01", "mast02", "mast03"], **site_fields)])


def _sync_dance(controller, units, **kwargs):
    return asyncio.run(controller.endpoint_units_sync_dance("ns", units, **kwargs))


def _methods(host):
    return [c[1] for c in FakeUnitApi.calls if c[0] == host and c[1].startswith("sync_dancing")]


def test_a_full_sync_dance_runs_start_every_step_and_end_per_unit(monkeypatch):
    FakeUnitApi.states = {"mast01": "startedup", "mast02": "startedup"}
    response = _sync_dance(_controller(monkeypatch), ["mast01", "mast02"], dance="waltz")

    assert response.succeeded
    assert response.value == {"mast01": "danced", "mast02": "danced"}
    expected = ["sync_dancing_start", *["sync_dancing_step"] * len(dance_path("waltz")), "sync_dancing_end"]
    assert _methods("mast01") == expected
    assert _methods("mast02") == expected


def test_the_steps_carry_the_figures_alt_az_in_order(monkeypatch):
    FakeUnitApi.states = {"mast01": "startedup"}
    _sync_dance(_controller(monkeypatch), ["mast01"], dance="waltz")

    steps = [c[2] for c in FakeUnitApi.calls if c[0] == "mast01" and c[1] == "sync_dancing_step"]
    assert steps == [{"alt": alt, "az": az} for alt, az in dance_path("waltz")]


def test_covers_is_passed_to_start_and_end(monkeypatch):
    FakeUnitApi.states = {"mast01": "startedup"}
    assert _sync_dance(_controller(monkeypatch), ["mast01"], dance="waltz", covers=True).succeeded

    starts = [c[2] for c in FakeUnitApi.calls if c[1] == "sync_dancing_start"]
    ends = [c[2] for c in FakeUnitApi.calls if c[1] == "sync_dancing_end"]
    assert starts == [{"covers": True}] and ends == [{"covers": True}]


def test_a_unit_that_refuses_a_stage_tears_the_whole_formation_down(monkeypatch):
    FakeUnitApi.states = {"mast01": "startedup", "mast02": "startedup"}
    FakeUnitApi.refuse = {"mast02": {"sync_dancing_start"}}
    response = _sync_dance(_controller(monkeypatch), ["mast01", "mast02"])

    assert response.failed
    assert "refused" in response.value["mast02"]
    assert "torn down" in response.value["mast01"]
    assert {c[0] for c in FakeUnitApi.calls if c[1] == "stop_sync_dancing"} == {"mast01", "mast02"}
    assert not [c for c in FakeUnitApi.calls if c[1] == "sync_dancing_step"]  # never got past the start


def test_a_unit_that_hangs_a_stage_times_out_and_tears_down(monkeypatch):
    FakeUnitApi.states = {"mast01": "startedup", "mast02": "startedup"}
    FakeUnitApi.hang_on = {"mast02": "sync_dancing_start"}
    response = _sync_dance(_controller(monkeypatch), ["mast01", "mast02"])

    assert response.failed
    assert "did not finish start" in response.value["mast02"]
    assert "torn down" in response.value["mast01"]
    assert {c[0] for c in FakeUnitApi.calls if c[1] == "stop_sync_dancing"} == {"mast01", "mast02"}
    assert not [c for c in FakeUnitApi.calls if c[1] == "sync_dancing_step"]


def test_no_unit_passes_a_step_until_every_unit_cleared_it(monkeypatch):
    # mast02 hangs on the FIRST step: start clears for both, then no unit is sent the second step,
    # and the formation tears down -- proving the between-steps barrier, not just the start one.
    FakeUnitApi.states = {"mast01": "startedup", "mast02": "startedup"}
    FakeUnitApi.hang_on = {"mast02": "sync_dancing_step"}
    response = _sync_dance(_controller(monkeypatch), ["mast01", "mast02"], dance="waltz")

    assert response.failed
    assert _methods("mast01") == ["sync_dancing_start", "sync_dancing_step"]  # did step 1, never step 2
    assert "did not finish step 1" in response.value["mast02"]


def test_stop_sync_dancing_goes_to_every_unit(monkeypatch):
    response = asyncio.run(_controller(monkeypatch).endpoint_units_stop_sync_dancing("ns", ["mast01", "mast02"]))

    assert response.succeeded
    assert [(c[0], c[1]) for c in FakeUnitApi.calls] == [
        ("mast01", "stop_sync_dancing"),
        ("mast02", "stop_sync_dancing"),
    ]


def test_a_wrong_name_touches_no_unit(monkeypatch):
    response = _sync_dance(
        _controller(monkeypatch, units_in_maintenance=["mast03"]), ["mast01", "mast03", "mast99"]
    )

    assert response.failed
    assert "maintenance" in response.value["mast03"] and "not deployed" in response.value["mast99"]
    assert FakeUnitApi.calls == []


def test_no_units_is_an_error(monkeypatch):
    assert _sync_dance(_controller(monkeypatch), []).failed

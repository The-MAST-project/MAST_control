"""`PlanExecution`: one worker per unit, a quorum, and the plan file as the log
(plans/control_acquisition_design.md 5, 8).

A fake `UnitApi` scripted per unit, timings in milliseconds, no network and no sleeps beyond
the polls. A unit's script is a list of statuses read in turn, the last one repeating.
"""

from __future__ import annotations

import platform
import threading
import time
from pathlib import Path
from typing import ClassVar

import pytest
import tomlkit

from common.config.site import Site
from common.models.plans import Plan, plan_to_toml
from control.execution import PlanExecution, Timing, UnitRunState, resolve_units, validate_units

ULID = "01JAD8Q4ZK7V3M2XG9T6R5N0HB"
FAST = Timing(poll_seconds=0.005, focus_seconds=0.3, unreachable_seconds=0.1, spec_poll_seconds=0.005)


def status(
    opstate="startedup",
    operational=True,
    why_not=None,
    why_busy=None,
    activities=None,
    acquisition="absent",
    guiding=False,
    **extra,
) -> dict:
    s = {
        "opstate": opstate,
        "operational": operational,
        "why_not_operational": why_not or [],
        "why_busy": {} if why_busy is None else why_busy,
        "activities_verbal": activities or [],
        "guiding": guiding,
        **extra,
    }
    if acquisition != "absent":
        s["latest"] = {"acquisition": acquisition}
    return s


def outcome(state, errors=None) -> dict:
    return {"state": state, "errors": errors or [], "started": "t"}


READY = status()
RUNNING = status(acquisition=outcome("running"))
LOCKED = status(acquisition=outcome("guiding"), activities=["Guiding"], guiding=True)


class FakeUnit:
    """A unit: `statuses` read in turn (the last repeats), PUTs recorded and answered."""

    def __init__(self, statuses, focus=None, refuse: dict | None = None, abort_fails=False, unreachable=0):
        self.statuses = list(statuses)
        self.focus = list(focus or [{"running": False, "outcome": "solved", "errors": []}])
        self.refuse = refuse or {}
        self.abort_fails = abort_fails
        self.unreachable = unreachable  # this many status reads fail first
        self.puts: list[tuple[str, dict | None]] = []
        self.timeouts: dict[str, float | None] = {}
        self.lock = threading.Lock()

    def _next(self, script):
        with self.lock:
            return script.pop(0) if len(script) > 1 else script[0]

    async def get(self, method, params=None, timeout=None):
        if method == "status" and self.unreachable:
            with self.lock:
                self.unreachable -= 1
            return {"succeeded": False, "errors": ["timeout"]}
        value = self._next(self.statuses if method == "status" else self.focus)
        if value is None:
            return {"succeeded": False, "errors": ["timeout"]}
        return {"succeeded": True, "value": value}

    async def put(self, method, params=None, json=None, timeout=None):
        with self.lock:
            self.puts.append((method, params))
            self.timeouts[method] = timeout
        if method == "abort" and self.abort_fails:
            return {"succeeded": False, "errors": ["abort refused"]}
        if method in self.refuse:
            return {"succeeded": False, "errors": [self.refuse[method]]}
        return {"succeeded": True, "value": "ok"}

    def put_methods(self) -> list[str]:
        return [m for m, _ in self.puts]


@pytest.fixture
def site() -> Site:
    return Site(
        name="ns", project="mast", controller_host="c", spec_host="s", unit_ids="1-20",
        deployed_units=["1", "2", "3", "4", "5"], units_in_maintenance=["4"],
    )  # fmt: skip


@pytest.fixture
def plans(tmp_path) -> Path:
    for folder in ("in-progress", "completed", "failed", "canceled"):
        (tmp_path / "plans" / folder).mkdir(parents=True)
    return tmp_path / "plans"


def make(plans: Path, site: Site, units: dict[str, FakeUnit], spec_api=None, **fields) -> PlanExecution:
    plan = Plan(
        **{
            "ulid": ULID,
            "target": {"ra_hours": "12:30:45", "dec_degrees": "+20:15:00"},
            "requested_units": list(units),
            "quorum": len(units),
            "timeout_to_guiding": 0.3,
            **fields,
        }
    )
    path = plans / "in-progress" / f"PLAN_{ULID}.toml"
    path.write_text(plan_to_toml(plan))
    return PlanExecution(
        Plan.from_toml_file(str(path)),
        path,
        [site],
        site,
        unit_api=lambda name: units[name],
        spec_api=spec_api,
        products_base=str(plans / "products"),
        timing=FAST,
    )


def events(execution: PlanExecution) -> list[tuple[str, list[str]]]:
    doc = tomlkit.parse(execution.toml_path.read_text()).unwrap()
    return [(e["what"], e.get("details", [])) for e in doc.get("events", [])]


def run(execution: PlanExecution) -> str:
    """Run a plan to its end. An acquisition-only plan that reaches its quorum is held until
    aborted (6.6): abort it then, as an operator would."""
    runner = threading.Thread(target=execution.run)
    runner.start()
    deadline = time.monotonic() + 5
    while not execution.wait(0.005) and time.monotonic() < deadline:
        if execution.quorum_reached and not execution._has_spectrograph():
            execution.abort()
            break
    runner.join(5)
    assert not runner.is_alive(), "the plan did not end"
    return execution.outcome


def what(execution) -> list[str]:
    return [w for w, _ in events(execution)]


class TestUnitsAndValidation:
    def test_scheduled_units_win(self, site):
        plan = Plan(target={"ra_hours": 1, "dec_degrees": 2}, requested_units=["mast01"], scheduled_units=["mast02"])
        assert resolve_units(plan, [site], site) == ["mast02"]

    def test_requested_specifiers_are_expanded_and_duplicates_dropped(self, site):
        plan = Plan(target={"ra_hours": 1, "dec_degrees": 2}, requested_units=["ns:1,3", "mast01"])
        assert resolve_units(plan, [site], site) == ["mast01", "mast03"]

    def test_any_is_every_deployed_unit_not_in_maintenance(self, site):
        plan = Plan(target={"ra_hours": 1, "dec_degrees": 2}, requested_units="any")
        assert resolve_units(plan, [site], site) == ["mast01", "mast02", "mast03", "mast05"]

    def test_undeployed_and_in_maintenance(self, site):
        assert validate_units(["mast01", "mast09", "mast04"], 1, [site]) == [
            "mast09: not deployed at any managed site",
            "mast04: in maintenance",
        ]

    def test_any_with_fewer_eligible_than_quorum_fails_at_once(self, site, plans):
        execution = make(plans, site, {}, requested_units="any", quorum=5)
        assert run(execution) == "failed"
        assert ("failed", ["quorum 5, only 4 units eligible"]) in events(execution)
        assert execution.toml_path.parent.name == "failed"


class TestOneUnit:
    def test_it_reaches_guiding_and_the_plan_completes(self, site, plans):
        unit = FakeUnit([READY, RUNNING, RUNNING, LOCKED])
        execution = make(plans, site, {"mast01": unit})

        assert run(execution) == "completed"
        assert execution.guided == ["mast01"]
        assert "start_acquisition_and_guiding" in unit.put_methods()
        params = dict(unit.puts[unit.put_methods().index("start_acquisition_and_guiding")][1])
        assert params["plan_id"] == ULID and params["skip_sky"] == "true"

    def test_the_file_moves_and_its_path_follows(self, site, plans):
        execution = make(plans, site, {"mast01": FakeUnit([READY, LOCKED])})
        run(execution)
        assert execution.toml_path == plans / "completed" / f"PLAN_{ULID}.toml"
        assert not (plans / "in-progress" / f"PLAN_{ULID}.toml").exists()
        assert what(execution) == [
            "executing",
            "unit-acquiring",
            "unit-guiding",
            "quorum-reached",
            "unit-aborted",
            "completed",
        ]

    def test_the_products_folder_is_made_recorded_and_given_the_plan(self, site, plans):
        execution = make(plans, site, {"mast01": FakeUnit([READY, LOCKED])})
        run(execution)
        root = Path(execution.products.root)
        assert root.parent == plans / "products" / f"PLAN_{ULID}"
        assert events(execution)[0] == ("executing", [f"products: {root.as_posix()}", "units: mast01", "quorum: 1"])
        assert (root / f"PLAN_{ULID}.toml").exists()

    @pytest.mark.parametrize("opstate", ["initialized", "shutdown"])
    def test_a_unit_not_up_is_left_to_start_itself(self, site, plans, opstate):
        """No `startup` from control: the unit's `start_acquisition_and_guiding` autostarts.
        Not up, `why_busy` is unknown (None), and that is not a failure."""
        unit = FakeUnit([status(opstate=opstate) | {"why_busy": None}, LOCKED])
        execution = make(plans, site, {"mast01": unit})
        assert run(execution) == "completed"
        assert unit.put_methods()[0] == "start_acquisition_and_guiding"
        assert "unit-starting-up" not in what(execution)

    def test_a_unit_not_up_but_holding_another_plan_is_busy(self, site, plans):
        held = status(opstate="shutdown") | {"why_busy": None, "plan_id": "01OTHER"}
        execution = make(plans, site, {"mast01": FakeUnit([held])})
        assert run(execution) == "failed"
        assert execution.units["mast01"].errors == ["busy: working on plan 01OTHER"]

    @pytest.mark.parametrize(
        ("script", "error"),
        [
            ([status(opstate=None)], "status: opstate not reported"),
            ([status(why_busy={"unit": ["Autofocusing"]})], "busy: unit: Autofocusing"),
            ([{**READY, "why_busy": None}], "status: busy state not reported"),
            ([READY, status()], "status: unit does not report its latest acquisition"),
            ([READY, status(acquisition=outcome("failed", ["sky: no solution"]))], "acquisition: sky: no solution"),
        ],
    )
    def test_it_fails_in_its_own_words(self, site, plans, script, error):
        execution = make(plans, site, {"mast01": FakeUnit(script)})
        assert run(execution) == "failed"
        assert execution.units["mast01"].errors == [error]
        assert ("unit-failed", [f"mast01: {error}"]) in events(execution)

    def test_a_unit_refusing_to_start_fails_in_its_words(self, site, plans):
        """Not operational is the unit's to say now, as its autostartup route's refusal."""
        refusal = "autostartup(endpoint_start_acquisition_and_guiding): started up but not operational; mount: not connected"
        unit = FakeUnit([READY], refuse={"start_acquisition_and_guiding": refusal})
        execution = make(plans, site, {"mast01": unit})
        assert run(execution) == "failed"
        assert execution.units["mast01"].errors == [f"acquisition: {refusal}"]


class TestFocusOnStar:
    def test_solved_goes_on_to_acquire(self, site, plans):
        unit = FakeUnit([READY, LOCKED], focus=[{"running": True}, {"running": False, "outcome": "solved"}])
        execution = make(plans, site, {"mast01": unit}, autofocus=True)
        assert run(execution) == "completed"
        assert unit.put_methods()[:2] == ["focus_on_star", "start_acquisition_and_guiding"]
        assert dict(unit.puts[0][1])["zenith"] == "false"

    def test_not_solved_fails_with_its_errors(self, site, plans):
        unit = FakeUnit([READY], focus=[{"running": False, "outcome": "failed", "errors": ["no isolated star"]}])
        execution = make(plans, site, {"mast01": unit}, autofocus=True)
        assert run(execution) == "failed"
        assert execution.units["mast01"].errors == ["focus_on_star: no isolated star"]


class TestTheAutostartingCalls:
    """`focus_on_star` and `start_acquisition_and_guiding` may start the unit up first (the
    unit's `autostartup`), so they get a timeout longer than the unit's wait; others do not."""

    def test_they_get_the_long_timeout(self, site, plans):
        unit = FakeUnit([READY, LOCKED], focus=[{"running": False, "outcome": "solved"}])
        execution = make(plans, site, {"mast01": unit}, autofocus=True)
        assert run(execution) == "completed"
        assert unit.timeouts["focus_on_star"] == execution.timing.autostartup_call_seconds == 150.0
        assert unit.timeouts["start_acquisition_and_guiding"] == 150.0

    def test_control_sends_no_startup(self, site, plans):
        unit = FakeUnit([status(opstate="initialized") | {"why_busy": None}, LOCKED])
        assert run(make(plans, site, {"mast01": unit})) == "completed"
        assert "startup" not in unit.put_methods()


class TestTheStarLock:
    def test_guiding_without_a_lock_keeps_waiting_then_times_out(self, site, plans):
        unlocked = status(acquisition=outcome("guiding"), activities=["Guiding"], guiding=False)
        unit = FakeUnit([READY, unlocked])
        execution = make(plans, site, {"mast01": unit})
        assert run(execution) == "failed"
        assert execution.units["mast01"].errors == ["guiding: no star lock within 0.3 s, unit aborted"]
        assert unit.put_methods()[-1] == "abort"

    def test_a_timeout_before_the_handover_is_the_acquisitions(self, site, plans):
        unit = FakeUnit([READY, RUNNING])
        execution = make(plans, site, {"mast01": unit})
        run(execution)
        assert execution.units["mast01"].errors == ["acquisition: timed out after 0.3 s, unit aborted"]
        assert "abort" in unit.put_methods()

    def test_a_failure_after_the_handover_is_the_guidings(self, site, plans):
        handed = status(acquisition=outcome("running"), activities=["Guiding"])
        failed = status(acquisition=outcome("failed", ["guiding stopped before locking on a star"]))
        execution = make(plans, site, {"mast01": FakeUnit([READY, handed, failed])})
        run(execution)
        assert execution.units["mast01"].errors == ["guiding: guiding stopped before locking on a star"]

    def test_ended_fails(self, site, plans):
        execution = make(plans, site, {"mast01": FakeUnit([READY, status(acquisition=outcome("ended"))])})
        run(execution)
        assert execution.units["mast01"].errors == ["guiding: guiding ended"]


class TestWithoutGuiding:
    """`target.with_guiding` false: the units acquire and are left there, the handover is not asked for."""

    TARGET: ClassVar[dict] = {"ra_hours": "12:30:45", "dec_degrees": "+20:15:00", "with_guiding": False}
    DONE = status(acquisition={"state": "ended", "errors": [], "started": "t", "succeeded": True})

    def test_the_handover_is_asked_for_by_default(self, site, plans):
        unit = FakeUnit([READY, RUNNING, LOCKED])
        run(make(plans, site, {"mast01": unit}))
        params = dict(unit.puts[unit.put_methods().index("start_acquisition_and_guiding")][1])
        assert params["handover_automatically_to_guider"] == "true"

    def test_the_handover_is_not_asked_for_and_the_acquisition_ending_is_the_goal(self, site, plans):
        unit = FakeUnit([READY, RUNNING, self.DONE])
        execution = make(plans, site, {"mast01": unit}, target=self.TARGET)
        assert run(execution) == "completed"
        params = dict(unit.puts[unit.put_methods().index("start_acquisition_and_guiding")][1])
        assert params["handover_automatically_to_guider"] == "false"
        assert execution.guided == ["mast01"]  # reached its goal, before the held plan was aborted
        assert "unit-acquired" in what(execution)
        assert execution.quorum_reached

    def test_an_acquisition_that_failed_still_fails(self, site, plans):
        failed = status(acquisition=outcome("failed", ["no solve"]))
        execution = make(plans, site, {"mast01": FakeUnit([READY, failed])}, target=self.TARGET)
        assert run(execution) == "failed"


class TestReachability:
    def test_unreachable_for_long_enough_fails(self, site, plans):
        execution = make(plans, site, {"mast01": FakeUnit([None])})
        run(execution)
        assert execution.units["mast01"].errors == ["status: unreachable for 0.1 s"]

    def test_unreachable_for_less_then_answering_does_not(self, site, plans):
        execution = make(plans, site, {"mast01": FakeUnit([READY, LOCKED], unreachable=3)})
        assert run(execution) == "completed"


class TestQuorum:
    def test_two_of_three_succeeds_while_the_third_still_runs(self, site, plans):
        slow = FakeUnit([READY, RUNNING])
        units = {"mast01": FakeUnit([READY, LOCKED]), "mast02": FakeUnit([READY, LOCKED]), "mast03": slow}
        execution = make(plans, site, units, quorum=2)
        assert run(execution) == "completed"
        assert sorted(execution.guided) == ["mast01", "mast02"]
        assert "quorum-reached" in what(execution)
        assert execution.units["mast03"].errors == ["aborted by operator"], "the late unit ran until the abort"
        (summary,) = [d for w, d in events(execution) if w == "completed"]
        assert summary[0].startswith("quorum reached: 2 of 3 guiding")

    def test_too_many_failures_fail_at_once_and_abort_the_rest(self, site, plans):
        refusal = {"start_acquisition_and_guiding": "started up but not operational; mount: not connected"}
        slow = FakeUnit([READY, RUNNING])
        units = {"mast01": FakeUnit([READY], refuse=refusal), "mast02": FakeUnit([READY], refuse=refusal), "mast03": slow}
        execution = make(plans, site, units, quorum=2)
        assert run(execution) == "failed"
        assert "abort" in slow.put_methods()
        assert execution.units["mast03"].state is UnitRunState.ABORTED

    def test_every_transition_is_one_event_and_none_per_poll(self, site, plans):
        units = {name: FakeUnit([READY, RUNNING, RUNNING, RUNNING, LOCKED]) for name in ("mast01", "mast02", "mast03")}
        execution = make(plans, site, units)
        run(execution)
        assert what(execution).count("unit-acquiring") == 3
        assert what(execution).count("unit-guiding") == 3


class TestAbort:
    def test_every_unit_is_aborted_and_failures_recorded(self, site, plans):
        units = {"mast01": FakeUnit([READY, RUNNING]), "mast02": FakeUnit([READY, RUNNING], abort_fails=True)}
        execution = make(plans, site, units)
        execution.plan.timeout_to_guiding = 60
        runner = threading.Thread(target=execution.run)
        runner.start()
        while execution.count(UnitRunState.ACQUIRING) < 2:
            threading.Event().wait(0.005)

        failures = execution.abort()
        runner.join(5)

        assert failures == ["mast02: abort failed: ['abort refused']"]
        assert all("abort" in u.put_methods() for u in units.values())
        assert execution.outcome == "aborted"
        assert execution.toml_path.parent.name == "canceled"
        assert ("abort-failures", failures) in events(execution)
        assert {r.state for r in execution.units.values()} == {UnitRunState.ABORTED}


class TestTheSpectrograph:
    def test_no_spectrograph_is_never_called(self, site, plans):
        called = []
        execution = make(plans, site, {"mast01": FakeUnit([READY, LOCKED])}, spec_api=lambda: called.append(1))
        assert run(execution) == "completed"
        assert called == []


@pytest.mark.skipif(platform.system() == "Windows", reason="control runs on Linux")
def test_the_products_folder_links_relatively(site, plans):
    execution = make(plans, site, {"mast01": FakeUnit([READY, LOCKED])})
    run(execution)
    assert Path(execution.products.root).is_dir()


class FakeSpec:
    """The spectrograph: working for the plan for `exposing` status reads after its
    assignment, then done with it -- its token cleared, as when it ends its own part."""

    def __init__(self, exposing=3):
        self.exposing = exposing
        self.puts: list[str] = []
        self.params: list = []
        self.started = False

    async def get(self, method, params=None, timeout=None):
        if self.started and self.exposing > 0:
            self.exposing -= 1
            return {"succeeded": True, "value": {"operational": True, "activities": 4, "plan_id": ULID}}
        return {"succeeded": True, "value": {"operational": True, "activities": 0, "plan_id": None}}

    async def put(self, method, params=None, json=None, timeout=None):
        self.puts.append(method)
        self.params.append(params)
        self.started = self.started or method == "execute_assignment"
        return {"succeeded": True, "value": "ok"}


ENGAGED_UNLOCKED = status(acquisition=outcome("guiding"), activities=["Guiding"], guiding=False)  # LostLock
STOPPED = status(acquisition=outcome("ended"), activities=[], guiding=False)


class TestTheQuorumHolds:
    """`quorum` is the fewest units to continue: below it, the plan stops (5.5)."""

    @pytest.fixture(autouse=True)
    def initiator(self, monkeypatch):
        from common.models.assignments import Initiator

        monkeypatch.setattr(
            Initiator,
            "local_machine",
            classmethod(lambda cls: cls.model_construct(hostname="ctl", fqdn="ctl.x", ipaddr=None)),
        )

    def spectrograph(self):
        return {"instrument": "highspec", "requested_exposure_duration": 60}

    def test_losing_units_before_guiding_says_so(self, site, plans):
        refusal = {"start_acquisition_and_guiding": "started up but not operational; mount: not connected"}
        units = {
            "mast01": FakeUnit([READY], refuse=refusal),
            "mast02": FakeUnit([READY], refuse=refusal),
            "mast03": FakeUnit([READY, RUNNING]),
        }
        execution = make(plans, site, units, quorum=2)
        run(execution)
        assert events(execution)[-1][1][0] == "quorum 2 lost: 1 of 3 units left"

    def test_the_exposure_completes_while_the_quorum_holds(self, site, plans):
        spec = FakeSpec()
        units = {"mast01": FakeUnit([READY, LOCKED]), "mast02": FakeUnit([READY, LOCKED])}
        execution = make(plans, site, units, spec_api=lambda: spec, spec=self.spectrograph())
        assert run(execution) == "completed"
        assert spec.puts == ["execute_assignment"], "it ended its own part: not aborted"
        assert spec.params[0] == {"plan_id": ULID}, "the assignment carries the plan's token"
        assert "exposing" in what(execution)
        assert all("abort" in u.put_methods() for u in units.values()), "the plan's end aborts its units"

    def test_a_lost_star_still_being_sought_does_not_drop_a_unit(self, site, plans):
        spec = FakeSpec()
        units = {"mast01": FakeUnit([READY, LOCKED, ENGAGED_UNLOCKED]), "mast02": FakeUnit([READY, LOCKED])}
        execution = make(plans, site, units, spec_api=lambda: spec, spec=self.spectrograph())
        assert run(execution) == "completed"

    def test_a_unit_that_stops_guiding_below_the_quorum_aborts_the_plan(self, site, plans):
        spec = FakeSpec(exposing=100)
        dropping = FakeUnit([READY, LOCKED, LOCKED, STOPPED])
        steady = FakeUnit([READY, LOCKED])
        execution = make(
            plans, site, {"mast01": dropping, "mast02": steady}, spec_api=lambda: spec, spec=self.spectrograph()
        )

        assert run(execution) == "failed"
        assert spec.puts == ["execute_assignment", "abort"], "the exposure is aborted with the plan"
        assert "abort" in steady.put_methods(), "the units still guiding are stopped too"
        assert ("unit-stopped-guiding", ["mast01"]) in events(execution)
        assert execution.units["mast01"].errors == ["guiding: stopped"]
        assert events(execution)[-1][1][0] == "quorum 2 lost: 1 of 2 guiding"

    def test_above_the_quorum_one_unit_may_drop(self, site, plans):
        # mast01's status is read by the exposure loop alone once it guides: it drops only
        # after 20 polls, by when mast03, which may join after the quorum, guides too.
        spec = FakeSpec(exposing=40)
        units = {
            "mast01": FakeUnit([READY, LOCKED, *[LOCKED] * 20, STOPPED]),
            "mast02": FakeUnit([READY, LOCKED]),
            "mast03": FakeUnit([READY, LOCKED]),
        }
        execution = make(plans, site, units, quorum=2, spec_api=lambda: spec, spec=self.spectrograph())
        assert run(execution) == "completed"
        assert spec.puts == ["execute_assignment"]
        assert execution.units["mast01"].state is UnitRunState.FAILED


class TestSpectrographOnly:
    """A target-less plan runs only the spectrograph: no units, no acquisition stage."""

    @pytest.fixture(autouse=True)
    def initiator(self, monkeypatch):
        from common.models.assignments import Initiator

        monkeypatch.setattr(
            Initiator,
            "local_machine",
            classmethod(lambda cls: cls.model_construct(hostname="ctl", fqdn="ctl.x", ipaddr=None)),
        )

    def test_runs_the_spectrograph_without_units(self, site, plans):
        spec = FakeSpec()
        execution = make(
            plans,
            site,
            {},
            spec_api=lambda: spec,
            target=None,
            requested_units=[],
            quorum=1,
            spec={"instrument": "highspec", "requested_exposure_duration": 60},
        )
        assert run(execution) == "completed"
        assert execution.units == {}, "a target-less plan has no units"
        assert spec.puts == ["execute_assignment"]
        assert "exposing" in what(execution)
        details = " ".join(d for _, ds in events(execution) for d in ds)
        assert "spectrograph only (no target)" in details


class TestTheSpectrographsWord:
    """A science plan ends when the spectrograph says it is done -- its notification, through
    the controller -- then control aborts the plan's units (6.6)."""

    @pytest.fixture(autouse=True)
    def initiator(self, monkeypatch):
        from common.models.assignments import Initiator

        monkeypatch.setattr(
            Initiator,
            "local_machine",
            classmethod(lambda cls: cls.model_construct(hostname="ctl", fqdn="ctl.x", ipaddr=None)),
        )

    def _start(self, plans, site, spec, **timing):
        units = {"mast01": FakeUnit([READY, LOCKED]), "mast02": FakeUnit([READY, LOCKED])}
        execution = make(
            plans, site, units, spec_api=lambda: spec, spec={"instrument": "highspec", "requested_exposure_duration": 0.05}
        )
        execution.timing = Timing(**{**FAST.__dict__, **timing})
        runner = threading.Thread(target=execution.run)
        runner.start()
        while not execution.spec_started and runner.is_alive():
            time.sleep(0.005)
        return execution, units, runner

    def test_completed_ends_the_plan_and_aborts_its_units(self, site, plans):
        spec = FakeSpec(exposing=10_000)
        execution, units, runner = self._start(plans, site, spec)
        execution.spectrograph_finished()
        execution.spectrograph_finished()  # sent again: changes nothing
        runner.join(5)
        assert execution.outcome == "completed"
        assert all("abort" in u.put_methods() for u in units.values())
        assert "abort" not in spec.puts, "it ended its own part"
        assert "spec-completed" in what(execution)

    def test_failed_fails_the_plan(self, site, plans):
        spec = FakeSpec(exposing=10_000)
        execution, units, runner = self._start(plans, site, spec)
        execution.spectrograph_finished(["spectrograph: camera lost"])
        runner.join(5)
        assert execution.outcome == "failed"
        assert ("spec-failed", ["spectrograph: camera lost"]) in events(execution)
        assert all("abort" in u.put_methods() for u in units.values())

    def test_silent_past_its_deadline_fails(self, site, plans):
        spec = FakeSpec(exposing=10_000)
        execution, _units, runner = self._start(plans, site, spec, spec_margin_seconds=0.1)
        runner.join(5)
        assert execution.outcome == "failed"
        assert "spec-silent" in what(execution)
        assert "abort" in spec.puts, "still at it: aborted with the plan"


class TestTheToken:
    def test_a_unit_working_for_another_plan_is_busy(self, site, plans):
        held = {**READY, "plan_id": "01OTHER", "why_busy": {"unit": ["ExecutingPlan"]}}
        execution = make(plans, site, {"mast01": FakeUnit([held])})
        run(execution)
        assert execution.units["mast01"].errors == ["busy: working on plan 01OTHER"]

    def test_working_for_this_plan_already_is_not_busy(self, site, plans):
        mine = {**READY, "plan_id": ULID, "why_busy": {"unit": ["ExecutingPlan"]}}
        execution = make(plans, site, {"mast01": FakeUnit([mine, LOCKED])})
        assert run(execution) == "completed"

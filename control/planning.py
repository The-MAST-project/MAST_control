import asyncio
import contextlib
import shutil
from collections.abc import Callable
from enum import StrEnum
from pathlib import Path
from threading import Lock
from typing import Annotated

import ulid
from fastapi import Body, Query
from pydantic import BaseModel, Field, ValidationError

from common.canonical import CanonicalResponse, CanonicalResponse_Ok
from common.config import Config
from common.const import Const
from common.mast_logging import get_logger
from common.models.constraints import ConstraintsModel
from common.models.events import EventModel
from common.models.plan_scraping import ScrapingResults
from common.models.plans import DEFAULT_TIMEOUT_TO_GUIDING, Plan, plan_to_toml
from common.models.spectrographs import SpectrographModel
from common.models.targets import resolve_target
from common.object_resolver import ObjectNameError, describe_object_type, resolve_object_name
from common.paths import PathMaker
from common.utils import function_name

logger = get_logger(__name__)


def _import_plan_find():
    """Import mast-plan-find tool (hyphenated name and no .py extension require importlib)."""
    import importlib.machinery
    import importlib.util

    tool_path = Path(__file__).resolve().parent.parent / "tools" / "mast-plan-find"
    loader = importlib.machinery.SourceFileLoader("mast_plan_find", str(tool_path))
    spec = importlib.util.spec_from_loader("mast_plan_find", loader)
    assert spec is not None, f"Could not load mast-plan-find from {tool_path}"
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


def _do_scrape():
    _import_plan_find().do_scrape()


def _load_scraping_results():
    return _import_plan_find().load_scraping_results()


PLAN_PATH_PATTERN: str = f"*/{Const.PlanFileNamePattern}"


#: Who is acting, as the GUI knows them; recorded in the event of the move (not an authenticated identity).
By = Annotated[str | None, Query(description="Who is acting, as the GUI knows them.")]


def _annotate_products(plans: list[Plan]) -> list[Plan]:
    """Set each plan's derived ``has_products`` / ``executions`` from its products tree on the share
    (``plans/products/PLAN_<ulid>/``), so the GUI can gate the products link without a per-plan probe.
    Cheap (one stat + one listing per plan) and never raises -- products info is best-effort."""
    base = Path(PathMaker.make_plan_products_folder())
    for plan in plans:
        execs = 0
        try:
            plan_dir = base / f"PLAN_{plan.ulid}"
            if plan_dir.is_dir():
                execs = sum(1 for child in plan_dir.iterdir() if child.is_dir())
        except OSError:
            execs = 0
        plan.executions = execs
        plan.has_products = execs > 0
    return plans


def _share_display_path(full_path) -> str:
    """A plan file's path as it appears on the operational share, e.g.
    ``mast-ns-control/mast-share/MAST/plans/manual/PLAN_<ulid>.toml`` -- the controller host,
    then the share, then the file's path within it."""
    import socket

    from common.filer import Filer

    p = Path(full_path)
    try:
        rel = p.relative_to(Path(Filer().share_root)).as_posix()
    except Exception:  # noqa: BLE001 -- display-only; fall back to the bare name
        rel = p.name
    host = socket.gethostname().split(".")[0]
    return f"{host}/mast-share/MAST/{rel}"


class PlansFolder:
    """
    Manages plan files in a given folder.
    - if the folder does not exist, it is created
    - all the files named 'PLAN_...toml' in the folder are loaded into the provided list of plans
    - watchers are set up to handle:
      - file creation: the plan is loaded and added to the list
      - file deletion: the folder is scanned to figure out which ULID was deleted, and the
        respective plan gets deleted from the list
      - file modification: we load the plan and update the respective element in the list (by ULID)
    """

    folder_name: str

    def __init__(self, folder_name: str):
        self.folder_name = folder_name
        self.folder_path = Path(PathMaker.make_plans_folder()) / self.folder_name
        try:
            self.folder_path.mkdir(parents=True, exist_ok=True)
        except Exception as e:
            logger.error(f"could not create '{self.folder_path}' (error: {e})")
            raise

        self.lock = Lock()

        self.refresh()

    def refresh(self):
        """
        Reload all plans from the folder
        :return:
        """
        with self.lock:
            paths = Path(self.folder_path).glob(Const.PlanFileNamePattern)
            self.plans = []
            for path in paths:
                try:
                    plan = Plan.from_toml_file(str(path))
                    plan.full_path = path
                except Exception as e:  # noqa: BLE001 -- one bad plan file must not block loading the rest
                    logger.error(f"could not load plan from {path}, error: {e}")
                    continue
                self.plans.append(plan)
            logger.info(f"loaded {len(self.plans)} plans from '{self.folder_name}'")

    def start_watching(self):
        # self.thread.start()
        pass

    def stop_watching(self):
        # self.watcher.stop()
        # self.thread.join()
        pass


class PlanState(StrEnum):
    submitted = "submitted"
    manual = "manual"  # operator-run plans: auto-approved, never scheduled, stay here when executed
    pending = "pending"
    in_progress = "in-progress"
    failed = "failed"
    completed = "completed"
    expired = "expired"
    postponed = "postponed"
    deleted = "deleted"
    canceled = "canceled"


class PlansResponse(BaseModel):
    maintaining_controller: str
    submitted: list[Plan] = []
    manual: list[Plan] = []
    in_progress: list[Plan] = []
    completed: list[Plan] = []
    pending: list[Plan] = []
    failed: list[Plan] = []
    expired: list[Plan] = []
    postponed: list[Plan] = []
    deleted: list[Plan] = []
    canceled: list[Plan] = []
    scraping_results: ScrapingResults | None = None


class NewPlanTemplate(BaseModel):
    ulid: str
    name: str | None = None
    execution: str = "scheduled"
    owner: str | None = None
    merit: int = 1
    timeout_to_guiding: float = DEFAULT_TIMEOUT_TO_GUIDING
    autofocus: bool = False
    too: bool = False
    approved: bool = False
    production: bool = True
    quorum: int = 1
    requested_units: list[str] = []
    target: dict = Field(default_factory=lambda: {"ra_hours": None, "dec_degrees": None})
    # The exposure series is the spectrograph's (plans/control_acquisition_design.md 3.2).
    spec: dict = Field(
        default_factory=lambda: {
            **SpectrographModel().model_dump(),
            "requested_exposure_duration": None,
            "requested_number_of_exposures": 1,
            "max_exposure_duration": None,
        }
    )
    # `repeats` (reschedule) moved to the scheduling constraints; ConstraintsModel carries its default.
    constraints: dict = Field(default_factory=lambda: ConstraintsModel().model_dump())
    filter_options: list[str] = []


class Planner:
    _instance = None
    _initialized = False

    def __new__(cls, controller):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self, controller):
        self.controller = controller

        def _make_folder(name: str) -> PlansFolder:
            return PlansFolder(folder_name=name)

        self.submitted_folder = _make_folder("submitted")
        self.manual_folder = _make_folder("manual")
        self.pending_folder = _make_folder("pending")
        self.expired_folder = _make_folder("expired")
        self.failed_folder = _make_folder("failed")
        self.completed_folder = _make_folder("completed")
        self.postponed_folder = _make_folder("postponed")
        self.in_progress_folder = _make_folder("in-progress")
        self.deleted_folder = _make_folder("deleted")
        self.canceled_folder = _make_folder("canceled")

        self.plan_folders = [
            self.submitted_folder,
            self.manual_folder,
            self.pending_folder,
            self.expired_folder,
            self.failed_folder,
            self.in_progress_folder,
            self.completed_folder,
            self.postponed_folder,
            self.deleted_folder,
            self.canceled_folder,
        ]
        # ensure non-None typing for downstream code
        self.plan_in_progress = None

        try:
            _do_scrape()
        except Exception as e:  # noqa: BLE001 -- scraping must not block Planner init
            logger.warning(f"Planner init: scrape failed: {e}")

        self.transitions: dict[PlanState, list[tuple[PlanState, Callable]]] = {
            # submitted -> pending is `approve_plans`, which records who approved: not a transition
            # that can be asked for without saying by whom.
            PlanState.submitted: [],
            # A manual plan is run in place (a copy of the run lands in completed/failed) and may
            # be removed; it is never scheduled and never revived.
            PlanState.manual: [
                (PlanState.in_progress, self.do_execute_manual_plan),
                (PlanState.deleted, self.do_delete_plan),
            ],
            PlanState.pending: [
                (PlanState.in_progress, self.do_execute_plan),
                (PlanState.postponed, self.do_postpone_plan),
                (PlanState.deleted, self.do_delete_plan),
            ],
            # Nothing out of in-progress by a transition: a plan ends by its execution
            # terminating, or by control's `abort` (6.6).
            PlanState.postponed: [
                (PlanState.pending, self.do_revive_plan),
            ],
            PlanState.deleted: [
                (PlanState.pending, self.do_revive_plan),
            ],
            PlanState.expired: [
                (PlanState.pending, self.do_revive_plan),
            ],
            PlanState.failed: [
                (PlanState.pending, self.do_revive_plan),
            ],
            PlanState.completed: [
                (PlanState.pending, self.do_revive_plan),
            ],
            PlanState.canceled: [
                (PlanState.pending, self.do_revive_plan),
            ],
        }

        self.lock = Lock()

    def transition_to_postponed(
        self, plan_ids: list[str], by: By = None, state: PlanState | None = None
    ) -> CanonicalResponse:
        return self.transition_plans(plan_ids, PlanState.postponed, by, from_state=state)

    def transition_to_pending(self, plan_ids: list[str], by: By = None, state: PlanState | None = None) -> CanonicalResponse:
        return self.transition_plans(plan_ids, PlanState.pending, by, from_state=state)

    def transition_to_deleted(self, plan_ids: list[str], by: By = None, state: PlanState | None = None) -> CanonicalResponse:
        return self.transition_plans(plan_ids, PlanState.deleted, by, from_state=state)

    async def transition_to_in_progress(
        self, plan_ids: list[str], by: By = None, state: PlanState | None = None
    ) -> CanonicalResponse:
        return self.transition_plans(plan_ids, PlanState.in_progress, by, from_state=state)

    def transition_to_completed(self, plan_ids: list[str]) -> CanonicalResponse:
        return self.transition_plans(plan_ids, PlanState.completed)

    def transition_plans(
        self, plan_ids: list[str], target_state: PlanState, by: str | None = None, from_state: PlanState | None = None
    ) -> CanonicalResponse:
        errors = []
        for plan_id in plan_ids:
            result = self.locate_plan(plan_id, from_state)
            if result is None:
                continue

            current_state, plan = result
            transitions = self.transitions.get(current_state, [])
            for state, action in transitions:
                if state == target_state:
                    try:
                        action(plan, by)
                    except Exception as e:  # noqa: BLE001 -- action is an arbitrary transition callable; one plan's failure must not stop the batch
                        error = f"error transitioning plan {plan_id} to state {target_state}: {e}"
                        errors.append(error)
                        logger.error(error)
                    break
            else:
                error = f"invalid transition from {current_state} to {target_state} for plan {plan_id}"
                errors.append(error)
                logger.warning(error)

        self.refresh()
        return CanonicalResponse(errors=errors) if errors else CanonicalResponse_Ok

    def refresh(self):
        with self.lock:
            for folder in self.plan_folders:
                folder.refresh()

    def get_plans(self, ulid: str | None = None, state: PlanState | None = None) -> CanonicalResponse:
        """
        Get either specific (by ulid or stage) plan(s), or all of them

        :param ulid: optional ULID
        :param stage: optional name
        :return: either the specified or all plans
        """
        folder_map = {
            PlanState.submitted: self.submitted_folder,
            PlanState.pending: self.pending_folder,
            PlanState.in_progress: self.in_progress_folder,
            PlanState.failed: self.failed_folder,
            PlanState.completed: self.completed_folder,
            PlanState.expired: self.expired_folder,
            PlanState.deleted: self.deleted_folder,
            PlanState.canceled: self.canceled_folder,
        }

        assert self.plan_folders is not None
        if ulid is not None:
            for plan_folder in self.plan_folders:
                matching_plans = [p for p in plan_folder.plans if p.ulid == ulid]
                if len(matching_plans) == 1:
                    return CanonicalResponse(value=_annotate_products(matching_plans)[0])
            return CanonicalResponse(errors=[f"no matching plan for {ulid=}"])

        if state is not None:
            plan_folder = folder_map.get(state)
            if plan_folder is None:
                return CanonicalResponse(errors=[f"unknown PlanState '{state}'"])
            return CanonicalResponse(value=_annotate_products(plan_folder.plans))

        try:
            scraping_results = _load_scraping_results()
        except Exception:  # noqa: BLE001 -- scraping results are optional context, never load-bearing
            scraping_results = None

        for folder in self.plan_folders:  # derive has_products/executions for every plan in the response
            _annotate_products(folder.plans)

        try:
            return CanonicalResponse(
                value=PlansResponse(
                    maintaining_controller=self.controller.name,
                    submitted=self.submitted_folder.plans,
                    manual=self.manual_folder.plans,
                    expired=self.expired_folder.plans,
                    pending=self.pending_folder.plans,
                    failed=self.failed_folder.plans,
                    in_progress=self.in_progress_folder.plans,
                    completed=self.completed_folder.plans,
                    postponed=self.postponed_folder.plans,
                    deleted=self.deleted_folder.plans,
                    canceled=self.canceled_folder.plans,
                    scraping_results=scraping_results,
                )
            )
        except Exception as e:  # noqa: BLE001 -- API endpoint: any failure must come back as an envelope, not a 500
            return CanonicalResponse(errors=[f"{function_name()}: error getting plans: {e}"])

    def locate_plan(self, ulid: str, state: PlanState | None = None) -> tuple[PlanState, Plan] | None:
        """The plan with ``ulid``, and the state (folder) it is in. A manual plan's run copies
        keep its ULID in completed/failed, so the same ULID can be in several folders -- pass
        ``state`` to disambiguate (the row's tab); without it the first folder wins."""
        with self.lock:
            for folder in self.plan_folders:
                if state is not None and folder.folder_name != state.value:
                    continue
                matching_plans = [p for p in folder.plans if p.ulid == ulid]
                if len(matching_plans) > 0:
                    return (PlanState(folder.folder_name), matching_plans[0])
        return None

    def _move_plan(self, plan: Plan, folder: PlansFolder, what: str, details: list[str] | None = None, **fields) -> None:
        """Move ``plan`` into ``folder`` and record ``what`` in its file, with ``fields`` set in
        the same write. Every transition leaves an event: it is how the plans are told apart by
        when they were last handled."""
        assert plan is not None and plan.full_path is not None
        new_path = folder.folder_path / plan.full_path.name

        logger.debug(f"{what} plan {plan.ulid}, moving {plan.full_path!s} to {new_path!s}")
        shutil.move(str(plan.full_path), str(new_path))
        plan.add_event(EventModel(what=what, details=details or []), toml_path=new_path, **fields)

    @staticmethod
    def _by(by: str | None) -> list[str]:
        """The event details naming who acted."""
        return [f"by {by}" if by else "by unknown"]

    def do_postpone_plan(self, plan: Plan, by: str | None = None):
        self._move_plan(plan, self.postponed_folder, "postponed", self._by(by))

    def do_approve_plan(self, plan: Plan, by: str | None = None):
        """submitted -> pending. `approved` is what the scheduler looks for (scheduling.py);
        the event says by whom."""
        self._move_plan(plan, self.pending_folder, "approved", self._by(by), approved=True)

    def approve_plans(
        self,
        plan_ids: list[str],
        by: By = None,
    ) -> CanonicalResponse:
        """Approve submitted plans: move them to pending, set `approved`, and record who did."""
        errors = []
        for plan_id in plan_ids:
            result = self.locate_plan(plan_id)
            if result is None:
                errors.append(f"plan {plan_id}: not found")
                continue
            state, plan = result
            if state != PlanState.submitted:
                errors.append(f"plan {plan_id}: is {state}, only a submitted plan can be approved")
                continue
            try:
                self.do_approve_plan(plan, by)
            except Exception as e:  # noqa: BLE001 -- one plan's failure must not stop the batch
                errors.append(f"error approving plan {plan_id}: {e}")
                logger.error(errors[-1])
        self.refresh()
        return CanonicalResponse(errors=errors) if errors else CanonicalResponse_Ok

    def do_revive_plan(self, plan: Plan, by: str | None = None):
        # A manual plan's completed/failed copy is a run record, not a schedulable plan.
        if plan.execution == "manual":
            raise RuntimeError("a manual plan cannot be revived")
        self._move_plan(plan, self.pending_folder, "revived", self._by(by))

    def do_delete_plan(self, plan: Plan, by: str | None = None):
        self._move_plan(plan, self.deleted_folder, "deleted", self._by(by))

    def do_execute_plan(self, plan: Plan, by: str | None = None) -> CanonicalResponse:
        # `by` is not recorded here: the execution writes its own events, starting with `executing`.
        assert plan is not None and plan.full_path is not None
        new_path = self.in_progress_folder.folder_path / plan.full_path.name

        logger.debug(f"executing plan {plan.ulid}, moving {plan.full_path!s} to {new_path!s}")
        shutil.move(str(plan.full_path), str(new_path))

        response = self.controller.start_execution(plan, new_path)
        if response.failed:
            # Not started: back where it came from, so it can be executed later.
            shutil.move(str(new_path), str(plan.full_path))
            raise RuntimeError("; ".join(response.errors or []))
        return CanonicalResponse_Ok

    def do_execute_manual_plan(self, plan: Plan, by: str | None = None) -> CanonicalResponse:
        """Run a manual plan WITHOUT moving it: the manual template stays in `manual/`, a copy
        runs in `in-progress/`, and the execution moves that copy to `completed/` or `failed/`
        when it ends. So the same ULID ends up in `manual/` and in its run's outcome folder."""
        assert plan is not None and plan.full_path is not None
        new_path = self.in_progress_folder.folder_path / plan.full_path.name

        logger.debug(f"executing manual plan {plan.ulid}, copying {plan.full_path!s} to {new_path!s}")
        shutil.copy2(str(plan.full_path), str(new_path))

        response = self.controller.start_execution(plan, new_path)
        if response.failed:
            # Not started: drop the working copy; the manual template is untouched.
            with contextlib.suppress(OSError):
                new_path.unlink()
            raise RuntimeError("; ".join(response.errors or []))
        return CanonicalResponse_Ok

    def get_new_plan(self) -> CanonicalResponse:
        try:
            return CanonicalResponse(
                value=NewPlanTemplate(
                    ulid=str(ulid.ULID()),
                    filter_options=Config().get_thar_filters(),
                )
            )
        except Exception as e:  # noqa: BLE001 -- API endpoint: any failure must come back as an envelope, not a 500
            return CanonicalResponse(errors=[f"{function_name()}: {e}"])

    async def resolve_name(
        self, name: Annotated[str, Query(min_length=1, description="An object name, e.g. M101")]
    ) -> CanonicalResponse:
        """Coordinates (J2000, decimal) and, if the catalogue has one, the V magnitude of `name`.

        Informational: for filling a plan's target; nothing is stored."""
        try:
            found = await asyncio.to_thread(resolve_object_name, name)
        except ObjectNameError as e:
            return CanonicalResponse(errors=[str(e)])
        from astropy import units as u
        from astropy.coordinates import SkyCoord, get_constellation

        constellation = get_constellation(
            SkyCoord(ra=found.ra_j2000_hours * u.hourangle, dec=found.dec_j2000_degs * u.deg, frame="icrs")
        )
        return CanonicalResponse(
            value={
                "name": found.name,
                "constellation": constellation,
                "object_type": describe_object_type(found.object_type),
                "spectral_type": found.spectral_type,
                "redshift": found.redshift,
                "radial_velocity": found.radial_velocity,
                "canonical_name": found.canonical_name,
                "ra_hours": found.ra_j2000_hours,
                "dec_degrees": found.dec_j2000_degs,
                "magnitude": found.magnitude,
                "resolver": found.database or found.resolver,
            }
        )

    def get_plan_toml(self, ulid: str, state: PlanState | None = None) -> CanonicalResponse:
        """The raw TOML text of a plan's file -- for the GUI's "Show file". ``state``
        disambiguates a manual plan whose run copies share its ULID across folders."""
        result = self.locate_plan(ulid, state)
        if result is None:
            return CanonicalResponse(errors=[f"plan {ulid} not found"])
        _, plan = result
        try:
            assert plan.full_path is not None
            text = Path(plan.full_path).read_text()
        except OSError as e:
            return CanonicalResponse(errors=[f"could not read plan {ulid}: {e}"])
        return CanonicalResponse(
            value={
                "ulid": ulid,
                "filename": Path(plan.full_path).name,
                "share_path": _share_display_path(plan.full_path),
                "toml": text,
            }
        )

    def submit_plan(self, plan: Annotated[dict, Body()]) -> CanonicalResponse:
        """Store a plan in `submitted/`. A plan without a spectrograph is valid (7.1): a
        person can write the plan control generates. A target named but without both
        coordinates usable is resolved now, once, and stored with its coordinates and a
        `resolved` event (3.8) -- which is why this takes the raw body: as a `Plan` it would
        be refused for the missing coordinates before it could be resolved."""
        try:
            if not plan.get("ulid"):
                return CanonicalResponse(errors=["submit_plan: plan must have a ulid"])
            manual = plan.get("execution") == "manual"
            events = [EventModel(what="submitted")]
            # A target is optional (a spectrograph-only plan has none). Resolve it only when
            # there is one, so a target-less plan is not handed an empty target to resolve.
            target = None
            if plan.get("target"):
                try:
                    target, resolved = resolve_target(dict(plan["target"]))
                except ObjectNameError as e:
                    return CanonicalResponse(errors=[f"submit_plan: could not resolve the target's name -- {e}"])
                except ValueError as e:
                    return CanonicalResponse(errors=[f"submit_plan: target: {e}"])
                if resolved is not None:
                    events.append(resolved)
            try:
                # Manual plans are approved on submission -- they are run on demand, not scheduled.
                validated = Plan(
                    **{**plan, "target": target, "events": events, "approved": manual or plan.get("approved", False)}
                )
            except ValidationError as e:
                return CanonicalResponse(
                    errors=[f"submit_plan: {'.'.join(str(p) for p in err['loc'])}: {err['msg']}" for err in e.errors()]
                )

            folder = self.manual_folder if manual else self.submitted_folder
            file_path = folder.folder_path / f"PLAN_{validated.ulid}.toml"
            with open(file_path, "w") as f:
                f.write(plan_to_toml(validated))

            folder.refresh()
            try:
                _do_scrape()
            except Exception as e:  # noqa: BLE001 -- scraping must not fail a plan that already saved
                logger.warning(f"submit_plan: scrape failed: {e}")
            return CanonicalResponse_Ok
        except Exception as e:  # noqa: BLE001 -- API endpoint: any failure must come back as an envelope, not a 500
            return CanonicalResponse(errors=[f"{function_name()}: {e}"])

    def start_planning(self):
        """
        Starts the planning process
        :return:
        """
        for folder in self.plan_folders:
            folder.start_watching()

    def stop_planning(self):
        """
        Stops the planning process
        :return:
        """
        for folder in self.plan_folders:
            folder.stop_watching()

    def add_routes(self, router):
        tag = "Planning"

        tag = "Plans"
        plans_base = Const.BASE_CONTROL_PATH + "/plans"
        router.add_api_route(plans_base + "/get", tags=[tag], endpoint=self.get_plans, methods=["GET"])
        router.add_api_route(plans_base + "/new", tags=[tag], endpoint=self.get_new_plan, methods=["GET"])
        router.add_api_route(plans_base + "/toml/{ulid}", tags=[tag], endpoint=self.get_plan_toml, methods=["GET"])
        router.add_api_route(plans_base + "/resolve", tags=[tag], endpoint=self.resolve_name, methods=["GET"])
        router.add_api_route(
            plans_base + "/submit",
            tags=[tag],
            endpoint=self.submit_plan,
            methods=["POST"],
        )
        router.add_api_route(
            plans_base + "/postpone",
            tags=[tag],
            endpoint=self.transition_to_postponed,
            methods=["POST"],
        )
        router.add_api_route(plans_base + "/approve", tags=[tag], endpoint=self.approve_plans, methods=["POST"])
        router.add_api_route(
            plans_base + "/revive",
            tags=[tag],
            endpoint=self.transition_to_pending,
            methods=["POST"],
        )
        router.add_api_route(
            plans_base + "/delete",
            tags=[tag],
            endpoint=self.transition_to_deleted,
            methods=["DELETE"],
        )
        router.add_api_route(
            plans_base + "/execute",
            tags=[tag],
            endpoint=self.transition_to_in_progress,
            methods=["POST"],
        )


if __name__ == "__main__":
    response = Planner(controller=None).get_plans(state=PlanState.pending)
    print(response.model_dump_json(indent=2))

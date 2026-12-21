import asyncio
import atexit
import os
import signal
import socket
import time
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event, Lock, Thread
from typing import Annotated, Any, Literal

import httpx
from fastapi import APIRouter, Body, Query, WebSocket
from pydantic import BaseModel, Field, ValidationError

from common.activities import Activities, ControllerActivities, UnitActivities
from common.api import ControllerApi, SpecApi, UnitApi
from common.canonical import CanonicalResponse, CanonicalResponse_Ok
from common.config import Config, ConfigError, Site, UnitConfig
from common.const import Const
from common.dance import DanceStyle, dance_path
from common.dlipowerswitch import (
    DliPowerSwitch,
)
from common.filer import Filer
from common.mast_logging import get_logger
from common.models.assignments import AssignmentNotification
from common.models.batches import Batch
from common.models.enclosure import EnclosureName
from common.models.plans import PlanStage
from common.models.statuses import (
    BaseStatus,
    BasicUnitStatus,
    ControllerStatus,
    FullUnitStatus,
    SitesStatus,
    SiteStatus,
    SpecStatus,
)
from common.notifications import UiUpdateNotifications
from common.spec import GratingNames, SpecInstruments
from common.utils import (
    RepeatTimer,
    function_name,
    time_stamp,
)
from control.acquisition import Acquisitions
from control.enclosure import EnclosureMonitor
from control.execution import PlanExecution
from control.planning import Plan, Planner
from control.safety import SafetyMonitor

#: The unit names (mast00 ... mast20), so a bad one is refused at the door and the API docs list the choices.
UnitName = Literal[
    "mast00",
    "mast01",
    "mast02",
    "mast03",
    "mast04",
    "mast05",
    "mast06",
    "mast07",
    "mast08",
    "mast09",
    "mast10",
    "mast11",
    "mast12",
    "mast13",
    "mast14",
    "mast15",
    "mast16",
    "mast17",
    "mast18",
    "mast19",
    "mast20",
]

logger = get_logger(__name__)

#: Where a notification without a `stage` -- the spectrograph's, and any producer that
#: predates it -- is linked, by its `shared_subpath` (plans/control_acquisition_design.md 6.5).
LEGACY_STAGES: dict[str, PlanStage] = {
    "acquisition": PlanStage.Acquisition,
    "focus_on_star": PlanStage.Autofocus,
    "autofocus": PlanStage.Autofocus,
    "highspec": PlanStage.Spec,
    "deepspec": PlanStage.Spec,
}
# _units_status_cache = TTLCache(maxsize=20, ttl=30)


# @cached(_units_status_cache, key=lambda self: self.name)
# def _fetch_unit_status_from_api(self) -> "UnitStatus | None":
#     """
#     Module-level cached helper. Cache key is unit.name.
#     This calls the unit API and returns the parsed UnitStatus (or None).
#     """
#     response: CanonicalResponse = asyncio.run(self.api.get("status"))
#     return cast(UnitStatus, response.value) if response.succeeded else None


# class ControlledSpec(Component):
#     @property
#     def was_shut_down(self) -> bool:
#         return self._was_shut_down

#     @property
#     def status(self):
#         return self.spec_status

#     @property
#     def name(self) -> str:
#         return "spec"

#     def __init__(self, site: Site, controller: "Controller"):
#         Component.__init__(self, ControllerActivities)
#         self.site = site
#         self.controller = controller
#         logger.info(
#             f"trying to make a Spec() connection with host='{self.site.spec_host}' ..."
#         )
#         self.api = SpecApi(site_name=site.name)
#         self.spec_status: SpecStatus | None = None
#         self.timer = RepeatTimer(
#             interval=30 + random.randint(0, 5), function=self.on_timer
#         ).start()
#         self._was_shut_down = False

#     def on_timer(self):
#         response: CanonicalResponse = asyncio.run(self.api.get("status"))
#         if response.succeeded and response.value:
#             self.spec_status = response.value

#     @property
#     def detected(self) -> bool:
#         if self.api and self.api.client:
#             response: CanonicalResponse = self.api.client.get("status")
#             return response.value.detected if response.is_success else False
#         return False

#     @property
#     def connected(self) -> bool:
#         if self.api and self.api.client:
#             response: CanonicalResponse = self.api.client.get("status")
#             return response.value.connected if response.is_success else False
#         return False

#     def abort(self):
#         if self.api.client:
#             self.api.client.get("abort")

#     @property
#     def operational(self) -> bool:
#         if self.api.client:
#             response = self.api.client.get("status")
#             return response.value.operational if response.is_success else False
#         return False

#     @property
#     def why_not_operational(self) -> list[str]:
#         ret: list[str] = []

#         if not self.detected:
#             ret.append(f"{self.name}: not detected")
#         elif not self.connected:
#             ret.append(f"{self.name}: not connected")
#         elif self.api.client:
#             response: CanonicalResponse = self.api.client.get("status")
#             if response.succeeded:
#                 status = response.value
#                 if status not in (None, [], "Never"):
#                     for reason in status.why_not_operational:  # type: ignore
#                         ret.append(reason)

#         return ret

#     def startup(self):
#         if self.api.client:
#             self._was_shut_down = False
#             self.api.client.get("startup")

#     def shutdown(self):
#         if self.api.client:
#             self._was_shut_down = True
#             self.api.client.get("shutdown")


# class ControlledUnit(Component, SwitchedOutlet, NetworkedDevice):
#     def __init__(self, site_name: str, host: str, controller: "Controller"):
#         Component.__init__(self, ControlledUnitActivities)
#         NetworkedDevice.__init__(self, conf={"network": {"host": host}})
#         SwitchedOutlet.__init__(
#             self, OutletDomain.UnitOutlets, unit_name=host, outlet_name="Computer"
#         )
#         if not self.is_on():
#             self.power_on()
#             # TODO: wait till the unit computer boots
#         self.powered = self.is_on()
#         self._was_shut_down = False

#         self.controller = controller
#         self.site_name = site_name
#         self.api = UnitApi(hostname=host)
#         self._status: UnitStatus | None = None

#         try:
#             response: CanonicalResponse = asyncio.run(self.api.get("status"))
#             if response.succeeded:
#                 logger.info(f"Connected to unit '{host}' successfully.")
#                 self._status = cast(UnitStatus, response.value)
#             else:
#                 logger.warning(f"Failed to connect to unit '{host}': {response.errors}")
#         except Exception as e:
#             logger.error(f"Exception while connecting to unit '{host}': {e}")

#         self.timer = RepeatTimer(
#             interval=25 + random.randint(0, 5), function=self.on_timer
#         ).start()

#     def on_timer(self):
#         short_status = BaseStatus(
#             detected=False,
#             powered=self.powered,
#             operational=False,
#         )

#         response: CanonicalResponse = asyncio.run(self.api.get("status"))
#         new_status = (
#             cast(UnitStatus, response.value) if response.succeeded else short_status
#         )
#         # update instance cache and shared TTLCache so callers use fresh value
#         self._status = new_status
#         try:
#             _units_status_cache[self.name] = new_status
#         except Exception:
#             # best-effort: ignore cache errors
#             pass

#     @property
#     def status(self) -> "UnitStatus | BaseStatus | None":
#         """
#         Return cached unit status. Priority:
#         1) in-memory value self._status
#         2) shared TTL cache keyed by unit.name (via _fetch_status_from_api)
#         3) call API (via cached helper) which will populate the TTL cache
#         """
#         # prefer the most recent in-memory value
#         if self._status is not None:
#             return self._status
#         # try shared cache
#         cached_val = _units_status_cache.get(self.name)
#         if cached_val is not None:
#             self._status = cached_val
#             return cached_val
#         # fall back to calling API via cached helper (will populate cache)
#         try:
#             val = _fetch_unit_status_from_api(self)
#         except Exception:
#             val = None
#         self._status = val
#         return val

#     @property
#     async def detected(self) -> bool:
#         response = await self.api.get("status") if self.api else None
#         if response and response.value:
#             return response.value.detected
#         else:
#             return False

#     @property
#     async def connected(self) -> bool:
#         response = await self.api.get("status") if self.api else None
#         if response and response.value:
#             return response.value.connected
#         else:
#             return False

#     @property
#     async def operational(self) -> bool:
#         response = await self.api.get("status") if self.api else None
#         if response and response.value:
#             return response.value.operational
#         else:
#             return False

#     @property
#     async def why_not_operational(self) -> list[str]:
#         ret: list[str] = []
#         if not self.detected:
#             ret.append(f"{self.name}: not detected")
#         elif not self.connected:
#             ret.append(f"{self.name}: not connected")
#         elif not self.operational:
#             if not self.detected:
#                 ret.append(f"{self.name}: api client not detected")
#             else:
#                 response = await self.api.get("status") if self.api else None
#                 if response and response.value:
#                     for reason in response.value.why_not_operational:
#                         ret.append(reason)
#         return ret

#     @property
#     def was_shut_down(self) -> bool:
#         return self._was_shut_down

#     async def startup(self):
#         self._was_shut_down = False
#         return await self.api.get("startup")

#     async def shutdown(self):
#         self._was_shut_down = True
#         return await self.api.get("shutdown")

#     async def move_to_coordinates(self, ra: float, dec: float):
#         return await self.api.get("move_to_coordinates", {"ra": ra, "dec": dec})

#     async def expose(self, seconds):
#         return await self.api.get("expose", {"seconds": seconds})

#     @property
#     def name(self) -> str:
#         return self.network.hostname if self.network.hostname else "Unknown unit"

#     async def abort(self):
#         return await self.api.get("abort")


# class ControlledSite:
#     def __init__(self, controller, site_name: str) -> None:
#         self.site_name = site_name
#         self.controller = controller
#         self.controlled_units: dict[str, ControlledUnit | None] | None = None
#         self.controlled_spec: ControlledSpec | None = None

#         site = [s for s in controller.config.sites if s.name == site_name][0]
#         self.controlled_units = {}
#         for unit_name in site.deployed_units:
#             if unit_name not in site.units_in_maintenance:
#                 self.controlled_units[unit_name] = ControlledUnit(
#                     site_name=site_name,
#                     host=unit_name,
#                     controller=controller,
#                 )

#         if site.spec_host:
#             self.controlled_spec = ControlledSpec(site=site, controller=controller)


class ControllerConfig(BaseModel):
    # `managed_sites` used to sit here beside this, refreshed by a 30-second timer. It is
    # `Controller.managed_sites()` now: `Config().get_sites()` is memoized per generation, so
    # a live lookup is a dict probe that is always current, and a copy kept in step by a poll
    # is the thing the configuration store was built to remove. See MAST_common's
    # `config/_memo.py`.
    #
    # `managed_units` stays a snapshot, and is still built once and never refreshed: it feeds
    # the `power_switches` this controller constructs, which is cached state rather than
    # configuration, so making it live is a reconciliation job and not the same change.
    managed_units: dict[str, dict[str, UnitConfig | None]] = {}  # site_name -> unit_name -> UnitConfig | None


class CachedValue:
    site_name: str
    machine_name: str
    last_attempt: datetime | None = None
    last_success: datetime | None = None
    interval: timedelta
    value: Any | None = None
    fetcher: Any | None = None  # Future from ThreadPoolExecutor
    api: SpecApi | UnitApi | ControllerApi

    def __init__(
        self,
        interval_seconds: float,
        api: UnitApi | SpecApi | ControllerApi,
        site_name: str,
        machine_name: str,
    ):
        self.interval = timedelta(seconds=interval_seconds)
        self.api = api
        self.site_name = site_name
        self.machine_name = machine_name

    def needs_refresh(self) -> bool:
        """Check if enough time has elapsed since last attempt"""
        if self.last_attempt is None:
            return True  # Never attempted

        now = datetime.now(UTC)
        elapsed = now - self.last_attempt
        return elapsed > self.interval

    def time_since_last_success(self) -> timedelta | None:
        """Return time elapsed since last successful fetch"""
        if self.last_success is None:
            return None

        now = datetime.now(UTC)
        return now - self.last_success


class Controller(Activities):
    """
    The Controller:
    - on startup:
      - loads all the targets from files <top>/targets/submitted
      - creates a list units: list[ApiUnit] objects, one per unit in the local site (site.deployed_units)
      - creates an ApiSpec object
      - creates a list of targets, sorted by merit
      - creates a web service for
        - current list of targets, sorted by merit, editable
        - current list of acquisitions including the one in-progress and those pending
        - status of equipment (units and spec)

    - when needed, i.e. {
          - when a page is refreshed
          - when an acquisition can be started
          - when the acquisitions list is displayed
      }
      - re-sorts the targets according to merit

    - when an acquisition candidate is made:
      - gets the target with the highest merit and allocates units as needed
      - tries to allocate remaining units to other targets, according to their needs
      - when all the operational units are allocated starts the acquisition

    - if the in-progress acquisition succeeds it gets moved to '<top>/acquisitions/completed', if it fails it stays
       in '<top>/acquisitions/pending'
    """

    _instance = None
    _initialized = False

    @property
    def name(self) -> str:
        return socket.gethostname()

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self):
        if self._initialized:
            return

        Activities.__init__(self)
        self.activities = ControllerActivities(0)
        try:
            self.planner = Planner(controller=self)
        except Exception as e:
            logger.error(f"failed to initialize Planner: {e}")
            raise

        self._terminated = False

        self.activity_notification_clients: set[WebSocket] = set()
        self.hostname = socket.gethostname().split(".")[0]

        # The site this controller serves. This was a hostname match --
        # `case "mast-wis-control": self.preferred_site = "ns"` -- which pinned the
        # wis-named machine to the ns site. It stopped matching the moment the
        # controller became mast-ns-control, leaving preferred_site None, and a None
        # here is not inert: Scheduler.make_immediate_batch() logs and returns [] on
        # every call, so batch scheduling is silently off.
        #
        # The machine's own site is in the bootstrap config, so take it from there
        # rather than from its name. SpecApi already resolves the same way when given
        # no site_name (common/api.py: `site = Config().local_site`).
        local_site = Config().local_site
        self.preferred_site = local_site.name if local_site else None
        if self.preferred_site is None:
            logger.error(f"{function_name()}: no local site in the configuration; scheduling will not run")

        self.config = ControllerConfig()
        for site in self.managed_sites():
            self.config.managed_units[site.name] = {}
            for unit_name in site.deployed_units:
                if unit_name not in site.units_in_maintenance:
                    self.config.managed_units[site.name][unit_name] = Config().get_unit(site.name, unit_name)

        self._shutdown_event: Event = Event()
        self.lock: Lock = Lock()
        self.executor = ThreadPoolExecutor(max_workers=25)

        # Build cache hierarchy: site_name -> {"units": {unit_name: CachedValue}, "spec": CachedValue}
        self.status_cache: dict[str, dict[str, Any]] = {}
        self.power_switches: dict[str, dict[str, DliPowerSwitch]] = {}  # power_switches[site_name][unit_name]

        for site in self.managed_sites():
            self.status_cache[site.name] = {
                "units": {},
                "spec": None,
                "controller": None,
            }

            if site.name not in self.power_switches:
                self.power_switches[site.name] = {}

            # Create CachedValue for each unit
            for unit_name in site.deployed_units:
                if unit_name not in site.units_in_maintenance:
                    unit_api = UnitApi(hostname=unit_name)
                    self.status_cache[site.name]["units"][unit_name] = CachedValue(
                        interval_seconds=30,
                        api=unit_api,
                        site_name=site.name,
                        machine_name=unit_name,
                    )

                if unit_name not in self.power_switches[site.name]:
                    ps_hostname = unit_name.replace(site.project, site.project + "ps")
                    try:
                        ps_ipaddr = socket.gethostbyname(ps_hostname)
                    except socket.gaierror:
                        ps_ipaddr = None
                        logger.warning(f"{function_name()}: cannot resolve power switch hostname '{ps_hostname}'")

                    assert site.name in self.config.managed_units
                    assert unit_name in self.config.managed_units[site.name]
                    assert self.config.managed_units[site.name][unit_name] is not None

                    unit_config = self.config.managed_units[site.name][unit_name]
                    assert unit_config is not None
                    ps_config = unit_config.power_switch
                    self.power_switches[site.name][unit_name] = DliPowerSwitch(
                        hostname=ps_hostname,
                        ipaddr=ps_ipaddr,
                        conf=ps_config,
                    )

            # Create CachedValue for spec
            if site.spec_host:
                for existing_site in self.status_cache:
                    # have we already seen this controller machine?
                    if "spec" in self.status_cache[existing_site]:
                        cached_value = self.status_cache[existing_site]
                        if cached_value["spec"] is not None and cached_value["spec"].machine_name == site.spec_host:
                            self.status_cache[site.name]["spec"] = cached_value["spec"]
                            break
                else:
                    # nope, make a new entry
                    self.status_cache[site.name]["spec"] = CachedValue(
                        interval_seconds=30,
                        api=SpecApi(site_name=site.name),
                        site_name=site.name,
                        machine_name=site.spec_host,
                    )

            # Create CachedValue for controller
            if site.controller_host:
                for existing_site in self.status_cache:
                    # have we already seen this controller machine?
                    if "controller" in self.status_cache[existing_site]:
                        cached_value = self.status_cache[existing_site]
                        if (
                            cached_value["controller"] is not None
                            and cached_value["controller"].machine_name == site.controller_host
                        ):
                            self.status_cache[site.name]["controller"] = cached_value["controller"]
                            break
                else:
                    # nope, make a new entry
                    self.status_cache[site.name]["controller"] = CachedValue(
                        interval_seconds=30,
                        api=ControllerApi(site_name=site.name),
                        site_name=site.name,
                        machine_name=site.controller_host,
                    )

        # No config timer. There was one, at 30 seconds, whose whole body re-read the sites
        # into a copy; `managed_sites()` reads them live instead. What the poll was really
        # for -- giving a newly assigned site a `status_cache` entry -- is `refresh()`'s job
        # and happens on the fetch timer below, every 2 seconds.
        self.fetch_timer: RepeatTimer = RepeatTimer(2, self.on_fetch_timer)
        self.fetch_timer.daemon = False  # Don't make it a daemon so we can clean up properly

        self.refresh()
        self.fetch_timer.start()

        # The weather-service poll behind `GET /is_safe`. Its thread is a daemon and never raises.
        self.safety_monitor = SafetyMonitor()
        self.safety_monitor.start()

        # The enclosures' roofs and walls, read from their PLC panels. Read-only; its thread is a daemon.
        self.enclosure_monitor = EnclosureMonitor()
        self.enclosure_monitor.start()

        # Register cleanup on program exit
        atexit.register(self._cleanup_on_exit)

        # Register signal handlers for Ctrl+C detection
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

        # The execution in progress, if any, and the last one, for acquisition_status (7.2).
        self.in_progress: PlanExecution | None = None
        self.last_execution: PlanExecution | None = None
        self._execution_lock = Lock()
        self._initialized = True

    def operational_units(self, site_name: str | None) -> list[str]:
        """Uses cached statuses to get a list of currently operational
        units for the given site_name (or preferred_site if None)"""
        if site_name is None:
            site_name = self.preferred_site
        if site_name is None:
            logger.error(f"{function_name()}: site_name is None and preferred_site is not set")
            return []

        site_cache = self.status_cache.get(site_name)
        if site_cache is None:
            logger.error(f"{function_name()}: site '{site_name}' not found in status cache")
            return []

        return [
            unit_name
            for unit_name, cached_value in site_cache["units"].items()
            if cached_value.value and cached_value.value.operational
        ]

    def _cleanup_on_exit(self):
        """Called automatically when Python exits (including Ctrl+C)"""
        logger.info("atexit: Cleaning up Controller")
        self.shutdown()

    def _signal_handler(self, signum, frame):
        """Called when SIGINT (Ctrl+C) or SIGTERM received"""
        logger.info(f"Signal {signum} received, initiating graceful shutdown")
        self._shutdown_event.set()

    def managed_sites(self) -> list[Site]:
        """The sites this host is the controller for, read live.

        A `sites` document describes the whole fleet, and `controller_host` is what says
        which of them are this machine's. Stated once, here, because it was stated twice and
        the two disagreed: `__init__` filtered and the config timer did not, so thirty
        seconds after startup the controller held every site in the database. Two things
        followed, both silent -- `refresh()` treats a site with no `status_cache` entry as
        one "we have been assigned since last config load" and creates an empty one, so the
        controller adopted the whole fleet; and `sites_status()` then reported each of those
        with no units and a spectrograph permanently `detected=False, operational=False`, so
        a healthy site at another observatory rendered as a dead one here.

        Called on every read rather than cached, which is why the timer that used to keep the
        copy in step is gone. `Config().get_sites()` is memoized on the generation of the
        `sites` collection, so this is a dict probe that returns the same list object until
        the collection actually changes -- cheaper than the poll it replaces, and current
        rather than up to thirty seconds behind. It needs `Config().start_watching()` to have
        been called, which `app.py` does in its lifespan; without it the store never reloads
        and this is merely as stale as the copy was.
        """
        return [site for site in Config().get_sites() if site.controller_host == self.hostname]

    def on_fetch_timer(self):
        self.refresh()

    def refresh(self):
        """Walk cache and schedule fetches for stale entries"""
        if self._shutdown_event.is_set():
            logger.debug("Shutdown in progress, skipping refresh")
            return

        # Check if timer was cancelled (happens on shutdown)
        if not self.fetch_timer.is_alive():
            logger.info("Timer stopped, assuming shutdown")
            return

        for site_name in [s.name for s in self.managed_sites()]:
            if site_name not in self.status_cache:
                """
                We have been assigned a new site to manage since last config load
                """
                self.status_cache[site_name] = {
                    "units": {},
                    "spec": None,
                    "controller": None,
                }
            site_cache = self.status_cache[site_name]

            # Check units
            for unit_name, cached_value in site_cache["units"].items():
                if cached_value.needs_refresh() and cached_value.fetcher is None:
                    future = self.executor.submit(self._fetch_status, cached_value)
                    cached_value.fetcher = future

                    future.add_done_callback(
                        lambda f, sn=site_name, cn=unit_name, cv=cached_value: self._on_fetch_complete(f, sn, cn, cv)
                    )

            # Check spec
            if site_cache["spec"] is not None:
                cached_value = site_cache["spec"]
                if cached_value.needs_refresh() and cached_value.fetcher is None:
                    future = self.executor.submit(self._fetch_status, cached_value)
                    cached_value.fetcher = future

                    future.add_done_callback(
                        lambda f, sn=site_name, cn="spec", cv=cached_value: self._on_fetch_complete(f, sn, cn, cv)
                    )

            # Check controller
            if site_cache["controller"] is not None:
                cached_value = site_cache["controller"]
                if cached_value.needs_refresh() and cached_value.fetcher is None:
                    future = self.executor.submit(self._fetch_status, cached_value)
                    cached_value.fetcher = future

                    future.add_done_callback(
                        lambda f, sn=site_name, cn="controller", cv=cached_value: self._on_fetch_complete(f, sn, cn, cv)
                    )

    def _fetch_status(self, cached_value: CachedValue) -> Any:
        """Generic fetch for any component type - detects type from cached_value.api"""
        api_type = type(cached_value.api).__name__  # "UnitApi", "SpecApi", "ControllerApi"

        try:
            cached_value.last_attempt = datetime.now(UTC)
            response = asyncio.run(
                cached_value.api.get("controller_status" if isinstance(cached_value.api, ControllerApi) else "status")
            )

            if response.succeeded:
                return response.value
            else:
                logger.error(f"{function_name()}: {response.errors}")
                if api_type == "UnitApi":
                    # For units, we want to return a short status even if the API call fails
                    return BasicUnitStatus(detected=False, powered=False, operational=False)
                else:
                    return BaseStatus(detected=False, operational=False)
        except Exception as e:  # noqa: BLE001 -- remote peer over asyncio/httpx: failure shape isn't ours to predict
            logger.error(f"Error fetching {api_type} status: {e}")
            if api_type == "UnitApi":
                # For units, we want to return a short status even if the API call fails
                return BasicUnitStatus(detected=False, powered=False, operational=False)
            else:
                return BaseStatus(detected=False, operational=False)

    def status_from_dict(self, api: SpecApi | ControllerApi | UnitApi, data: dict) -> Any:
        from common.models.statuses import (
            BaseStatus,
            ControllerStatus,
            FullUnitStatus,
            SpecStatus,
        )

        expected_status_type = None
        validated_status = None
        match type(api).__name__:
            case "UnitApi":
                expected_status_type = FullUnitStatus
            case "SpecApi":
                expected_status_type = SpecStatus
            case "ControllerApi":
                expected_status_type = ControllerStatus
            case _:
                raise ValueError(f"Unknown API type: {type(api).__name__}")

        try:
            validated_status = expected_status_type.model_validate(data)
        except (ValidationError, TypeError) as e:
            try:
                validated_status = BaseStatus.model_validate(data)
            except (ValidationError, TypeError) as e2:
                logger.error(f"Failed to validate status data for {type(api).__name__}: {e}; also failed BaseStatus: {e2}")
                return BaseStatus(detected=False, operational=False)

        return validated_status

    def _on_fetch_complete(
        self,
        future: Future,
        site_name: str,
        component_name: str,  # unit_name, "spec", or "controller"
        cached_value: CachedValue,
    ):
        """Generic callback for any component type"""
        api_type = type(cached_value.api).__name__

        try:
            status = future.result()
            validated_status = self.status_from_dict(cached_value.api, status)
            with self.lock:
                cached_value.value = validated_status
                cached_value.last_success = datetime.now(UTC)
                cached_value.fetcher = None
                logger.debug(
                    f"Updated cache for {site_name}:{component_name} ({api_type}) with '{type(cached_value.value).__name__}'"
                )
        except Exception as e:  # noqa: BLE001 -- future-result callback: must release cached_value.fetcher regardless of cause
            logger.error(f"Error updating cache for {site_name}:{component_name}: {e}")
            with self.lock:
                cached_value.fetcher = None

    def status(self) -> CanonicalResponse:
        """Returns statuses from cache"""
        from common.models.statuses import UnitStatus

        with self.lock:
            ret = SitesStatus(timestamp=time_stamp(), sites={})

            for site_name in [s.name for s in self.managed_sites()]:
                # `.get`, not `[]`. A site assigned to this host between two calls is visible
                # here the moment the configuration changes, while its cache entry is
                # `refresh()`'s to create on the next fetch tick -- so there is a window,
                # brief and entirely normal, where the site is managed and has no cache.
                # Indexing turned that into a KeyError out of the status endpoint; skipping
                # it just leaves the site out of one response.
                site_cache = self.status_cache.get(site_name)
                if site_cache is None:
                    continue

                unit_statuses: dict[str, UnitStatus] = {}
                for unit_name, cached_value in site_cache["units"].items():
                    if cached_value.value:
                        unit_statuses[unit_name] = cached_value.value
                        unit_statuses[unit_name].powered = (
                            self.power_switches[site_name][unit_name].get_outlet_state("Computer") or False
                        )

                # An unreachable or unparseable spectrograph is cached as a bare `BaseStatus`
                # (see `_fetch_status`), which has no `powered`: only a real `SpecStatus` is
                # reported as is.
                cached_spec = site_cache["spec"].value if site_cache["spec"] else None
                if isinstance(cached_spec, SpecStatus):
                    spec_status = cached_spec
                    spec_status.powered = True
                else:
                    spec_status = SpecStatus(
                        detected=False,
                        operational=False,
                        why_not_operational=["No status available"],
                    )

                try:
                    ret.sites[site_name] = SiteStatus(
                        controller=ControllerStatus(
                            detected=True,
                            operational=True,
                            powered=True,
                        ),
                        spec=spec_status,
                        units=unit_statuses,
                    )
                except ValidationError as e:
                    logger.error(f"Validation error for site '{site_name}': {e}")
                    ret.sites[site_name] = SiteStatus(
                        controller=ControllerStatus(
                            detected=True,
                            operational=True,
                            powered=True,
                        ),
                        spec=SpecStatus(
                            detected=False,
                            operational=False,
                            why_not_operational=[f"Validation error: {e}"],
                        ),
                        units=unit_statuses,
                    )

            return CanonicalResponse(value=ret.model_dump())

    def endpoint_is_safe(self) -> CanonicalResponse:
        """Whether it is safe to observe, as a bool. See `control.safety`."""
        return self.safety_monitor.endpoint_is_safe()

    def endpoint_why_not_safe(self) -> CanonicalResponse:
        """The reasons it is not safe (empty when it is). See `control.safety`."""
        return self.safety_monitor.endpoint_why_not_safe()

    def endpoint_safety_config(self) -> CanonicalResponse:
        """The safety configuration in force. See `control.safety`."""
        return self.safety_monitor.endpoint_safety_config()

    def endpoint_safety_enabled_sensors(self) -> CanonicalResponse:
        """The names of the enabled sensors. See `control.safety`."""
        return self.safety_monitor.endpoint_safety_enabled_sensors()

    def endpoint_safety_all_sensors(self) -> CanonicalResponse:
        """The names of every configured sensor. See `control.safety`."""
        return self.safety_monitor.endpoint_safety_all_sensors()

    def endpoint_safety_sensor(self, sensor_name: str) -> CanonicalResponse:
        """One sensor's state, readings and reasons. See `control.safety`."""
        return self.safety_monitor.endpoint_safety_sensor(sensor_name)

    def endpoint_safety_status(self) -> CanonicalResponse:
        """The verdict plus each sensor's stabilization progress. See `control.safety`."""
        return self.safety_monitor.endpoint_safety_status()

    def endpoint_enclosure_state(self, enclosure: EnclosureName = "north") -> CanonicalResponse:
        """One enclosure's roof (open / closed) and walls (raised / lowered); `north` by default. See `control.enclosure`."""
        return self.enclosure_monitor.endpoint_enclosure_state(enclosure)

    def endpoint_enclosure_list(self) -> CanonicalResponse:
        """Every enclosure and whether it is built yet. See `control.enclosure`."""
        return self.enclosure_monitor.endpoint_enclosure_list()

    def endpoint_controller_status(self) -> CanonicalResponse:
        """
        Returns the controller's own status
        """
        return CanonicalResponse(
            value=ControllerStatus(
                detected=True,
                operational=True,
                powered=True,
            )
        )

    def endpoint_unit_status(self, site_name: str, unit_name: str) -> CanonicalResponse:
        """
        Returns a unit's status

        :param site_name:
        :param unit_name:
        :return:
        """
        if site_name not in self.status_cache:
            return CanonicalResponse(errors=[f"no statuses for '{site_name=}'"])
        if unit_name not in self.status_cache[site_name]["units"]:
            return CanonicalResponse(errors=[f"no status for '{unit_name=}' of '{site_name=}'"])

        with self.lock:
            return CanonicalResponse(value=self.status_cache[site_name]["units"][unit_name].value)

    def _unit_lifecycle_refusal(self, site_name: str, unit_name: str, action: Literal["startup", "shutdown"]) -> str | None:
        """Why `action` must not be sent to this unit, or None when it may.

        Shutting a unit down also needs it to be idle, read from the cached status: a page
        that has been open a while can offer the button for a unit that has since started
        observing. `why_busy` of None is UNKNOWN (an old unit, or one not started up), and
        unknown is refused, not taken for idle.
        """
        site = next((s for s in self.managed_sites() if s.name == site_name), None)
        if site is None:
            return f"site '{site_name}' is not managed by this controller"
        if unit_name not in site.deployed_units:
            return f"unit '{unit_name}' is not deployed at site '{site_name}'"
        if unit_name in site.units_in_maintenance:
            return f"unit '{unit_name}' is in maintenance"
        if action != "shutdown":
            return None

        with self.lock:
            cached = self.status_cache.get(site_name, {}).get("units", {}).get(unit_name)
            status = cached.value if cached is not None else None
        if not isinstance(status, FullUnitStatus):
            return f"unit '{unit_name}' has no full status; cannot tell whether it is busy"
        if status.why_busy is None:
            return f"unit '{unit_name}': busy status unknown"
        if status.why_busy:
            reasons = "; ".join(f"{owner}: {', '.join(why)}" for owner, why in status.why_busy.items())
            return f"unit '{unit_name}' is busy ({reasons})"
        return None

    async def _unit_lifecycle(
        self, site_name: str, unit_name: str, action: Literal["startup", "shutdown"]
    ) -> CanonicalResponse:
        refusal = self._unit_lifecycle_refusal(site_name, unit_name, action)
        if refusal is not None:
            logger.warning(f"{action} of {site_name}:{unit_name} refused: {refusal}")
            return CanonicalResponse(errors=[refusal])
        logger.info(f"{action} of {site_name}:{unit_name} requested")
        return await UnitApi(hostname=unit_name).put(action)

    async def endpoint_unit_startup(self, site_name: str, unit_name: str) -> CanonicalResponse:
        """Tell a deployed unit to start up (the unit's own `startup`)."""
        return await self._unit_lifecycle(site_name, unit_name, "startup")

    async def endpoint_unit_shutdown(self, site_name: str, unit_name: str) -> CanonicalResponse:
        """Tell a deployed, idle unit to shut down (the unit's own `shutdown`)."""
        return await self._unit_lifecycle(site_name, unit_name, "shutdown")

    #: How long, and how often, `endpoint_units_dance` waits for units to be STARTED_UP.
    DANCE_STARTUP_TIMEOUT_SECONDS = 300.0
    DANCE_POLL_SECONDS = 2.0

    async def _unit_opstate(self, unit_name: str) -> str | None:
        """The unit's own opstate ("startedup", ...), or None when it cannot be read."""
        response = await UnitApi(hostname=unit_name).get("status")
        if not response.succeeded:
            return None
        value = response.value
        return value.get("opstate") if isinstance(value, dict) else getattr(value, "opstate", None)

    async def endpoint_units_dance(
        self,
        site_name: str,
        unit_names: Annotated[list[UnitName], Query()],
        dance: DanceStyle = DanceStyle.foxtrot,
        timeout: float | None = None,
    ) -> CanonicalResponse:
        """Have the named units dance, all starting together.

        Units that are not started up are told to start up, then all are waited for until they are
        STARTED_UP (`timeout` seconds, default 300); only then does every unit that made it get
        `start_dancing` at once, so they start within milliseconds of one another rather than each
        as its own startup finishes. A unit that is refused, does not come up in time or refuses the
        dance is reported and the others dance anyway. `value` is the outcome per unit, `errors` is
        set when any unit did not dance.
        """
        timeout = self.DANCE_STARTUP_TIMEOUT_SECONDS if timeout is None else timeout
        unit_names = list(dict.fromkeys(unit_names))
        if not unit_names:
            return CanonicalResponse(errors=["no units named"])
        names, outcomes, refusal = await self._ready_units_for_dance(site_name, unit_names, timeout)
        if refusal is not None:
            return refusal

        logger.info(f"{site_name}: {names} start dancing the {dance}")
        responses = await asyncio.gather(*(UnitApi(hostname=n).put("start_dancing", params={"style": dance}) for n in names))
        for name, response in zip(names, responses, strict=True):
            outcomes[name] = "dancing" if response.succeeded else "refused: " + "; ".join(response.errors or ["no reason"])
        failed = [f"{n}: {o}" for n, o in outcomes.items() if o != "dancing"]
        return CanonicalResponse(value=outcomes, errors=failed or None)

    async def _ready_units_for_dance(
        self, site_name: str, unit_names: list[str], timeout: float
    ) -> tuple[list[str], dict[str, str], CanonicalResponse | None]:
        """Validate and start up the named units for a dance. Returns `(ready, outcomes, refusal)`:
        `ready` is the started-up units in order; `outcomes` maps each other unit to why it cannot take
        part (startup refused, or not up in time); `refusal` is a `CanonicalResponse` to return
        untouched when a name is wrong (then nothing is started). Shared by the plain and synchronized
        multi-unit dances."""
        outcomes: dict[str, str] = {}
        for name in unit_names:
            refusal = self._unit_lifecycle_refusal(site_name, name, "startup")
            if refusal is not None:
                outcomes[name] = refusal
        if outcomes:  # nothing is touched when any name is wrong
            return [], {}, CanonicalResponse(value=outcomes, errors=[f"{n}: {why}" for n, why in outcomes.items()])

        waiting: set[str] = set()
        for name in unit_names:
            if await self._unit_opstate(name) != "startedup":
                response = await self._unit_lifecycle(site_name, name, "startup")
                if not response.succeeded:
                    outcomes[name] = "startup refused: " + "; ".join(response.errors or ["no reason given"])
                    continue
            waiting.add(name)

        deadline = time.monotonic() + timeout
        ready: set[str] = set()
        while waiting - ready:
            for name in sorted(waiting - ready):
                if await self._unit_opstate(name) == "startedup":
                    ready.add(name)
            if waiting - ready:
                if time.monotonic() >= deadline:
                    break
                await asyncio.sleep(self.DANCE_POLL_SECONDS)
        for name in waiting - ready:
            outcomes[name] = f"not STARTED_UP after {timeout:g} s"
        return sorted(ready), outcomes, None

    async def endpoint_units_stop_dancing(
        self, site_name: str, unit_names: Annotated[list[UnitName], Query()]
    ) -> CanonicalResponse:
        """Tell the named units to stop dancing (the unit's own `stop_dancing`), all at once."""
        unit_names = list(dict.fromkeys(unit_names))
        responses = await asyncio.gather(*(UnitApi(hostname=n).put("stop_dancing") for n in unit_names))
        outcomes = {
            n: "ok" if r.succeeded else "; ".join(r.errors or ["no reason"])
            for n, r in zip(unit_names, responses, strict=True)
        }
        failed = [f"{n}: {o}" for n, o in outcomes.items() if o != "ok"]
        return CanonicalResponse(value=outcomes, errors=failed or None)

    #: The synchronized dance's per-stage barrier: how long to wait for every unit to finish a stage.
    #: A homing (start / end) may take longer than a step's slew, so it gets a larger ceiling. Polling
    #: reuses `DANCE_POLL_SECONDS`.
    SYNC_DANCE_STEP_TIMEOUT_SECONDS = 240.0
    SYNC_DANCE_HOME_TIMEOUT_SECONDS = 300.0

    async def _unit_still_sync_dancing(self, unit_name: str) -> bool | None:
        """Whether the unit's `SyncDancing` stage flag is still raised (the stage is running), or None
        when its status cannot be read -- which the barrier treats as not-yet-cleared, so an
        unreachable unit times the stage out rather than passing it."""
        response = await UnitApi(hostname=unit_name).get("status")
        if not response.succeeded:
            return None
        value = response.value
        activities = value.get("activities") if isinstance(value, dict) else getattr(value, "activities", None)
        if activities is None:
            return None
        return bool(int(activities) & UnitActivities.SyncDancing)

    async def _sync_dance_stage(
        self, names: list[str], method: str, params: dict, stage: str, timeout: float
    ) -> tuple[list[str], dict[str, str]]:
        """One stage across every unit: fan `method` out concurrently (so they start together), then
        barrier until each has cleared `SyncDancing`. Returns `(finished, failures)`: the units that
        completed the stage, and name -> reason for any that refused it or did not finish in time."""
        responses = await asyncio.gather(
            *(UnitApi(hostname=n).put(method, params=params) for n in names), return_exceptions=True
        )
        failures: dict[str, str] = {}
        dispatched: list[str] = []
        for name, response in zip(names, responses, strict=True):
            if isinstance(response, BaseException):
                failures[name] = f"{stage}: {response!r}"
            elif response.succeeded:
                dispatched.append(name)
            else:
                failures[name] = f"{stage} refused: " + "; ".join(response.errors or ["no reason"])
        deadline = time.monotonic() + timeout
        pending = set(dispatched)
        while pending:
            for name in sorted(pending):
                if await self._unit_still_sync_dancing(name) is False:
                    pending.discard(name)
            if pending:
                if time.monotonic() >= deadline:
                    for name in pending:
                        failures[name] = f"did not finish {stage} within {timeout:g} s"
                    break
                await asyncio.sleep(self.DANCE_POLL_SECONDS)
        return [n for n in dispatched if n not in failures], failures

    async def _sync_dance_teardown(self, names: list[str]) -> None:
        """All-or-abort: tell every unit to stop its synchronized dance where it is (home, close the
        covers, end the session) -- `stop_sync_dancing`, best effort and concurrently."""
        await asyncio.gather(*(UnitApi(hostname=n).put("stop_sync_dancing") for n in names), return_exceptions=True)

    async def endpoint_units_sync_dance(
        self,
        site_name: str,
        unit_names: Annotated[list[UnitName], Query()],
        dance: DanceStyle = DanceStyle.foxtrot,
        covers: bool = False,
        timeout: float | None = None,
    ) -> CanonicalResponse:
        """Have the named units dance the figure **in step** -- a finish-barrier formation.

        Units are started up first (as `units/dance`), then control drives the staged unit API one
        stage at a time: `sync_dancing_start` (home, opening the covers with `covers`), the figure's
        steps one `sync_dancing_step` each, and `sync_dancing_end` (home, closing the covers). Each
        stage is fanned out to all units at once -- so they start it within milliseconds of one
        another -- and then **barriered**: no unit begins the next step until every unit has finished
        the current one (their `SyncDancing` flag clearing). A stage any unit fails tears the whole
        formation down (`stop_sync_dancing` everywhere) rather than leaving units half-posed. `value`
        is the per-unit outcome; `errors` names any unit that fell out.
        """
        timeout = self.DANCE_STARTUP_TIMEOUT_SECONDS if timeout is None else timeout
        unit_names = list(dict.fromkeys(unit_names))
        if not unit_names:
            return CanonicalResponse(errors=["no units named"])
        names, outcomes, refusal = await self._ready_units_for_dance(site_name, unit_names, timeout)
        if refusal is not None:
            return refusal
        if not names:  # none came up; nothing to dance
            return CanonicalResponse(value=outcomes, errors=[f"{n}: {why}" for n, why in outcomes.items()])

        path = dance_path(dance)
        logger.info(f"{site_name}: {names} sync-dance the {dance} ({len(path)} steps)")
        stages = [("sync_dancing_start", {"covers": covers}, "start", self.SYNC_DANCE_HOME_TIMEOUT_SECONDS)]
        stages += [
            ("sync_dancing_step", {"alt": alt, "az": az}, f"step {i}", self.SYNC_DANCE_STEP_TIMEOUT_SECONDS)
            for i, (alt, az) in enumerate(path, 1)
        ]
        stages += [("sync_dancing_end", {"covers": covers}, "end", self.SYNC_DANCE_HOME_TIMEOUT_SECONDS)]

        dancing = names
        for method, params, stage, stage_timeout in stages:
            dancing, failures = await self._sync_dance_stage(dancing, method, params, stage, stage_timeout)
            outcomes.update(failures)
            if failures:  # all-or-abort: a stage any unit failed tears the whole formation down
                logger.error(f"{site_name}: sync-dance {stage} failed ({failures}); tearing the formation down")
                await self._sync_dance_teardown(names)
                for name in dancing:
                    outcomes[name] = f"torn down after {stage} failed elsewhere"
                return CanonicalResponse(value=outcomes, errors=[f"{n}: {o}" for n, o in outcomes.items()])
        for name in dancing:
            outcomes[name] = "danced"
        failed = [f"{n}: {o}" for n, o in outcomes.items() if o != "danced"]
        return CanonicalResponse(value=outcomes, errors=failed or None)

    async def endpoint_units_stop_sync_dancing(
        self, site_name: str, unit_names: Annotated[list[UnitName], Query()]
    ) -> CanonicalResponse:
        """Stop a synchronized dance on the named units (the unit's own `stop_sync_dancing`), at once."""
        unit_names = list(dict.fromkeys(unit_names))
        responses = await asyncio.gather(
            *(UnitApi(hostname=n).put("stop_sync_dancing") for n in unit_names), return_exceptions=True
        )
        outcomes: dict[str, str] = {}
        for name, response in zip(unit_names, responses, strict=True):
            if isinstance(response, BaseException):
                outcomes[name] = repr(response)
            elif response.succeeded:
                outcomes[name] = "ok"
            else:
                outcomes[name] = "; ".join(response.errors or ["no reason"])
        failed = [f"{n}: {o}" for n, o in outcomes.items() if o != "ok"]
        return CanonicalResponse(value=outcomes, errors=failed or None)

    def endpoint_power_switch_status(self, site_name: str, unit_name: str) -> CanonicalResponse:
        if site_name not in self.power_switches or unit_name not in self.power_switches[site_name]:
            return CanonicalResponse(errors=[f"no power_switch for {site_name=}, {unit_name=}"])
        power_switch = self.power_switches[site_name][unit_name]

        try:
            status = power_switch.status()
        except Exception as ex:  # noqa: BLE001 -- API endpoint: any driver failure must come back as an envelope, not a 500
            return CanonicalResponse(errors=[f"exception: {ex}"])
        return CanonicalResponse(value=status)

    def endpoint_get_outlet(self, site_name: str, unit_name: str, outlet_name) -> CanonicalResponse:
        if site_name not in self.power_switches or unit_name not in self.power_switches[site_name]:
            return CanonicalResponse(errors=[f"no power_switch for {site_name=}, {unit_name=}"])
        power_switch = self.power_switches[site_name][unit_name]

        try:
            state = power_switch.get_outlet_state(outlet_name=outlet_name)
        except ValueError as ex:
            return CanonicalResponse(errors=[f"exception: {ex}"])
        return CanonicalResponse(value=state)

    def endpoint_set_outlet(
        self,
        site_name: str,
        unit_name: str,
        outlet_name: str,
        state: Literal["on", "off", "toggle"],
    ) -> CanonicalResponse:
        if site_name not in self.power_switches or unit_name not in self.power_switches[site_name]:
            return CanonicalResponse(errors=[f"no power_switch for {site_name=}, {unit_name=}"])
        power_switch = self.power_switches[site_name][unit_name]

        if state == "on":
            power_switch.set_outlet_state(outlet_name=outlet_name, state=True)
        elif state == "off":
            power_switch.set_outlet_state(outlet_name=outlet_name, state=False)
        elif state == "toggle":
            power_switch.toggle_outlet(outlet_name=outlet_name)

        new_state = power_switch.get_outlet_state(outlet_name=outlet_name)
        return CanonicalResponse(value=new_state)

    def start_execution(self, work: Plan | Batch, toml_path: str | os.PathLike | None = None) -> CanonicalResponse:
        """Start executing ``work`` on its own thread and answer at once (5.1).

        One execution at a time: `in_progress` holds it until it terminates, and
        `last_execution` keeps it afterwards so `acquisition_status` can say how it ended.
        A `Batch` is refused: its execution needs its own design on top of `PlanExecution`
        (plans/control_acquisition_design.md 10).
        """
        if isinstance(work, Batch):
            return CanonicalResponse(errors=["executing a batch is not implemented"])
        path = toml_path or work.full_path or (work.model_extra or {}).get("toml_file")
        if path is None:
            return CanonicalResponse(errors=[f"plan {work.ulid}: no file to execute it from"])
        local_site = Config().local_site
        execution = PlanExecution(
            work,
            path,
            self.managed_sites(),
            local_site,
            spec_api=(lambda: SpecApi(local_site.name)) if local_site is not None else None,
            on_terminated=self._execution_ended,
        )
        with self._execution_lock:
            if self.in_progress is not None:
                return CanonicalResponse(errors=[f"plan {self.in_progress.plan.ulid} is in progress; abort it first"])
        problems = self.units_held_by_other_plans(work)
        if problems:
            return CanonicalResponse(errors=problems)
        with self._execution_lock:
            if self.in_progress is not None:
                return CanonicalResponse(errors=[f"plan {self.in_progress.plan.ulid} is in progress; abort it first"])
            self.in_progress = execution
            self.last_execution = execution
        Thread(name=f"plan-{work.ulid}", target=execution.run, daemon=True).start()
        return CanonicalResponse(value=work.ulid)

    def units_held_by_other_plans(self, plan: Plan) -> list[str]:
        """Why ``plan`` cannot start: its units that work for another plan (6.6), each read
        fresh and in parallel. Nothing switches a unit between plans: an abort releases it.
        An unreachable unit is not a reason here -- its worker fails it, in its own words."""
        from concurrent.futures import ThreadPoolExecutor as Pool

        from control.execution import _get, resolve_units

        try:
            names = resolve_units(plan, self.managed_sites(), Config().local_site)
        except ValueError:
            return []  # the execution reports a bad specifier itself

        def owner(name: str) -> str | None:
            try:
                response = asyncio.run(UnitApi(hostname=name).get("status", timeout=5.0))
            except Exception:  # noqa: BLE001 -- unreachable: not this check's to report
                return None
            return _get(_get(response, "value"), "plan_id") if _get(response, "succeeded", False) else None

        if not names:
            return []
        with Pool(max_workers=len(names)) as pool:
            owners = dict(zip(names, pool.map(owner, names), strict=True))
        return [
            f"{name}: working on plan {held}; abort it first"
            for name, held in owners.items()
            if held is not None and held != plan.ulid
        ]

    async def endpoint_abort(self) -> CanonicalResponse:
        """Abort the workload in progress -- there is only ever one -- through every
        participant's own `abort`. Answers with the abort calls that failed, if any."""
        execution = self.in_progress
        if execution is None:
            return CanonicalResponse(errors=["nothing in progress"])
        failures = await asyncio.to_thread(execution.abort)
        return CanonicalResponse(errors=failures) if failures else CanonicalResponse(value=execution.plan.ulid)

    def _execution_ended(self, execution: PlanExecution) -> None:
        with self._execution_lock:
            if self.in_progress is execution:
                self.in_progress = None

    async def notifications_endpoint(
        self,
        data: Annotated[
            UiUpdateNotifications | AssignmentNotification,
            Field(discriminator="type"),
        ],
    ) -> CanonicalResponse:
        """
        Unified notification endpoint. Dispatches on data.type:
        - 'ui_notification': relay to Django for SSE broadcast
        - 'assignment_notification': act on it, then relay to Django

        An assignment notification is a handshake: `ok` means it was acted on -- or deliberately
        ignored, which no resend could change -- and the sender keeps it until it gets one
        (MAST_common `Notifier`). Errors are for what a resend might fix. The relay to Django
        never affects the answer.
        """
        op = function_name()
        logger.info(f"{op}: type={data.type} from {(data.initiator and data.initiator.hostname) or 'unknown initiator'}")

        errors: list[str] = []
        if isinstance(data, AssignmentNotification):
            errors = await self._handle_assignment_notification(data)

        await self._relay_to_django(data)
        return CanonicalResponse(errors=errors) if errors else CanonicalResponse_Ok

    async def _handle_assignment_notification(self, notification: AssignmentNotification) -> list[str]:
        """Link a producer's products folder into the execution's products folder (5.10).

        Only for the plan in progress, and only once it has a products folder. The folder is
        `share_root/<producer's hostname>/<shared_top>` -- `shared_top` is relative to the
        producer's own folder on the share, which only this end can spell -- linked under
        `<Stage>/<unit, or instrument for Spec>/`. The target may not be on the share yet:
        products reach it after the RAM-to-share move, so that is the normal order, not a fault.

        Returns what failed that a resend might fix -- the link could not be made -- else []:
        acted on, or deliberately ignored (not the plan in progress, no products folder, an
        unknown kind, an absolute path). That is the sender's handshake.
        """
        op = function_name()
        execution = self.in_progress
        if execution is None or execution.plan.ulid != notification.assignment_id:
            logger.info(f"{op}: '{notification.assignment_id}' is not the plan in progress; not linked")
            return []
        if notification.state in ("completed", "failed") and notification.stage is PlanStage.Spec:
            # The spectrograph, the plan's last actor, is done with it (6.6). The execution
            # ends the plan, aborting its units; a resend changes nothing.
            execution.spectrograph_finished(notification.errors if notification.state == "failed" else None)
            return []
        if execution.products is None or notification.shared_top is None:
            return []
        hostname = notification.initiator.hostname if notification.initiator else None
        if hostname is None:
            logger.warning(f"{op}: a notification for '{notification.assignment_id}' names no producer; not linked")
            return []
        stage = notification.stage or LEGACY_STAGES.get(notification.shared_subpath or "")
        if stage is None:
            logger.warning(f"{op}: {hostname}: unknown products kind {notification.shared_subpath!r}; not linked")
            return []
        if os.path.isabs(notification.shared_top) or ":" in notification.shared_top:
            # Pre-MAST_spec#39: an absolute `D:/MAST/...` path, reaped once the products
            # move and meaningless here. Nothing it could be linked to.
            logger.warning(f"{op}: {hostname} sent an absolute shared_top ({notification.shared_top!r}); not linked")
            return []
        producer = notification.shared_subpath if stage is PlanStage.Spec and notification.shared_subpath else hostname
        target = Path(Filer().share_root.root) / hostname / notification.shared_top
        try:
            link = execution.products.link(stage, producer, target)
        except OSError as e:
            logger.error(f"{op}: could not link '{target}' into '{execution.products.root}': {e}")
            return [f"{op}: could not link '{target}': {e}"]
        there = "" if target.exists() else " (not on the share yet)"
        logger.info(f"{op}: linked '{link}' -> '{target}'{there}")
        return []

    async def _relay_to_django(self, data):
        op = function_name()
        django_url = f"http://{Const.DJANGO_HOST}:{Const.DJANGO_PORT}/api/notifications/"
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                response = await client.post(
                    django_url,
                    json=data.model_dump(),
                    headers={"Content-Type": "application/json"},
                )
                if response.status_code != 200:
                    logger.warning(f"{op}: Django returned {response.status_code}: {response.text}")
        except httpx.RequestError as e:
            logger.error(f"{op}: failed to reach Django: {e}")
        except Exception as e:  # noqa: BLE001 -- fire-and-forget relay: any other failure must not propagate
            logger.error(f"{op}: unexpected error: {e}")

    def endpoint_config_get_unit(self, site_name: str, unit_name: str) -> CanonicalResponse:
        unit_config = Config().get_unit(site_name, unit_name)
        # logger.debug(f"{function_name}: {unit_name=}, {unit_config=}")
        return (
            CanonicalResponse(value=unit_config)
            if unit_config
            else CanonicalResponse(errors=[f"Unit '{unit_name}' not found"])
        )

    def endpoint_config_sites(self) -> CanonicalResponse:
        return CanonicalResponse(value=Config().get_sites())

    def endpoint_config_patch_unit(
        self, site_name: str, unit_name: str, patch: Annotated[dict[str, Any], Body()]
    ) -> CanonicalResponse:
        """Change the named fields of a unit's configuration, and say so in the envelope either way.

        The body is a patch, not a configuration: `{"focuser": {"known_as_good_position": 90}}`.
        It is applied to the unit as it is when the request arrives (`Config.patch_unit`), so a
        field the client does not name is never written back to a value the client read earlier.
        This route used to take a whole `UnitConfig`, diffed against control's current copy, which
        turned every field that changed after the client's read into a revert (MAST_common#143).

        `patch_unit` raises, and left unhandled the exception escapes into FastAPI as a 500 with
        its own error body, which is not a shape any client of this API can read: the GUI parses
        CanonicalResponse and nothing else. Two kinds are worth telling apart from a bug:
          - ConfigError: the database is unreachable and the process is on the boot cache, the
            write failed, or the patch is not acceptable (an unknown or unpatchable field, a value
            the model rejects);
          - ValueError: the site/unit membership does not check out -- a bad request.
        """
        try:
            Config().patch_unit(patch, site_name=site_name, unit_name=unit_name)
        except (ConfigError, ValueError) as ex:
            logger.error(f"{function_name()}: could not patch the configuration of unit '{unit_name}': {ex}")
            return CanonicalResponse(errors=[f"could not patch the configuration of unit '{unit_name}': {ex}"])
        return CanonicalResponse_Ok

    def endpoint_config_set_in_maintenance(self, site_name: str, unit_name: str, in_maintenance: bool) -> CanonicalResponse:
        """Put a unit in or out of maintenance (the unit's own `in_maintenance` flag).

        One targeted write of that one field, through `Config.set_in_maintenance`, which is the
        flag's only writer: `set_unit` does not touch it, so this cannot be undone by a
        configuration form that was open before it. The unit must belong to the named site, and
        the site to this controller. It does not start or stop the unit: a unit put in maintenance
        while running keeps running until told otherwise (`startup` and `shutdown` refuse a unit
        in maintenance, and the supervisor's verb does the stopping).

        Every failure comes back in the envelope, like `set_unit`'s: a 500 is not a shape the GUI reads.
        """
        site = next((s for s in self.managed_sites() if s.name == site_name), None)
        if site is None:
            return CanonicalResponse(errors=[f"site '{site_name}' is not managed by this controller"])
        if unit_name not in site.unit_ids:
            return CanonicalResponse(errors=[f"unit '{unit_name}' does not belong to site '{site_name}'"])
        try:
            Config().set_in_maintenance(unit_name, in_maintenance)
        except (ConfigError, ValueError) as ex:
            logger.error(f"{function_name()}: could not change maintenance of unit '{unit_name}': {ex}")
            return CanonicalResponse(errors=[f"could not change maintenance of unit '{unit_name}': {ex}"])
        logger.info(f"unit '{unit_name}' {'is now' if in_maintenance else 'is no longer'} in maintenance")
        return CanonicalResponse(value={"unit": unit_name, "in_maintenance": in_maintenance})

    def endpoint_config_get_thar_filters(self) -> CanonicalResponse:
        return CanonicalResponse(value=Config().get_thar_filters())

    async def endpoint_simulate_move_fiber(self, instrument: SpecInstruments) -> CanonicalResponse:
        spec_api = SpecApi(site_name=self.preferred_site)
        await spec_api.put(method=f"/simulate/fiber_stage/{instrument}")
        return CanonicalResponse_Ok

    async def endpoint_simulate_lightpath(self, instrument: SpecInstruments, onoff: bool) -> CanonicalResponse:
        spec_api = SpecApi(site_name=self.preferred_site)
        await spec_api.put(
            method="/simulate/lightpath",
            params={"instrument": instrument, "onoff": onoff},
        )
        return CanonicalResponse_Ok

    async def endpoint_simulate_disperser(self, grating: GratingNames) -> CanonicalResponse:
        spec_api = SpecApi(site_name=self.preferred_site)
        await spec_api.put(method=f"/simulate/disperser_stage/{grating}")
        return CanonicalResponse_Ok

    async def endpoint_simulate_focus(self, preset: GratingNames) -> CanonicalResponse:
        spec_api = SpecApi(site_name=self.preferred_site)
        await spec_api.put(method=f"/simulate/focus_stage/{preset}")
        return CanonicalResponse_Ok

    def startup(self):
        pass

    def shutdown(self):
        """Gracefully shutdown all resources"""
        if self._shutdown_event.is_set():
            return  # Already shutting down

        logger.info("Controller shutdown initiated")
        self._shutdown_event.set()

        # Stop timers
        if hasattr(self, "fetch_timer") and self.fetch_timer:
            self.fetch_timer.cancel()
        if hasattr(self, "safety_monitor"):
            self.safety_monitor.stop()
        if hasattr(self, "enclosure_monitor"):
            self.enclosure_monitor.stop()

        # Shutdown executor gracefully
        if hasattr(self, "executor"):
            logger.info("Waiting for in-flight tasks to complete...")
            self.executor.shutdown(wait=True)

        logger.info("Controller shutdown complete")

    @property
    def api_router(self) -> APIRouter:
        base_path = Const.BASE_CONTROL_PATH
        router = APIRouter()

        tag = "Control"
        router.add_api_route(base_path + "/status", tags=[tag], endpoint=self.status)
        router.add_api_route(base_path + "/startup", tags=[tag], endpoint=self.startup)
        router.add_api_route(base_path + "/shutdown", tags=[tag], endpoint=self.shutdown)
        # Is it safe to observe: one centralised answer for the units, the scheduler and the rest.
        tag = "safety"
        safety_base = base_path + "/safety"
        router.add_api_route(safety_base + "/is_safe", tags=[tag], endpoint=self.endpoint_is_safe)
        router.add_api_route(safety_base + "/why_not_safe", tags=[tag], endpoint=self.endpoint_why_not_safe)
        router.add_api_route(safety_base + "/config", tags=[tag], endpoint=self.endpoint_safety_config)
        router.add_api_route(safety_base + "/enabled_sensors", tags=[tag], endpoint=self.endpoint_safety_enabled_sensors)
        router.add_api_route(safety_base + "/all_sensors", tags=[tag], endpoint=self.endpoint_safety_all_sensors)
        router.add_api_route(safety_base + "/sensor/{sensor_name}", tags=[tag], endpoint=self.endpoint_safety_sensor)
        router.add_api_route(safety_base + "/status", tags=[tag], endpoint=self.endpoint_safety_status)
        # The enclosures: roof open / closed, walls raised / lowered. Read-only.
        tag = "enclosure"
        enclosure_base = base_path + "/enclosure"
        router.add_api_route(enclosure_base + "/state", tags=[tag], endpoint=self.endpoint_enclosure_state)
        router.add_api_route(enclosure_base + "/list", tags=[tag], endpoint=self.endpoint_enclosure_list)
        tag = "Control"
        # The workload in progress, a plan or a batch: there is only ever one (6.6).
        router.add_api_route(base_path + "/abort", tags=[tag], endpoint=self.endpoint_abort, methods=["PUT"])

        tag = "Config"
        router.add_api_route(
            base_path + "/config/get_unit/{site_name}/{unit_name}",
            tags=[tag],
            endpoint=self.endpoint_config_get_unit,
        )
        router.add_api_route(
            base_path + "/config/sites",
            tags=[tag],
            endpoint=self.endpoint_config_sites,
        )
        router.add_api_route(
            base_path + "/config/patch_unit/{site_name}/{unit_name}",
            tags=[tag],
            endpoint=self.endpoint_config_patch_unit,
            # A change, with the named fields in the body. Registered without `methods` it is a GET.
            methods=["PUT"],
        )
        router.add_api_route(
            base_path + "/config/set_in_maintenance/{site_name}/{unit_name}",
            tags=[tag],
            endpoint=self.endpoint_config_set_in_maintenance,
            methods=["PUT"],
        )
        router.add_api_route(
            base_path + "/config/get_thar_filters",
            tags=[tag],
            endpoint=self.endpoint_config_get_thar_filters,
        )

        tag = "Unit"
        router.add_api_route(
            base_path + "/unit/{site_name}/{unit_name}/status",
            tags=[tag],
            endpoint=self.endpoint_unit_status,
        )
        router.add_api_route(
            base_path + "/unit/{site_name}/{unit_name}/startup",
            tags=[tag],
            endpoint=self.endpoint_unit_startup,
            methods=["PUT"],
        )
        router.add_api_route(
            base_path + "/unit/{site_name}/{unit_name}/shutdown",
            tags=[tag],
            endpoint=self.endpoint_unit_shutdown,
            methods=["PUT"],
        )

        router.add_api_route(
            base_path + "/units/{site_name}/dance",
            tags=[tag],
            endpoint=self.endpoint_units_dance,
            methods=["PUT"],
        )
        router.add_api_route(
            base_path + "/units/{site_name}/stop_dancing",
            tags=[tag],
            endpoint=self.endpoint_units_stop_dancing,
            methods=["PUT"],
        )
        router.add_api_route(
            base_path + "/units/{site_name}/sync_dance",
            tags=[tag],
            endpoint=self.endpoint_units_sync_dance,
            methods=["PUT"],
        )
        router.add_api_route(
            base_path + "/units/{site_name}/stop_sync_dancing",
            tags=[tag],
            endpoint=self.endpoint_units_stop_sync_dancing,
            methods=["PUT"],
        )

        tag = "Controller"
        router.add_api_route(
            base_path + "/controller_status",
            tags=[tag],
            endpoint=self.endpoint_controller_status,
        )
        # Power switch routes
        tag = "Power Switch"
        router.add_api_route(
            base_path + "/unit/{site_name}/{unit_name}/power_switch/status",
            tags=[tag],
            endpoint=self.endpoint_power_switch_status,
        )
        router.add_api_route(
            base_path + "/unit/{site_name}/{unit_name}/power_switch/get_outlet/{outlet_name}",
            tags=[tag],
            endpoint=self.endpoint_get_outlet,
        )
        router.add_api_route(
            base_path + "/unit/{site_name}/{unit_name}/power_switch/set_outlet/{outlet_name}/{state}",
            tags=[tag],
            endpoint=self.endpoint_set_outlet,
            methods=["PUT", "POST"],
        )
        self.planner.add_routes(router)
        Acquisitions(self).add_routes(router)

        # router.add_api_route(base_path + '/{unit}/expose', tags=[tag], endpoint=scheduler.units.{unit}.expose)
        # router.add_api_route(base_path + '/{unit}/move_to_coordinates', tags=[tag], "
        # f"endpoint=scheduler.units.{unit}.move_to_coordinates)

        # router.add_api_route(
        #     plans_base + "/execute_assigned_plan",
        #     tags=[tag],
        #     endpoint=self.execute_assigned_plan,
        # )
        router.add_api_route(
            base_path + "/notifications",
            methods=["PUT"],
            endpoint=self.notifications_endpoint,
        )
        # router.add_api_route(base_path + '/{unit}/expose', tags=[tag], endpoint=scheduler.units.{unit}.expose)
        # router.add_api_route(base_path + '/{unit}/move_to_coordinates', tags=[tag], "
        # f"endpoint=scheduler.units.{unit}.move_to_coordinates)

        # router.add_api_route(
        #     plans_base + "/execute_assigned_plan",   base_path + "/task_acquisition_path_notification",
        #     tags=[tag],"PUT"],
        #     endpoint=self.execute_assigned_plan,            tags=[tag],

        tag = "Simulation"
        router.add_api_route(
            base_path + "/simulate/fiber_stage",
            methods=["POST"],
            tags=[tag],
            endpoint=self.endpoint_simulate_move_fiber,
        )

        router.add_api_route(
            base_path + "/simulate/lightpath",
            methods=["POST"],
            tags=[tag],
            endpoint=self.endpoint_simulate_lightpath,
        )

        router.add_api_route(
            base_path + "/simulate/focus_stage",
            methods=["POST"],
            tags=[tag],
            endpoint=self.endpoint_simulate_focus,
        )

        router.add_api_route(
            base_path + "/simulate/disperser_stage",
            methods=["POST"],
            tags=[tag],
            endpoint=self.endpoint_simulate_disperser,
        )

        return router

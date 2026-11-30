"""The enclosures' state: is each one's roof open or closed, and its walls raised or lowered.

MAST will have two enclosures, `north` and `south`; only the north one exists. The north one's PLC is read
by an HTTP API on ocs-storage, which publishes its state as JSON at `<api_url>/api/state`. This
polls that panel, once per `POLL_INTERVAL`, for every enclosure the site config links to one (a building named
`north` or `south` with an `enclosure.api_url`), and decodes the answer with `common.models.enclosure`.

It reads the panel and never the PLC. The PLC tolerates one long-lived Modbus connection and wedges on rapid
reconnects, and `wao-roof-control` holds it; a second client here could disturb the roof controller. It also
only ever reads: nothing here can move a roof or a wall.

What it will not do is guess. An enclosure with no link is `not_yet`, not `closed`. One with a link whose panel
has not answered, or answered too long ago, or whose PLC the panel cannot read, is `unknown`. The links are read
from the config on every poll, so a link added when the south enclosure is built is picked up without a restart.
"""

from __future__ import annotations

import datetime
import threading
import time
from collections.abc import Callable
from typing import Any

import httpx

from common.canonical import CanonicalResponse
from common.config import Config
from common.config.local import ConfigError
from common.mast_logging import get_logger
from common.models.enclosure import (
    ENCLOSURE_NAMES,
    EnclosureName,
    EnclosureState,
    decode_panel_state,
    not_yet_state,
    unknown_state,
)
from common.utils import RepeatTimer

logger = get_logger(__name__)

POLL_INTERVAL = datetime.timedelta(seconds=5)
REQUEST_TIMEOUT = 3.0  # seconds; well inside POLL_INTERVAL


def fetch_panel_state(api_url: str) -> dict[str, Any]:
    """The panel's `/api/state` as a dict. Raises on any failure (no answer, an HTTP error, not JSON)."""
    # trust_env=False: this is a LAN address, and the machine's proxy settings must not get in the way.
    with httpx.Client(trust_env=False, timeout=REQUEST_TIMEOUT) as client:
        response = client.get(f"{api_url}/api/state")
        response.raise_for_status()
        body = response.json()
    if not isinstance(body, dict):
        raise TypeError(f"the panel did not answer with a JSON object: {str(body)[:80]!r}")
    return body


def links_from_site(site: Any) -> dict[str, str]:
    """`{enclosure name: panel URL}` for the buildings of `site` that are enclosures with a link."""
    links: dict[str, str] = {}
    for building in getattr(site, "buildings", None) or []:
        name = building.names[0] if building.names else None
        if name in ENCLOSURE_NAMES and building.enclosure is not None:
            links[name] = building.enclosure.api_url
    return links


def _links_from_config() -> dict[str, str]:
    site = Config().local_site
    return links_from_site(site) if site is not None else {}


class EnclosureMonitor:
    def __init__(
        self,
        *,
        links: Callable[[], dict[str, str]] = _links_from_config,
        fetch: Callable[[str], dict[str, Any]] = fetch_panel_state,
        interval: datetime.timedelta = POLL_INTERVAL,
        clock: Callable[[], float] = time.monotonic,
    ):
        """`links` gives `{enclosure name: panel URL}`, read afresh on every poll; by default the site config's."""
        self._links = links
        self._fetch = fetch
        self._interval = interval
        self._clock = clock
        self._timer: RepeatTimer | None = None
        self._lock = threading.Lock()
        self._current: dict[str, str] = {}
        self._links_known = False  # until the links have been read once, which enclosures exist is not known
        self._latest: dict[str, tuple[dict[str, Any], float]] = {}  # name -> (panel's answer, when we got it)
        self._failing: dict[str, str] = {}  # name -> the reason it last failed, while it is failing
        self._logged: dict[str, tuple] = {}  # name -> the states last logged, so a change is one line

    # ---- lifecycle ----

    def start(self) -> None:
        if self._timer is not None:
            return
        self._refresh_links()  # a config read, no network: after this `not_yet` and `unknown` are told apart
        self._timer = RepeatTimer(self._interval.total_seconds(), self.poll)
        self._timer.start()
        # The first answer should not wait a whole interval: until it comes every state is `unknown`.
        threading.Thread(target=self.poll, name="enclosure-first-poll", daemon=True).start()

    def stop(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    # ---- the poll ----

    def poll(self) -> None:
        """One cycle. Never raises: a monitor that dies silently leaves the last state looking current."""
        try:
            self._refresh_links()
            for name, url in list(self._current.items()):
                self._read(name, url)
        except Exception:
            logger.exception("enclosure poll failed")

    def _refresh_links(self) -> None:
        try:
            links = self._links()
        except ConfigError as e:
            logger.warning(f"enclosure links not refreshed, keeping the previous ones: {e}")
            return
        with self._lock:
            for gone in set(self._current) - set(links):
                self._latest.pop(gone, None)
                self._failing.pop(gone, None)
                self._logged.pop(gone, None)
                logger.info(f"enclosure {gone}: no longer linked to a panel")
            for added in set(links) - set(self._current):
                logger.info(f"enclosure {added}: reading {links[added]}")
            self._current = dict(links)
            self._links_known = True

    def _read(self, name: str, url: str) -> None:
        try:
            raw = self._fetch(url)
        except Exception as e:  # noqa: BLE001 -- anything that stops an answer is the same to the caller
            reason = f"{type(e).__name__}: {e}"
            if self._failing.get(name) != reason:
                logger.warning(f"enclosure {name}: the panel at {url} did not answer: {reason}")
                self._failing[name] = reason
            return  # the last answer stays, and ages out
        with self._lock:
            self._latest[name] = (raw, self._clock())
        if name in self._failing:
            logger.info(f"enclosure {name}: the panel is answering again")
            del self._failing[name]
        self._log_changes(name)

    def _log_changes(self, name: str) -> None:
        state = self.state(name)
        key = (state.roof.state, state.walls.north.state, state.walls.east.state, state.mode, state.estop_normal)
        if self._logged.get(name) != key:
            self._logged[name] = key
            logger.info(
                f"enclosure {name}: roof {state.roof.state.value}, north wall {state.walls.north.state.value}, "
                f"east wall {state.walls.east.state.value} (mode {state.mode}, e-stop normal {state.estop_normal})"
            )

    # ---- the question ----

    def state(self, name: EnclosureName) -> EnclosureState:
        with self._lock:
            known = self._links_known
            linked = name in self._current
            latest = self._latest.get(name)
            now = self._clock()
        if not known:
            return unknown_state(name)  # which enclosures exist is not known yet: not "not yet"
        if not linked:
            return not_yet_state(name)
        if latest is None:
            return unknown_state(name)  # linked, but the panel has not answered yet
        raw, taken = latest
        return decode_panel_state(name, raw, age_s=max(now - taken, 0.0))

    def endpoint_enclosure_state(self, enclosure: EnclosureName = "north") -> CanonicalResponse:
        """`value`: one enclosure's roof (open / closed) and walls (raised / lowered). See `EnclosureState`."""
        return CanonicalResponse(value=self.state(enclosure).model_dump(mode="json"))

    def endpoint_enclosure_list(self) -> CanonicalResponse:
        """`value`: every enclosure, `[{"name", "installed"}]`; `installed` is false for one not built yet."""
        with self._lock:
            linked, known = set(self._current), self._links_known
        if not known:
            return CanonicalResponse(errors=["the enclosure links have not been read yet"])
        return CanonicalResponse(value=[{"name": n, "installed": n in linked} for n in ENCLOSURE_NAMES])

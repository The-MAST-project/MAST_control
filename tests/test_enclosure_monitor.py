"""The enclosure monitor: polling the PLC panel, and what it says while it cannot be sure."""

from __future__ import annotations

from types import SimpleNamespace

import httpx
import pytest
from fakes import bare_controller, make_site
from fastapi import FastAPI
from fastapi.testclient import TestClient

from common.config.local import ConfigError
from common.config.site import Building
from control.enclosure import EnclosureMonitor, fetch_panel_state, links_from_site

PANEL = "http://panel.test/plc/104"

# What the panel answered on 2026-11-30 with the enclosure as someone saw it: roof closed, both walls raised.
LIVE = {
    "online": True,
    "power_ok": True,
    "estop_normal": True,
    "mode": "AUTO",
    "LS": {"roofOpen": 1, "roofClosed": 0, "w1Open": 0, "w1Closed": 1, "w2Open": 1, "w2Closed": 0},
    "link": "ok",
    "ts": "2026-11-30T12:22:49.692Z",
}


class Harness:
    """A monitor whose clock, links and panel are in the test's hands."""

    def __init__(self, links=None):
        self.now = 1000.0
        self.links = {"north": PANEL} if links is None else links
        self.answer: dict | Exception = dict(LIVE)
        self.asked: list[str] = []
        self.monitor = EnclosureMonitor(links=lambda: self.links, fetch=self.fetch, clock=lambda: self.now)

    def fetch(self, url):
        self.asked.append(url)
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer

    def value(self, enclosure="north") -> dict:
        response = self.monitor.endpoint_enclosure_state(enclosure)
        assert response.succeeded, response.errors
        return response.value


@pytest.fixture
def h() -> Harness:
    return Harness()


def sections(v: dict):
    return v["roof"]["state"], v["walls"]["north"]["state"], v["walls"]["east"]["state"]


def test_a_poll_decodes_the_panel(h):
    h.monitor.poll()
    v = h.value()
    assert sections(v) == ("closed", "raised", "raised")
    assert v["enclosure"] == "north" and v["installed"] is True and v["stale"] is False
    assert (v["mode"], v["estop_normal"], v["power_ok"]) == ("AUTO", True, True)
    assert h.asked == [PANEL]


def test_north_is_the_default_enclosure(h):
    h.monitor.poll()
    assert h.monitor.endpoint_enclosure_state().value["enclosure"] == "north"


def test_an_enclosure_not_built_yet_is_not_yet_and_is_not_asked_about(h):
    h.monitor.poll()
    v = h.value("south")
    assert (v["enclosure"], v["installed"]) == ("south", False)
    assert sections(v) == ("not_yet", "not_yet", "not_yet")
    assert h.asked == [PANEL]  # only the north panel exists to be asked


def test_nothing_is_known_until_the_links_have_been_read(h):
    # Before that, which enclosures exist is not known: `unknown`, and above all not "not yet".
    assert sections(h.value("north")) == ("unknown", "unknown", "unknown")
    assert sections(h.value("south")) == ("unknown", "unknown", "unknown")
    assert h.monitor.endpoint_enclosure_list().failed


def test_a_linked_enclosure_the_panel_has_not_answered_yet_is_unknown(h):
    h.monitor._refresh_links()  # linked, but no poll has gone out
    v = h.value()
    assert v["installed"] is True and v["stale"] is True
    assert sections(v) == ("unknown", "unknown", "unknown")


def test_a_reading_that_ages_out_becomes_unknown_not_a_stale_closed(h):
    h.monitor.poll()
    h.now += 19
    assert h.value()["roof"]["state"] == "closed"
    h.now += 2  # 21 s since the answer
    v = h.value()
    assert v["stale"] is True and sections(v) == ("unknown", "unknown", "unknown")


def test_a_panel_that_stops_answering_keeps_the_last_reading_only_until_it_is_stale(h):
    h.monitor.poll()
    h.answer = httpx.ConnectError("no route")
    h.now += 5
    h.monitor.poll()  # fails
    assert h.value()["roof"]["state"] == "closed" and h.value()["age_s"] == 5
    h.now += 30
    h.monitor.poll()
    assert h.value()["roof"]["state"] == "unknown"


def test_a_panel_that_comes_back_is_believed_again(h):
    h.monitor.poll()
    h.answer = httpx.ConnectError("no route")
    h.now += 40
    h.monitor.poll()
    assert h.value()["stale"] is True
    h.answer = {**LIVE, "LS": {**LIVE["LS"], "roofOpen": 0, "roofClosed": 1}}
    h.monitor.poll()
    v = h.value()
    assert v["stale"] is False and v["roof"]["state"] == "open"


def test_a_plc_the_panel_cannot_read_is_unknown(h):
    h.answer = {**LIVE, "online": False}
    h.monitor.poll()
    v = h.value()
    assert v["link_ok"] is False and sections(v) == ("unknown", "unknown", "unknown")


def test_a_roof_in_motion_is_moving(h):
    h.answer = {**LIVE, "LS": {**LIVE["LS"], "roofOpen": 1, "roofClosed": 1}}
    h.monitor.poll()
    assert h.value()["roof"]["state"] == "moving"


def test_the_links_are_read_on_every_poll_so_a_new_enclosure_needs_no_restart(h):
    h.monitor.poll()
    assert h.value("south")["installed"] is False
    h.links = {"north": PANEL, "south": "http://panel.test/plc/105"}
    h.monitor.poll()
    assert h.asked[-2:] == [PANEL, "http://panel.test/plc/105"]
    assert h.value("south")["installed"] is True


def test_an_enclosure_whose_link_is_removed_is_not_yet_again_and_forgets_its_reading(h):
    h.monitor.poll()
    h.links = {}
    h.monitor.poll()
    assert h.value()["installed"] is False and h.value()["roof"]["state"] == "not_yet"


def test_a_config_that_cannot_be_read_keeps_the_links_it_had(h):
    h.monitor.poll()

    def broken():
        raise ConfigError("the database is down")

    h.monitor._links = broken
    h.monitor.poll()
    assert h.value()["installed"] is True


def test_the_list_says_which_enclosures_exist(h):
    h.monitor.poll()
    assert h.monitor.endpoint_enclosure_list().value == [
        {"name": "north", "installed": True},
        {"name": "south", "installed": False},
    ]


def test_poll_never_raises(h):
    h.answer = RuntimeError("anything")
    h.monitor.poll()
    h.monitor._links = lambda: 1 / 0
    h.monitor.poll()


# ---- the config, and the HTTP read ----


def test_links_come_from_the_buildings_named_north_or_south_that_have_one():
    site = SimpleNamespace(
        buildings=[
            Building(names=["north", "1"], unit_ids="1-10", enclosure={"api_url": f"{PANEL}/"}),
            Building(names=["south", "2"], unit_ids="11-20"),
            Building(names=["clamshell", "clam"], unit_ids="0", enclosure={"api_url": "http://x/plc/9"}),
        ]
    )
    assert links_from_site(site) == {"north": PANEL}  # the clamshell is not one of these enclosures


def test_the_fetch_reads_api_state_and_refuses_what_is_not_an_object(monkeypatch):
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["url"] = str(request.url)
        return httpx.Response(200, json=LIVE if "good" in str(request.url) else [1, 2])

    transport = httpx.MockTransport(handler)
    real = httpx.Client
    monkeypatch.setattr(httpx, "Client", lambda **kw: real(transport=transport, **kw))
    assert fetch_panel_state("http://good.test/plc/104")["mode"] == "AUTO"
    assert seen["url"] == "http://good.test/plc/104/api/state"
    with pytest.raises(TypeError):
        fetch_panel_state("http://bad.test/plc/104")


# ---- the routes ----


@pytest.fixture
def client(monkeypatch, h):
    controller = bare_controller(monkeypatch, sites=[make_site()])
    controller.planner = SimpleNamespace(add_routes=lambda router: None)
    controller.enclosure_monitor = h.monitor
    h.monitor.poll()
    app = FastAPI()
    app.include_router(controller.api_router)
    return TestClient(app)


BASE = "/mast/api/v1/control/enclosure"


def test_the_routes_are_registered_under_enclosure_with_their_own_tag(monkeypatch, h):
    controller = bare_controller(monkeypatch, sites=[make_site()])
    controller.planner = SimpleNamespace(add_routes=lambda router: None)
    controller.enclosure_monitor = h.monitor
    routes = {r.path: r for r in controller.api_router.routes}
    for leaf in ("state", "list"):
        assert routes[f"{BASE}/{leaf}"].tags == ["enclosure"]


def test_state_answers_for_north_by_default_and_for_south_on_request(client):
    north = client.get(f"{BASE}/state").json()
    assert north["value"]["enclosure"] == "north" and north["value"]["roof"]["state"] == "closed"
    south = client.get(f"{BASE}/state", params={"enclosure": "south"}).json()
    assert south["value"]["roof"]["state"] == "not_yet" and south["value"]["installed"] is False


@pytest.mark.parametrize("bad", ["east", "North", "", "clamshell", "1"])
def test_any_other_enclosure_is_an_error(client, bad):
    assert client.get(f"{BASE}/state", params={"enclosure": bad}).status_code == 422


def test_list_answers_over_http(client):
    assert client.get(f"{BASE}/list").json()["value"] == [
        {"name": "north", "installed": True},
        {"name": "south", "installed": False},
    ]

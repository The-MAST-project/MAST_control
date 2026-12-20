"""Putting a unit in or out of maintenance, through control."""

from __future__ import annotations

from typing import ClassVar

import pytest
from fakes import bare_controller, make_site

import control.controller as controller_module
from common.config.local import ConfigError


class FakeConfig:
    """Records what `set_in_maintenance` is asked; fails on demand."""

    calls: ClassVar[list[tuple[str, bool]]] = []
    fail_with: Exception | None = None

    def set_in_maintenance(self, unit_name: str, in_maintenance: bool) -> None:
        if FakeConfig.fail_with is not None:
            raise FakeConfig.fail_with
        FakeConfig.calls.append((unit_name, in_maintenance))


@pytest.fixture(autouse=True)
def _fake_config(monkeypatch):
    FakeConfig.calls = []
    FakeConfig.fail_with = None
    monkeypatch.setattr(controller_module, "Config", FakeConfig)


def _controller(monkeypatch):
    return bare_controller(monkeypatch, [make_site(unit_ids=["mast01", "mast02"])])


def test_a_unit_is_put_in_maintenance(monkeypatch):
    response = _controller(monkeypatch).endpoint_config_set_in_maintenance("ns", "mast01", True)

    assert response.succeeded
    assert response.value == {"unit": "mast01", "in_maintenance": True}
    assert FakeConfig.calls == [("mast01", True)]


def test_a_unit_is_taken_out_of_maintenance(monkeypatch):
    response = _controller(monkeypatch).endpoint_config_set_in_maintenance("ns", "mast02", False)

    assert response.succeeded
    assert FakeConfig.calls == [("mast02", False)]


@pytest.mark.parametrize(
    ("site", "unit", "why"),
    [("elsewhere", "mast01", "not managed"), ("ns", "mast09", "does not belong")],
)
def test_an_unknown_site_or_unit_is_refused_and_nothing_is_written(monkeypatch, site, unit, why):
    response = _controller(monkeypatch).endpoint_config_set_in_maintenance(site, unit, True)

    assert response.failed
    assert why in response.errors[0]
    assert FakeConfig.calls == []


@pytest.mark.parametrize("failure", [ConfigError("the database is unreachable"), ValueError("bad site")])
def test_a_failed_write_comes_back_in_the_envelope_not_as_a_500(monkeypatch, failure):
    FakeConfig.fail_with = failure

    response = _controller(monkeypatch).endpoint_config_set_in_maintenance("ns", "mast01", True)

    assert response.failed
    assert str(failure) in response.errors[0]
    assert "mast01" in response.errors[0]


def test_the_route_is_a_put_with_the_flag_in_the_query(monkeypatch):
    """Registered and callable over HTTP, not just as a method."""
    from unittest.mock import MagicMock

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    controller = _controller(monkeypatch)
    controller.planner = MagicMock()  # the router wires plan endpoints too; none is called here
    app = FastAPI()
    app.include_router(controller.api_router)
    client = TestClient(app)
    path = next(
        r.path for r in controller.api_router.routes if r.path.endswith("/config/set_in_maintenance/{site_name}/{unit_name}")
    )
    url = path.format(site_name="ns", unit_name="mast01")

    assert client.get(url, params={"in_maintenance": True}).status_code == 405
    response = client.put(url, params={"in_maintenance": "true"})

    assert response.status_code == 200
    assert response.json()["value"] == {"unit": "mast01", "in_maintenance": True}
    assert FakeConfig.calls == [("mast01", True)]

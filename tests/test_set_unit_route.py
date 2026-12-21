"""The route that saves a unit's configuration is a PUT (MAST_common#143, C2)."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from fakes import bare_controller, make_site
from fastapi import FastAPI
from fastapi.testclient import TestClient


@pytest.fixture
def client_and_url(monkeypatch):
    controller = bare_controller(monkeypatch, [make_site()])
    controller.planner = MagicMock()  # the router wires plan endpoints too; none is called here
    app = FastAPI()
    app.include_router(controller.api_router)
    path = next(r.path for r in controller.api_router.routes if r.path.endswith("/config/set_unit/{site_name}/{unit_name}"))
    return TestClient(app), path.format(site_name="ns", unit_name="mast01")


def test_the_save_route_accepts_only_put(client_and_url):
    client, url = client_and_url

    assert client.get(url).status_code == 405
    assert client.post(url, json={}).status_code == 405


def test_a_put_reaches_the_endpoint(client_and_url):
    """The GUI sends a PUT with the configuration as the JSON body. An empty body is refused by the
    endpoint's own validation (422) -- the request got past routing, which a 405 would not."""
    client, url = client_and_url

    assert client.put(url, json={}).status_code == 422

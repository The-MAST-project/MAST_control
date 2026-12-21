"""The route that changes a unit's configuration takes a patch of fields, by PUT (MAST_common#143)."""

from __future__ import annotations

from typing import ClassVar
from unittest.mock import MagicMock

import pytest
from fakes import bare_controller, make_site
from fastapi import FastAPI
from fastapi.testclient import TestClient

import control.controller as controller_module
from common.config.local import ConfigError


class FakeConfig:
    """Records what `patch_unit` is asked; fails on demand."""

    calls: ClassVar[list[tuple[dict, str | None, str | None]]] = []
    fail_with: Exception | None = None

    def patch_unit(self, patch, *, site_name=None, unit_name=None):
        if FakeConfig.fail_with is not None:
            raise FakeConfig.fail_with
        FakeConfig.calls.append((patch, site_name, unit_name))


@pytest.fixture(autouse=True)
def _fake_config(monkeypatch):
    FakeConfig.calls = []
    FakeConfig.fail_with = None
    monkeypatch.setattr(controller_module, "Config", FakeConfig)


@pytest.fixture
def client_and_url(monkeypatch):
    controller = bare_controller(monkeypatch, [make_site()])
    controller.planner = MagicMock()  # the router wires plan endpoints too; none is called here
    app = FastAPI()
    app.include_router(controller.api_router)
    path = next(
        r.path for r in controller.api_router.routes if r.path.endswith("/config/patch_unit/{site_name}/{unit_name}")
    )
    return TestClient(app), path.format(site_name="ns", unit_name="mast01")


def test_the_route_accepts_only_put(client_and_url):
    client, url = client_and_url

    assert client.get(url).status_code == 405
    assert client.post(url, json={}).status_code == 405


def test_the_body_is_handed_on_as_the_patch(client_and_url):
    client, url = client_and_url

    response = client.put(url, json={"focuser": {"known_as_good_position": 90}})

    assert response.status_code == 200
    assert response.json()["value"] == "ok"
    assert FakeConfig.calls == [({"focuser": {"known_as_good_position": 90}}, "ns", "mast01")]


@pytest.mark.parametrize(
    "failure", [ConfigError("'mount.speeed' is not a field"), ValueError("invalid site/unit membership")]
)
def test_a_refused_patch_comes_back_in_the_envelope_not_as_a_500(client_and_url, failure):
    client, url = client_and_url
    FakeConfig.fail_with = failure

    response = client.put(url, json={"mount": {"speeed": 2}})

    assert response.status_code == 200
    assert response.json()["errors"], "the GUI reads CanonicalResponse and nothing else"
    assert str(failure) in response.json()["errors"][0]


def test_a_body_that_is_not_an_object_is_refused_by_the_route(client_and_url):
    client, url = client_and_url

    assert client.put(url, json=[1, 2]).status_code == 422
    assert FakeConfig.calls == []

"""`StarshipHttpHook` turns a disabled Starship endpoint into an error naming the env var that turns it on."""

import pytest
import requests

from astronomer_starship.providers.starship.hooks.starship import (
    StarshipFeatureDisabledError,
    StarshipHttpHook,
    raise_for_status,
)

URL = "https://target.example.com/api/starship/variables"


def response(status, body):
    res = requests.Response()
    res.status_code = status
    res.url = URL
    res._content = body.encode()
    return res


def test_disabled_endpoint_names_env_var():
    body = '{"error": "This endpoint is disabled.", "env_var": "AIRFLOW__STARSHIP__ENABLE_VARIABLES"}'
    with pytest.raises(StarshipFeatureDisabledError, match="AIRFLOW__STARSHIP__ENABLE_VARIABLES=True") as e:
        raise_for_status(response(404, body))
    assert e.value.env_var == "AIRFLOW__STARSHIP__ENABLE_VARIABLES"
    assert URL in str(e.value)


@pytest.mark.parametrize("body", ["Not Found", '{"detail": "Not Found"}', "[]"])
def test_other_404s_raise_http_error(body):
    with pytest.raises(requests.HTTPError):
        raise_for_status(response(404, body))


def test_success_does_not_raise():
    raise_for_status(response(200, "[]"))


def test_hook_uses_it(monkeypatch):
    body = '{"error": "disabled", "env_var": "AIRFLOW__STARSHIP__ENABLE_CONNECTIONS"}'

    class FakeSession:
        def get(self, url):
            return response(404, body)

    hook = StarshipHttpHook(http_conn_id="target")
    monkeypatch.setattr(hook, "get_conn", FakeSession)
    monkeypatch.setattr(hook, "url_from_endpoint", lambda endpoint: URL)
    with pytest.raises(StarshipFeatureDisabledError, match="AIRFLOW__STARSHIP__ENABLE_CONNECTIONS"):
        hook.get_connections()

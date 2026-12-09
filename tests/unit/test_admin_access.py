"""Access-control tests for the site setup area."""

from types import SimpleNamespace

import dash_bootstrap_components as dbc
import pytest
from callbacks import _registration as registration
from dash import Dash, no_update
from dash.exceptions import PreventUpdate
from layouts.admin import admin_layout
from layouts.common import navbar


def _find_components(component, component_type):
    """Return all descendants of a Dash component matching a type."""
    matches = []
    if isinstance(component, component_type):
        matches.append(component)

    children = getattr(component, "children", None)
    if isinstance(children, (list, tuple)):
        for child in children:
            matches.extend(_find_components(child, component_type))
    elif children is not None:
        matches.extend(_find_components(children, component_type))

    return matches


@pytest.mark.unit
def test_regular_user_sees_site_setup_but_not_privileged_tabs():
    """Regular users can reach site setup without covariate or user controls."""
    user = SimpleNamespace(name="Regular User", is_admin=False)

    nav_links = _find_components(navbar(user), dbc.NavLink)
    admin_link = next(link for link in nav_links if link.href == "/admin")
    assert admin_link.children == "Admin"

    tabs = {tab.tab_id: tab for tab in _find_components(admin_layout(user), dbc.Tab)}
    assert getattr(tabs["tab-site-uploads"], "tab_style", None) is None
    assert getattr(tabs["tab-covariates"], "tab_style", None) == {"display": "none"}
    assert getattr(tabs["tab-users"], "tab_style", None) == {"display": "none"}


@pytest.mark.unit
def test_admin_sees_all_setup_tabs():
    """Administrators retain access to all existing setup tabs."""
    user = SimpleNamespace(name="Administrator", is_admin=True)

    tabs = {tab.tab_id: tab for tab in _find_components(admin_layout(user), dbc.Tab)}
    assert getattr(tabs["tab-site-uploads"], "tab_style", None) is None
    assert getattr(tabs["tab-covariates"], "tab_style", None) == {}
    assert getattr(tabs["tab-users"], "tab_style", None) == {}


@pytest.fixture
def user_actions(mocker):
    app = Dash(__name__, suppress_callback_exceptions=True)
    app.layout = admin_layout(SimpleNamespace(name="Administrator", is_admin=True))
    registration.register_callbacks(app)
    callbacks = {
        entry["callback"].__wrapped__.__name__: entry["callback"].__wrapped__
        for entry in app.callback_map.values()
        if "callback" in entry
    }
    mocker.patch.object(
        registration,
        "get_current_user",
        return_value=SimpleNamespace(is_admin=True, session_id="session"),
    )
    mocker.patch("session_store.get_access_token", return_value="admin-token")
    return app, callbacks


@pytest.mark.parametrize(
    "action,status,role,show_role",
    [
        ("approve", "pending", "", True),
        ("approve", "revoked", "admin", True),
        ("role", "active", "admin", True),
        ("revoke", "active", "member", False),
        ("delete", "pending", "", False),
    ],
)
def test_row_action_dialog_targets_user(user_actions, action, status, role, show_role):
    app, _ = user_actions
    key = next(k for k in app.callback_map if "admin-user-action-modal.is_open" in k)
    outputs = app.callback_map[key]["output"]
    row = {
        "id": "u1",
        "name": "Selected User",
        "email": "selected@example.com",
        "app_access": status,
        "app_role": role,
    }

    def post(value, trigger="user-management-table.cellRendererData"):
        return app.server.test_client().post(
            "/_dash-update-component",
            json={
                "output": key,
                "outputs": [
                    {"id": o.component_id, "property": o.component_property}
                    for o in outputs
                ],
                "inputs": [
                    {
                        "id": "user-management-table",
                        "property": "cellRendererData",
                        "value": {"value": value},
                    },
                    {
                        "id": "admin-user-action-cancel",
                        "property": "n_clicks",
                        "value": 1,
                    },
                    {
                        "id": "admin-user-action-confirm",
                        "property": "n_clicks",
                        "value": 0,
                    },
                ],
                "state": [
                    {
                        "id": "user-management-table",
                        "property": "rowData",
                        "value": [row],
                    }
                ],
                "changedPropIds": [trigger],
            },
        )

    response = post({"action": action, "user_id": "u1"})
    assert response.status_code == 200
    opened = response.json["response"]
    assert opened["admin-user-action-modal"]["is_open"]
    assert opened["admin-user-action"]["data"] == {"action": action, "user_id": "u1"}
    assert "selected@example.com" in opened["admin-user-action-target"]["children"]
    assert opened["admin-role-select"]["value"] == (role or "member")
    assert opened["admin-role-controls"]["style"] == (
        {} if show_role else {"display": "none"}
    )
    assert post({"action": action, "user_id": "missing"}).status_code == 204
    assert post({"action": "invalid", "user_id": "u1"}).status_code == 204
    if status != "active":
        assert post({"action": "revoke", "user_id": "u1"}).status_code == 204
    closed = post({}, "admin-user-action-cancel.n_clicks")
    assert closed.json["response"]["admin-user-action-modal"]["is_open"] is False
    assert "admin-user-action" not in closed.json["response"]


@pytest.mark.parametrize(
    "action,status,role",
    [
        ("approve", "active", "admin"),
        ("role", "active", "member"),
        ("revoke", "revoked", None),
    ],
)
def test_confirmed_row_access_action(user_actions, mocker, action, status, role):
    _, callbacks = user_actions
    update = mocker.patch.object(registration, "set_app_user_access")
    result, refresh = callbacks["handle_admin_user_action"](
        1, {"action": action, "user_id": "u1"}, role, 4
    )
    update.assert_called_once_with("admin-token", "u1", status, role=role)
    assert result.color == "success"
    assert refresh == 5


def test_row_action_deletes_only_confirmed_target_and_checks_admin(
    user_actions, mocker
):
    _, callbacks = user_actions
    delete = mocker.patch.object(
        registration, "delete_user_data", return_value={"tasks": 2}
    )
    confirm = callbacks["handle_admin_user_action"]
    selection = {"action": "delete", "user_id": "u1"}
    with pytest.raises(PreventUpdate):
        confirm(0, selection, None, 4)
    delete.assert_not_called()
    result, refresh = confirm(1, selection, None, 4)
    delete.assert_called_once_with("u1")
    assert result.color == "success"
    assert refresh is no_update
    delete.reset_mock()
    mocker.patch.object(
        registration, "get_current_user", return_value=SimpleNamespace(is_admin=False)
    )
    result, refresh = confirm(2, selection, None, 4)
    assert result.color == "danger"
    delete.assert_not_called()


def test_row_action_access_error_is_displayed(user_actions, mocker):
    _, callbacks = user_actions
    mocker.patch.object(
        registration,
        "set_app_user_access",
        side_effect=registration.AppUsersError("Cannot change your own access."),
    )
    result, refresh = callbacks["handle_admin_user_action"](
        1, {"action": "revoke", "user_id": "u1"}, None, 4
    )
    assert result.color == "danger"
    assert "own access" in result.children
    assert refresh is no_update

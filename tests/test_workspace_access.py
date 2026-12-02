from web_access import session_allowed


def test_local_browser_and_whitelisted_tailnet_session():
    assert session_allowed("127.0.0.1", {"Host": "localhost:8501"}, None, "")
    assert session_allowed("127.0.0.1", {"Tailscale-User-Login": "Owner@example.org"}, None,
                           "owner@example.org")


def test_only_authorized_sessions_enter_the_workspace():
    assert not session_allowed("0.0.0.0", {"Host": "localhost"}, None, "")
    assert not session_allowed("127.0.0.1", {"Host": "workspace.example.org"}, None, "")
    assert not session_allowed("127.0.0.1", {"Host": "localhost", "X-Forwarded-For": "client"}, None, "")
    assert not session_allowed("127.0.0.1", {"Tailscale-User-Login": "member@example.org"}, None,
                               "owner@example.org")

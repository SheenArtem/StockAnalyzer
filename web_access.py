"""Access policy for the private StockAnalyzer workspace behind a loopback listener."""
import os
from urllib.parse import urlsplit

import streamlit as st

_LOOPBACK_HOSTS = {'localhost', '127.0.0.1', '::1'}


def session_allowed(bind_address, headers, peer_address, allowed_users):
    if bind_address not in _LOOPBACK_HOSTS:
        return False
    login = headers.get('Tailscale-User-Login', '').strip().casefold()
    if login:
        return login in {user.strip().casefold() for user in allowed_users.split(',') if user.strip()}

    # A direct local browser needs no tailnet login. All proxied sessions need one.
    if peer_address not in (None, '127.0.0.1', '::1'):
        return False
    if any(k.lower().startswith(('forwarded', 'x-forwarded-', 'x-real-ip', 'tailscale-')) for k in headers):
        return False
    try:
        host = urlsplit('//' + headers.get('Host', '')).hostname
        origin = headers.get('Origin')
        return host in _LOOPBACK_HOSTS and (not origin or urlsplit(origin).hostname in _LOOPBACK_HOSTS)
    except ValueError:
        return False


def require_workspace_access():
    if not session_allowed(st.get_option('server.address'), st.context.headers,
                           st.context.ip_address, os.getenv('STOCKANALYZER_TAILSCALE_USERS', '')):
        st.error('此工作區限本機或已授權的 Tailscale 帳號使用。')
        st.stop()

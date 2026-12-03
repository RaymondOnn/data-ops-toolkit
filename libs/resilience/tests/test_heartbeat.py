import os
from unittest.mock import MagicMock, patch

from resilience.heartbeat import Heartbeat


def test_heartbeat_initialization_enabled_when_socket_present():
    """GIVEN the environment variable NOTIFY_SOCKET is defined
    WHEN a Heartbeat instance is initialized
    THEN the heartbeat notifier is enabled
    """
    with patch.dict(os.environ, {"NOTIFY_SOCKET": "/run/systemd/notify"}):
        heartbeat = Heartbeat()
        assert heartbeat._enabled is True


def test_heartbeat_initialization_disabled_when_socket_absent():
    """GIVEN the environment variable NOTIFY_SOCKET is absent
    WHEN a Heartbeat instance is initialized
    THEN the heartbeat notifier is disabled
    """
    with patch.dict(os.environ, {}, clear=True):
        heartbeat = Heartbeat()
        assert heartbeat._enabled is False


def test_heartbeat_ping_sends_notification_when_enabled():
    """GIVEN an enabled heartbeat instance
    WHEN ping is called
    THEN the watchdog notification is transmitted with the exact expected payload
    """
    with patch.dict(os.environ, {"NOTIFY_SOCKET": "/run/systemd/notify"}):
        heartbeat = Heartbeat()
        heartbeat._notifier = MagicMock()

        heartbeat.ping()

        heartbeat._notifier.notify.assert_called_once_with("WATCHDOG=1")


def test_heartbeat_ready_sends_notification_when_enabled():
    """GIVEN an enabled heartbeat instance
    WHEN ready is called
    THEN the ready notification is transmitted with the exact expected payload
    """
    with patch.dict(os.environ, {"NOTIFY_SOCKET": "/run/systemd/notify"}):
        heartbeat = Heartbeat()
        heartbeat._notifier = MagicMock()

        heartbeat.ready()

        heartbeat._notifier.notify.assert_called_once_with("READY=1")

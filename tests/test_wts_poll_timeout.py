"""Poll-timeout policy of the WTS transport (runs on every platform)."""
from rdpflux.windows_wts import READ_TIMEOUT_MS


def test_fallback_poll_is_never_short():
    # A WTSVirtualChannelRead that times out can still complete inside the RDP stack and
    # its message is lost; a 10 ms busy poll dropped messages under upload load.
    assert READ_TIMEOUT_MS >= 100

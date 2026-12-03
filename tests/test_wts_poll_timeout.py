"""Poll-timeout policy of the WTS transport (pure function: runs on every platform)."""
from rdpflux.windows_wts import ACTIVE_READ_TIMEOUT_MS, ACTIVE_WINDOW, READ_TIMEOUT_MS, read_timeout_ms


def test_busy_channel_polls_quickly():
    assert read_timeout_ms(0.0) == ACTIVE_READ_TIMEOUT_MS
    assert read_timeout_ms(ACTIVE_WINDOW - 0.01) == ACTIVE_READ_TIMEOUT_MS
    assert ACTIVE_READ_TIMEOUT_MS <= 20, "a pending write waits at most one poll"


def test_idle_channel_keeps_the_long_poll():
    assert read_timeout_ms(ACTIVE_WINDOW) == READ_TIMEOUT_MS
    assert read_timeout_ms(float("inf")) == READ_TIMEOUT_MS

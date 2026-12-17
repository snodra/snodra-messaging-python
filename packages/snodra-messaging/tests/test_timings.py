from snodra._timings import DEFAULT_TIMINGS


def test_default_timings() -> None:
    t = DEFAULT_TIMINGS
    assert (t.heartbeat_before_ack, t.handshake_timeout, t.silent_intervals, t.keepalive_time, t.keepalive_timeout) == (
        3.0,
        10.0,
        3,
        10.0,
        5.0,
    )
    assert (t.deregister_wait, t.subscription_end, t.handler_drain, t.close_wait) == (1.0, 2.0, 5.0, 2.0)
    assert (t.prepare_bound, t.prepare_cancel_after) == (8.0, 5.0)
    assert (t.permit_batch, t.permit_flush_after) == (16, 0.05)
    assert (t.guard_margin, t.fallback_max_timeout, t.default_deadline, t.retry_min_remaining) == (1.0, 60.0, 5.0, 0.25)
    assert t.max_unwritten_moves == 8
    assert (t.jwks_min_refresh, t.jwks_fetch_timeout, t.jwt_leeway) == (30.0, 5.0, 60.0)
    assert (t.token_fetch_timeout, t.default_token_lifetime, t.min_refresh_margin, t.token_retry) == (
        10.0,
        60.0,
        5.0,
        (1.0, 30.0),
    )
    assert (t.cert_check_interval, t.roll_delay_max, t.roll_idle_limit, t.roll_reconnect_limit) == (
        3.0,
        30.0,
        10.0,
        30.0,
    )
    assert t.default_credit == 64  # Request.initial_credit 0 reads as 64 at the hub


def test_default_timings_of_several_hubs() -> None:
    t = DEFAULT_TIMINGS
    assert (t.status_interval, t.dns_refresh) == (5.0, 30.0)
    assert (t.dns_drain_limit, t.max_unwritten_moves) == (65.0, 8)


def test_the_event_timings() -> None:
    t = DEFAULT_TIMINGS
    assert (t.event_handler_backoff, t.event_resubscribe_min, t.event_resubscribe_max) == (1.0, 1.0, 30.0)
    assert t.event_resubscribe_stable == 30.0
    assert (t.processor_control_poll, t.dead_letter_sample, t.dead_letter_publish_timeout) == (5.0, 30.0, 30.0)
    assert (t.reset_execute_limit, t.reset_lease_extension, t.reset_finished_kept) == (120.0, 10.0, 60.0)
    assert t.gauge_sample == 5.0
    assert t.saga_gauge_sample == 15.0


def test_a_duration_in_a_text_is_the_largest_exact_unit() -> None:
    from snodra import duration_text, duration_text_ms

    cases = [
        (0, "0ms"),
        (0.0004, "0ms"),
        (0.3, "300ms"),
        (0.001, "1ms"),
        (5, "5s"),
        (90, "90s"),
        (120, "2m"),
        (3600, "1h"),
        (86400, "1d"),
        (90000, "25h"),
        (45.001, "45001ms"),
        (0.0009, "0ms"),
    ]
    for seconds, text in cases:
        assert duration_text(seconds) == text, seconds
    assert duration_text_ms(300) == "300ms"
    assert duration_text_ms(5_000) == "5s"
    assert duration_text_ms(120_000) == "2m"
    assert duration_text_ms(1_000) == "1s"

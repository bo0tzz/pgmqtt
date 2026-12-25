#!/usr/bin/env python3
"""
Run the Eclipse Paho MQTT conformance suite against a running pgmqttd.

Usage:
    python3 paho-conformance.py --paho /path/to/paho.mqtt.testing \
        --host 127.0.0.1 --port 11883 --version 5

The Paho driver scripts use getopt + unittest.main in a way that makes
running individual tests with custom host/port awkward. This wrapper sets
all the module-level globals the __main__ block would have set, then runs
unittest.main on the requested test module.

The suite is cloned at upstream HEAD, so the tests this script finds can
change under it. It fails, whatever the tests themselves do, when:
  - a suite has no tests, or lacks a test named in EXPECTED_TESTS;
  - an --only or --known-flaky name is not a test of a suite it applies to;
  - a test is skipped.
A test upstream adds runs as a hard test and is reported as new.
"""
from __future__ import annotations

import argparse
import importlib.util
import os
import signal
import socket
import sys
import unittest


# What upstream had on 2026-10-31 (fdab9d2). A test that upstream renames
# or removes would otherwise just leave the run, and "9/10 passing"
# would become "8/9 passing". Update a list when upstream really changes.
EXPECTED_TESTS = {
    "311": frozenset({
        "testBasic",
        "test_dollar_topics",
        "test_keepalive",
        "test_offline_message_queueing",
        "test_overlapping_subscriptions",
        "test_redelivery_on_reconnect",
        "test_retained_messages",
        "test_subscribe_failure",
        "test_unsubscribe",
        "test_zero_length_clientid",
    }),
    "5": frozenset({
        "test_assigned_clientid",
        "test_basic",
        "test_client_topic_alias",
        "test_dollar_topics",
        "test_flow_control1",
        "test_flow_control2",
        "test_keepalive",
        "test_maximum_packet_size",
        "test_offline_message_queueing",
        "test_overlapping_subscriptions",
        "test_payload_format",
        "test_publication_expiry",
        "test_redelivery_on_reconnect",
        "test_request_response",
        "test_retained_message",
        "test_server_keep_alive",
        "test_server_topic_alias",
        "test_session_expiry",
        "test_shared_subscriptions",
        "test_subscribe_failure",
        "test_subscribe_identifiers",
        "test_subscribe_options",
        "test_unsubscribe",
        "test_user_properties",
        "test_will_delay",
        "test_will_message",
        "test_zero_length_clientid",
    }),
}


def _parse_known_flaky(spec: str) -> tuple[dict[str, set[str]], list[str]]:
    """Returns the flaky names per suite, and the entries that name no test."""
    flaky: dict[str, set[str]] = {v: set() for v in EXPECTED_TESTS}
    stale = []
    for entry in (e.strip() for e in spec.split(",")):
        if not entry:
            continue
        version, sep, name = entry.partition(":")
        if sep and version not in EXPECTED_TESTS:
            stale.append(entry)
            continue
        suites = [version] if sep else [v for v in EXPECTED_TESTS if entry in EXPECTED_TESTS[v]]
        name = name if sep else entry
        if not suites or any(name not in EXPECTED_TESTS[v] for v in suites):
            stale.append(entry)
            continue
        for v in suites:
            flaky[v].add(name)
    return flaky, stale


def _import_module_from_path(path: str, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"could not import {path}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _setup_v311(ct, host: str, port: int) -> None:
    ct.host = host
    ct.port = port
    # Same defaults as the script's __main__ block.
    ct.topics = ("TopicA", "TopicA/B", "Topic/C", "TopicA/C", "/TopicA")
    ct.wildtopics = ("TopicA/+", "+/C", "#", "/#", "/+", "+/+", "TopicA/#")
    ct.nosubscribe_topics = ("test/nosubscribe",)


def _setup_v5(ct, host: str, port: int) -> None:
    # setData() in client_test5.py sets topics/wildtopics/nosubscribe_topics
    # but NOT topic_prefix — that only happens in __main__. Replicate that here
    # so test_shared_subscriptions doesn't NameError on topic_prefix.
    ct.host = host
    ct.port = port
    ct.topic_prefix = "client_test5/"
    ct.topics = [
        ct.topic_prefix + t
        for t in ["TopicA", "TopicA/B", "Topic/C", "TopicA/C", "/TopicA"]
    ]
    ct.wildtopics = [
        ct.topic_prefix + t
        for t in ["TopicA/+", "+/C", "#", "/#", "/+", "+/+", "TopicA/#"]
    ]
    ct.nosubscribe_topics = ("test/nosubscribe",)


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--paho", required=True, help="path to paho.mqtt.testing checkout")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=11883)
    p.add_argument("--version", choices=["311", "5", "both"], default="both")
    p.add_argument("--per-test-timeout", type=int, default=60,
                   help="seconds; tests that exceed this are reported as TIMEOUT")
    p.add_argument("--only", nargs="*", help="restrict to these test names")
    p.add_argument(
        "--known-flaky",
        default=(
            # Paho upstream `waitfor` typo (subscriber callback vs. publisher
            # callback).
            "5:test_request_response,5:test_subscribe_options,"
            # Out-of-scope (no ACLs, no shared subs).
            "test_subscribe_failure,5:test_shared_subscriptions"
        ),
        help="comma-separated test names whose failure is reported as "
             "FAIL(known-flaky) and does not affect the exit code: tests "
             "for features pgmqtt lacks, and tests that are not reliable. "
             "A name applies to every suite that has a test of that name; "
             "'5:name' or '311:name' applies to one suite. "
             "AGENTS.md explains each entry. Override with "
             "--known-flaky '' to make every test hard.",
    )
    args = p.parse_args()
    flaky_by_version, stale_flaky = _parse_known_flaky(args.known_flaky)
    if stale_flaky:
        print(f"=== --known-flaky names no test: {', '.join(stale_flaky)} ===", flush=True)
        return 1

    interop = os.path.join(args.paho, "interoperability")
    sys.path.insert(0, interop)

    # Python's signal.alarm only interrupts the main thread. Some Paho tests
    # block in a background thread on socket.recv. Set a global socket default
    # timeout so a wedged recv eventually raises socket.timeout and the test
    # fails fast instead of hanging the suite.
    socket.setdefaulttimeout(args.per_test_timeout - 1)

    overall_pass = True
    versions = ["311", "5"] if args.version == "both" else [args.version]

    def handler(_signum, _frame):
        raise TimeoutError("test exceeded per-test budget")

    unmatched_only = set(args.only or [])

    for version in versions:
        flaky = flaky_by_version[version]
        if version == "311":
            mod_path = os.path.join(interop, "client_test.py")
            ct = _import_module_from_path(mod_path, "client_test_v311")
            _setup_v311(ct, args.host, args.port)
        else:
            mod_path = os.path.join(interop, "client_test5.py")
            ct = _import_module_from_path(mod_path, "client_test_v5")
            _setup_v5(ct, args.host, args.port)

        discovered = sorted(m for m in dir(ct.Test) if m.startswith("test"))
        candidates = [m for m in discovered if args.only is None or m in args.only]
        unmatched_only -= set(candidates)

        print(f"\n=== Paho v{version} — {len(candidates)} tests ===", flush=True)
        if not discovered:
            print(f"=== v{version}: no tests found in {mod_path} ===", flush=True)
            overall_pass = False
        missing = sorted(EXPECTED_TESTS[version] - set(discovered))
        if missing:
            print(f"=== v{version}: expected tests not found upstream: {', '.join(missing)} ===", flush=True)
            overall_pass = False
        new = sorted(set(discovered) - EXPECTED_TESTS[version])
        if new:
            print(f"=== v{version}: new upstream tests, run as hard tests: {', '.join(new)} ===", flush=True)
        results = []
        for name in candidates:
            signal.signal(signal.SIGALRM, handler)
            signal.alarm(args.per_test_timeout)
            suite = unittest.TestLoader().loadTestsFromName(name, ct.Test)
            runner = unittest.TextTestRunner(verbosity=0, stream=open(os.devnull, "w"))
            try:
                r = runner.run(suite)
                if r.testsRun == 0 or r.skipped:
                    why = r.skipped[0][1][:160] if r.skipped else "no test ran"
                    results.append((name, "SKIP", why))
                elif r.wasSuccessful():
                    results.append((name, "PASS", ""))
                else:
                    why = ""
                    for f in r.failures + r.errors:
                        lines = [l for l in str(f[1]).strip().splitlines() if l]
                        why = lines[-1][:160] if lines else ""
                        break
                    results.append((name, "FAIL", why))
            except TimeoutError:
                results.append((name, "TIMEOUT", f">{args.per_test_timeout}s"))
            except Exception as e:
                results.append((name, "EXCEPT", str(e)[:160]))
            finally:
                signal.alarm(0)
            name_, status, why = results[-1]
            if status == "PASS":
                tag = "✓"
            elif name_ in flaky:
                tag = "⚠"
                status = "FAIL(known-flaky)"
            else:
                tag = "✗"
            print(f"  {tag} {name_:50s} {status} {why}", flush=True)

        passes = sum(1 for _, s, _ in results if s == "PASS")
        hard_fails = [n for n, s, _ in results if s != "PASS" and n not in flaky]
        flaky_fails = [n for n, s, _ in results if s != "PASS" and n in flaky]
        print(
            f"=== v{version}: {passes}/{len(results)} passing"
            + (f" (+{len(flaky_fails)} known-flaky)" if flaky_fails else "")
            + " ===",
            flush=True,
        )
        if hard_fails:
            print(f"=== v{version}: hard fails: {', '.join(hard_fails)} ===", flush=True)
            overall_pass = False

    if unmatched_only:
        print(f"\n=== --only names no test of the suites run: {', '.join(sorted(unmatched_only))} ===", flush=True)
        overall_pass = False

    return 0 if overall_pass else 1


if __name__ == "__main__":
    sys.exit(main())

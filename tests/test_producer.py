import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator, FormatChecker

from atc_producer.injector import INVALID_VARIANTS, Injector, make_invalid
from atc_producer.simulator import EMERGENCY_SQUAWKS, FleetSimulator, make_event_id
from atc_producer.sources import OpenSkySource, ReplaySource

SCHEMA = json.loads((Path(__file__).resolve().parents[1] / "schemas" / "telemetry_v1.schema.json").read_text("utf-8"))
VALIDATOR = Draft202012Validator(SCHEMA, format_checker=FormatChecker())
T0 = 1_800_000_000_000


def run_sim(seconds=130, n=10, seed=1):
    sim = FleetSimulator(n_aircraft=n, seed=seed, random_anomaly_rate=0.0)
    msgs = [m for t in range(seconds) for m in sim.step(T0 + t * 1000)]
    return sim, msgs


def test_messages_conform_to_schema():
    _, msgs = run_sim(seconds=30)
    for m in msgs:
        errors = list(VALIDATOR.iter_errors(m))
        assert not errors, (m, errors)


def test_simulator_is_deterministic():
    _, a = run_sim(seconds=20)
    _, b = run_sim(seconds=20)
    assert a == b


def test_event_id_is_deterministic_and_unique():
    assert make_event_id("abc123", 1) == make_event_id("abc123", 1)
    _, msgs = run_sim(seconds=30)
    assert len({m["event_id"] for m in msgs}) == len(msgs)


def test_demo_schedule_produces_every_alert_kind():
    sim, msgs = run_sim()
    assert {m["squawk"] for m in msgs} >= set(EMERGENCY_SQUAWKS)
    kinds = {e["kind"] for e in sim.events_log}
    assert kinds == {"SQUAWK_7500", "SQUAWK_7600", "SQUAWK_7700", "RAPID_DESCENT"}
    # descente rapide : au moins 3000 ft perdus en moins d'une minute sur l'avion 1
    icao = sim.fleet[1].icao24
    alts = [m["altitude_ft"] for m in msgs if m["icao24"] == icao][35:95]
    assert max(alts[i] - alts[i + 59] for i in range(len(alts) - 59)) >= 3000


def test_injector_duplicates_late_and_invalid(tmp_path):
    sim = FleetSimulator(n_aircraft=10, seed=3, random_anomaly_rate=0.0)
    manifest = (tmp_path / "m.jsonl").open("w", encoding="utf-8")
    inj = Injector(seed=1, duplicate_rate=0.05, invalid_rate=0.05, late_after_s=5, late_minutes=10, manifest=manifest)
    out = []
    for t in range(30):
        now = T0 + t * 1000
        out += inj.process(sim.step(now), float(t), now)
    manifest.close()
    kinds = [r.kind for r in out]
    assert kinds.count("LATE") == 1
    late = next(r for r in out if r.kind == "LATE")
    payload = json.loads(late.value)
    assert payload["event_id"] == make_event_id(payload["icao24"], payload["event_time_ms"])
    assert not list(VALIDATOR.iter_errors(payload))
    assert T0 + 5000 - payload["event_time_ms"] >= 10 * 60_000 - 1000

    dups = [r for r in out if r.kind == "DUPLICATE"]
    originals = {r.event_id: r.value for r in out if r.kind == "NORMAL"}
    assert dups and all(originals[d.event_id] == d.value for d in dups)  # octet pour octet

    invalid = [r for r in out if r.kind == "INVALID"]
    assert invalid
    for r in invalid:
        try:
            doc = json.loads(r.value)
        except json.JSONDecodeError:
            continue
        assert list(VALIDATOR.iter_errors(doc)), doc

    lines = [json.loads(l) for l in (tmp_path / "m.jsonl").read_text("utf-8").splitlines()]
    assert {l["type"] for l in lines} == {"DUPLICATE", "LATE", "INVALID"}


@pytest.mark.parametrize("variant", sorted(INVALID_VARIANTS))
def test_each_invalid_variant_breaks_the_schema(variant):
    _, msgs = run_sim(seconds=1, n=1)
    _, raw = make_invalid(msgs[0], variant)
    try:
        doc = json.loads(raw)
    except json.JSONDecodeError:
        assert variant == "truncated_json"
        return
    assert list(VALIDATOR.iter_errors(doc))


def test_replay_rebase_and_keep_time(tmp_path):
    _, msgs = run_sim(seconds=5, n=2)
    f = tmp_path / "r.jsonl"
    f.write_text("\n".join(json.dumps(m) for m in msgs), encoding="utf-8")
    kept = ReplaySource(str(f), rebase_time=False).next_batch(T0 + 10**9, 100.0)
    assert [m["event_id"] for m in kept] == [m["event_id"] for m in sorted(msgs, key=lambda m: m["event_time_ms"])]
    rebased = ReplaySource(str(f), rebase_time=True).next_batch(T0 + 10**9, 100.0)
    assert min(m["event_time_ms"] for m in rebased) == T0 + 10**9
    assert not set(m["event_id"] for m in rebased) & set(m["event_id"] for m in msgs)


def test_pseudonymization_keeps_format_and_is_stable():
    from atc_producer.privacy import Pseudonymizer
    _, msgs = run_sim(seconds=2, n=3)
    p1, p2 = Pseudonymizer("cle-de-test"), Pseudonymizer("autre-cle")
    out = [p1.apply(m) for m in msgs]
    for o, m in zip(out, msgs):
        assert not list(VALIDATOR.iter_errors(o))
        assert o["icao24"] != m["icao24"] and o["callsign"] is None
        assert o["icao24"] == p1.icao24(m["icao24"]) != p2.icao24(m["icao24"])
    with pytest.raises(ValueError):
        Pseudonymizer("")


def test_opensky_state_mapping():
    state = ["3c6444", "DLH9LF  ", "Germany", 1700000000, 1700000001, 2.35, 48.85, 10000.0,
             False, 230.0, 90.0, -5.0, None, 10050.0, "7700", False, 0]
    m = OpenSkySource((0, 0, 1, 1)).state_to_message(state)
    assert not list(VALIDATOR.iter_errors(m))
    assert m["callsign"] == "DLH9LF" and m["squawk"] == "7700"
    assert round(m["altitude_ft"]) == 32808

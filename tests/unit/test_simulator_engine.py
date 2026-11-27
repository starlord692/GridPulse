import math

import pytest
from gridpulse_shared.anomaly import AnomalyThresholds, evaluate_telemetry
from gridpulse_shared.schemas import SeverityLevel, SimulationScenario

from gridpulse_simulator.engine import GridSimulatorEngine, SimulatorConfig


@pytest.mark.unit
def test_simulator_generates_five_substations_and_seeded_determinism() -> None:
    eng1 = GridSimulatorEngine(SimulatorConfig(seed=42))
    eng2 = GridSimulatorEngine(SimulatorConfig(seed=42))

    b1 = eng1.generate_batch()
    b2 = eng2.generate_batch()

    assert len(b1) == 15  # 5 substations x 3 sensors each
    assert {e.substation_code for e in b1} == {
        "SUB-NORTH-01",
        "SUB-EAST-02",
        "SUB-WEST-03",
        "SUB-SOUTH-04",
        "SUB-CENTRAL-05",
    }
    for e1, e2 in zip(b1, b2, strict=True):
        assert e1.measurements == e2.measurements
        assert e1.simulated is True


@pytest.mark.unit
def test_simulator_three_phase_power_consistency() -> None:
    eng = GridSimulatorEngine(SimulatorConfig(seed=99))
    batch = eng.generate_batch()
    for evt in batch:
        m = evt.measurements
        expected_p = (math.sqrt(3.0) * m.voltage_kv * m.current_a * m.power_factor) / 1000.0
        assert abs(m.active_power_mw - expected_p) < 0.05


@pytest.mark.unit
def test_simulator_anomaly_scenarios_trigger_expected_severities() -> None:
    eng = GridSimulatorEngine(SimulatorConfig(seed=7))
    thresholds = AnomalyThresholds()
    events = eng.generate_batch(
        override_scenario=SimulationScenario.THERMAL_OVERLOAD,
        target_substation="SUB-NORTH-01",
    )
    north_events = [e for e in events if e.substation_code == "SUB-NORTH-01"]
    east_events = [e for e in events if e.substation_code == "SUB-EAST-02"]

    for evt in north_events:
        sev, _, _ = evaluate_telemetry(evt.measurements, thresholds)
        assert sev in (SeverityLevel.WARNING, SeverityLevel.CRITICAL)

    for evt in east_events:
        sev, _, _ = evaluate_telemetry(evt.measurements, thresholds)
        assert sev == SeverityLevel.NORMAL

import pytest
from gridpulse_shared.anomaly import AnomalyThresholds, evaluate_telemetry
from gridpulse_shared.schemas import AlertCategory, SeverityLevel, TelemetryMeasurements


@pytest.mark.unit
def test_nominal_readings_classify_normal() -> None:
    thresholds = AnomalyThresholds()
    measurements = TelemetryMeasurements(
        voltage_kv=13.82,
        current_a=310.0,
        frequency_hz=60.01,
        active_power_mw=7.1,
        reactive_power_mvar=2.1,
        power_factor=0.96,
        temperature_c=54.0,
    )
    severity, score, findings = evaluate_telemetry(measurements, thresholds)
    assert severity == SeverityLevel.NORMAL
    assert 0.0 <= score < 0.3
    assert findings == []


@pytest.mark.unit
def test_voltage_sag_warning_and_critical() -> None:
    thresholds = AnomalyThresholds()
    warning_m = TelemetryMeasurements(
        voltage_kv=12.9,  # ~6.5% sag
        current_a=300.0,
        frequency_hz=60.0,
        active_power_mw=6.4,
        reactive_power_mvar=1.8,
        power_factor=0.96,
        temperature_c=55.0,
    )
    sev_w, _, findings_w = evaluate_telemetry(warning_m, thresholds)
    assert sev_w == SeverityLevel.WARNING
    assert len(findings_w) == 1
    assert findings_w[0].category == AlertCategory.VOLTAGE_ANOMALY

    critical_m = warning_m.model_copy(update={"voltage_kv": 12.1})  # ~12.3% sag
    sev_c, _, findings_c = evaluate_telemetry(critical_m, thresholds)
    assert sev_c == SeverityLevel.CRITICAL
    assert findings_c[0].severity == SeverityLevel.CRITICAL


@pytest.mark.unit
def test_multi_factor_critical_escalation() -> None:
    thresholds = AnomalyThresholds()
    m = TelemetryMeasurements(
        voltage_kv=15.5,  # Critical swell
        current_a=450.0,
        frequency_hz=59.2,  # Critical under-frequency
        active_power_mw=9.5,
        reactive_power_mvar=5.2,
        power_factor=0.80,  # Critical low PF
        temperature_c=93.5,  # Critical thermal overload
    )
    sev, score, findings = evaluate_telemetry(m, thresholds)
    assert sev == SeverityLevel.CRITICAL
    assert score > 0.7
    categories = {f.category for f in findings}
    assert categories == {
        AlertCategory.VOLTAGE_ANOMALY,
        AlertCategory.FREQUENCY_ANOMALY,
        AlertCategory.THERMAL_OVERLOAD,
        AlertCategory.POWER_FACTOR_DEGRADATION,
    }

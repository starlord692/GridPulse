"""Deterministic, explainable anomaly detection rules for simulated grid telemetry.

NOTE: These thresholds are software simulation parameters for demonstration purposes.
They do not represent real-world utility protection relay or NERC/IEEE SCADA trip settings.
"""

from dataclasses import dataclass

from gridpulse_shared.config import Settings
from gridpulse_shared.schemas import (
    AlertCategory,
    AnomalyFinding,
    SeverityLevel,
    TelemetryMeasurements,
)


@dataclass(frozen=True, slots=True)
class AnomalyThresholds:
    nominal_voltage_kv: float = 13.8
    voltage_warning_pct: float = 5.0
    voltage_critical_pct: float = 10.0
    nominal_frequency_hz: float = 60.0
    frequency_warning_hz: float = 0.3
    frequency_critical_hz: float = 0.6
    temp_warning_c: float = 75.0
    temp_critical_c: float = 90.0
    power_factor_warning: float = 0.88
    power_factor_critical: float = 0.82

    @classmethod
    def from_settings(cls, settings: Settings) -> "AnomalyThresholds":
        return cls(
            nominal_voltage_kv=settings.grid_nominal_voltage_kv,
            voltage_warning_pct=settings.grid_voltage_warning_pct,
            voltage_critical_pct=settings.grid_voltage_critical_pct,
            nominal_frequency_hz=settings.grid_nominal_frequency_hz,
            frequency_warning_hz=settings.grid_frequency_warning_hz,
            frequency_critical_hz=settings.grid_frequency_critical_hz,
            temp_warning_c=settings.grid_temp_warning_c,
            temp_critical_c=settings.grid_temp_critical_c,
            power_factor_warning=settings.grid_power_factor_warning,
            power_factor_critical=settings.grid_power_factor_critical,
        )


def evaluate_telemetry(
    measurements: TelemetryMeasurements,
    thresholds: AnomalyThresholds,
) -> tuple[SeverityLevel, float, list[AnomalyFinding]]:
    """Evaluate measurements against deterministic simulation thresholds.

    Returns:
        Tuple of (overall_severity, normalized_anomaly_score [0.0-1.0], list[AnomalyFinding]).
    """
    findings: list[AnomalyFinding] = []

    # 1. Voltage deviation check (%)
    voltage_dev_pct = (
        abs(measurements.voltage_kv - thresholds.nominal_voltage_kv)
        / thresholds.nominal_voltage_kv
        * 100.0
    )
    if voltage_dev_pct >= thresholds.voltage_critical_pct:
        direction = "surge" if measurements.voltage_kv > thresholds.nominal_voltage_kv else "sag"
        findings.append(
            AnomalyFinding(
                metric="voltage_kv",
                category=AlertCategory.VOLTAGE_ANOMALY,
                severity=SeverityLevel.CRITICAL,
                observed_value=round(measurements.voltage_kv, 3),
                threshold_value=thresholds.voltage_critical_pct,
                message=(
                    f"Critical voltage {direction}: {measurements.voltage_kv:.2f} kV "
                    f"({voltage_dev_pct:.1f}% deviation from {thresholds.nominal_voltage_kv} kV)"
                ),
            )
        )
    elif voltage_dev_pct >= thresholds.voltage_warning_pct:
        direction = "high" if measurements.voltage_kv > thresholds.nominal_voltage_kv else "low"
        findings.append(
            AnomalyFinding(
                metric="voltage_kv",
                category=AlertCategory.VOLTAGE_ANOMALY,
                severity=SeverityLevel.WARNING,
                observed_value=round(measurements.voltage_kv, 3),
                threshold_value=thresholds.voltage_warning_pct,
                message=(
                    f"Voltage {direction} warning: {measurements.voltage_kv:.2f} kV "
                    f"({voltage_dev_pct:.1f}% deviation)"
                ),
            )
        )

    # 2. Frequency deviation check (Hz)
    freq_dev_hz = abs(measurements.frequency_hz - thresholds.nominal_frequency_hz)
    if freq_dev_hz >= thresholds.frequency_critical_hz:
        findings.append(
            AnomalyFinding(
                metric="frequency_hz",
                category=AlertCategory.FREQUENCY_ANOMALY,
                severity=SeverityLevel.CRITICAL,
                observed_value=round(measurements.frequency_hz, 4),
                threshold_value=thresholds.frequency_critical_hz,
                message=(
                    f"Critical frequency excursion: {measurements.frequency_hz:.3f} Hz "
                    f"(delta {freq_dev_hz:.3f} Hz)"
                ),
            )
        )
    elif freq_dev_hz >= thresholds.frequency_warning_hz:
        findings.append(
            AnomalyFinding(
                metric="frequency_hz",
                category=AlertCategory.FREQUENCY_ANOMALY,
                severity=SeverityLevel.WARNING,
                observed_value=round(measurements.frequency_hz, 4),
                threshold_value=thresholds.frequency_warning_hz,
                message=(
                    f"Frequency drift warning: {measurements.frequency_hz:.3f} Hz "
                    f"(delta {freq_dev_hz:.3f} Hz)"
                ),
            )
        )

    # 3. Equipment thermal check (Celsius)
    if measurements.temperature_c >= thresholds.temp_critical_c:
        findings.append(
            AnomalyFinding(
                metric="temperature_c",
                category=AlertCategory.THERMAL_OVERLOAD,
                severity=SeverityLevel.CRITICAL,
                observed_value=round(measurements.temperature_c, 2),
                threshold_value=thresholds.temp_critical_c,
                message=(
                    f"Critical transformer thermal overload: {measurements.temperature_c:.1f} °C "
                    f"(>= {thresholds.temp_critical_c:.1f} °C)"
                ),
            )
        )
    elif measurements.temperature_c >= thresholds.temp_warning_c:
        findings.append(
            AnomalyFinding(
                metric="temperature_c",
                category=AlertCategory.THERMAL_OVERLOAD,
                severity=SeverityLevel.WARNING,
                observed_value=round(measurements.temperature_c, 2),
                threshold_value=thresholds.temp_warning_c,
                message=(
                    f"Elevated equipment temperature: {measurements.temperature_c:.1f} °C "
                    f"(>= {thresholds.temp_warning_c:.1f} °C)"
                ),
            )
        )

    # 4. Power factor degradation check
    if measurements.power_factor <= thresholds.power_factor_critical:
        findings.append(
            AnomalyFinding(
                metric="power_factor",
                category=AlertCategory.POWER_FACTOR_DEGRADATION,
                severity=SeverityLevel.CRITICAL,
                observed_value=round(measurements.power_factor, 4),
                threshold_value=thresholds.power_factor_critical,
                message=(
                    f"Critical power factor degradation: {measurements.power_factor:.3f} "
                    f"(<= {thresholds.power_factor_critical:.2f})"
                ),
            )
        )
    elif measurements.power_factor <= thresholds.power_factor_warning:
        findings.append(
            AnomalyFinding(
                metric="power_factor",
                category=AlertCategory.POWER_FACTOR_DEGRADATION,
                severity=SeverityLevel.WARNING,
                observed_value=round(measurements.power_factor, 4),
                threshold_value=thresholds.power_factor_warning,
                message=(
                    f"Low power factor warning: {measurements.power_factor:.3f} "
                    f"(<= {thresholds.power_factor_warning:.2f})"
                ),
            )
        )

    if any(f.severity == SeverityLevel.CRITICAL for f in findings):
        overall = SeverityLevel.CRITICAL
    elif any(f.severity == SeverityLevel.WARNING for f in findings):
        overall = SeverityLevel.WARNING
    else:
        overall = SeverityLevel.NORMAL

    # Bounded explainable score [0.0, 1.0]
    raw_score = (
        min(voltage_dev_pct / (thresholds.voltage_critical_pct * 1.5), 1.0) * 0.35
        + min(freq_dev_hz / (thresholds.frequency_critical_hz * 1.5), 1.0) * 0.30
        + min(max(measurements.temperature_c - 40.0, 0.0) / 60.0, 1.0) * 0.25
        + min(max(1.0 - measurements.power_factor, 0.0) / 0.25, 1.0) * 0.10
    )
    anomaly_score = round(min(max(raw_score, 0.0), 1.0), 4)
    return overall, anomaly_score, findings

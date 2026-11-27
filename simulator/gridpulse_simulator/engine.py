"""Deterministic electrical grid telemetry simulation engine.

SAFETY NOTICE: All values are software-simulated for educational and portfolio demonstration.
This engine never connects to or issues commands to physical grid or SCADA infrastructure.
"""

import math
import random
from dataclasses import dataclass, field
from datetime import UTC, datetime
from uuid import uuid4

from gridpulse_shared.schemas import (
    SimulationScenario,
    TelemetryEventSchema,
    TelemetryMeasurements,
)


@dataclass(frozen=True)
class SimulatedSubstationProfile:
    substation_code: str
    base_load_mw: float
    sensor_codes: tuple[str, ...]


DEFAULT_PROFILES: tuple[SimulatedSubstationProfile, ...] = (
    SimulatedSubstationProfile(
        "SUB-NORTH-01", 68.0, ("SUB-NORTH-01-PMU-01", "SUB-NORTH-01-PMU-02", "SUB-NORTH-01-PMU-03")
    ),
    SimulatedSubstationProfile(
        "SUB-EAST-02", 84.0, ("SUB-EAST-02-PMU-01", "SUB-EAST-02-PMU-02", "SUB-EAST-02-PMU-03")
    ),
    SimulatedSubstationProfile(
        "SUB-WEST-03", 52.0, ("SUB-WEST-03-PMU-01", "SUB-WEST-03-PMU-02", "SUB-WEST-03-PMU-03")
    ),
    SimulatedSubstationProfile(
        "SUB-SOUTH-04", 95.0, ("SUB-SOUTH-04-PMU-01", "SUB-SOUTH-04-PMU-02", "SUB-SOUTH-04-PMU-03")
    ),
    SimulatedSubstationProfile(
        "SUB-CENTRAL-05",
        112.0,
        ("SUB-CENTRAL-05-PMU-01", "SUB-CENTRAL-05-PMU-02", "SUB-CENTRAL-05-PMU-03"),
    ),
)


@dataclass
class SimulatorConfig:
    scenario: SimulationScenario = SimulationScenario.NORMAL
    interval_seconds: float = 2.0
    seed: int = 42
    nominal_voltage_kv: float = 13.8
    nominal_frequency_hz: float = 60.0
    target_substation: str | None = None
    profiles: tuple[SimulatedSubstationProfile, ...] = field(default=DEFAULT_PROFILES)


class GridSimulatorEngine:
    """Generates deterministic, physically coherent simulated substation telemetry."""

    def __init__(self, config: SimulatorConfig | None = None) -> None:
        self.config = config or SimulatorConfig()
        self._rng = random.Random(self.config.seed)
        self._tick = 0

    def reset_seed(self, seed: int) -> None:
        self.config.seed = seed
        self._rng = random.Random(seed)
        self._tick = 0

    def _compute_measurements(
        self,
        profile: SimulatedSubstationProfile,
        scenario: SimulationScenario,
    ) -> TelemetryMeasurements:
        # Realistic baseline jitter
        voltage_kv = self.config.nominal_voltage_kv * (1.0 + self._rng.uniform(-0.014, 0.014))
        frequency_hz = self.config.nominal_frequency_hz + self._rng.uniform(-0.04, 0.04)
        power_factor = self._rng.uniform(0.93, 0.985)
        temperature_c = 48.0 + (profile.base_load_mw * 0.14) + self._rng.uniform(-2.0, 2.5)
        load_factor = 0.85 + 0.15 * math.sin(self._tick * 0.25) + self._rng.uniform(-0.03, 0.03)

        # Apply controlled anomaly scenarios
        if scenario == SimulationScenario.VOLTAGE_SAG:
            voltage_kv = self.config.nominal_voltage_kv * self._rng.uniform(0.84, 0.91)
        elif scenario == SimulationScenario.VOLTAGE_SWELL:
            voltage_kv = self.config.nominal_voltage_kv * self._rng.uniform(1.07, 1.14)
        elif scenario == SimulationScenario.FREQUENCY_DRIFT:
            sign = -1.0 if self._rng.random() < 0.7 else 1.0
            frequency_hz = self.config.nominal_frequency_hz + sign * self._rng.uniform(0.35, 0.78)
        elif scenario == SimulationScenario.THERMAL_OVERLOAD:
            temperature_c = self._rng.uniform(79.0, 96.5)
            load_factor *= 1.25
        elif scenario == SimulationScenario.CASCADING_WARNING:
            voltage_kv = self.config.nominal_voltage_kv * self._rng.uniform(0.87, 0.925)
            frequency_hz = self.config.nominal_frequency_hz - self._rng.uniform(0.32, 0.65)
            temperature_c = self._rng.uniform(76.0, 91.5)
            power_factor = self._rng.uniform(0.80, 0.87)

        active_power_mw = max(1.0, profile.base_load_mw * load_factor)
        # Three-phase balanced relationship: P = sqrt(3) * V_kV * I_A * PF / 1000
        current_a = (active_power_mw * 1000.0) / (
            math.sqrt(3.0) * max(voltage_kv, 0.1) * max(power_factor, 0.1)
        )
        phase_angle = math.acos(min(max(power_factor, 0.0), 1.0))
        reactive_power_mvar = active_power_mw * math.tan(phase_angle)

        return TelemetryMeasurements(
            voltage_kv=round(voltage_kv, 4),
            current_a=round(current_a, 2),
            frequency_hz=round(frequency_hz, 4),
            active_power_mw=round(active_power_mw, 3),
            reactive_power_mvar=round(reactive_power_mvar, 3),
            power_factor=round(power_factor, 4),
            temperature_c=round(temperature_c, 2),
        )

    def generate_batch(
        self,
        override_scenario: SimulationScenario | None = None,
        target_substation: str | None = None,
    ) -> list[TelemetryEventSchema]:
        """Generate one telemetry event per sensor across configured substations."""
        self._tick += 1
        events: list[TelemetryEventSchema] = []
        now = datetime.now(UTC)
        active_scenario = override_scenario or self.config.scenario
        scoped_sub = target_substation or self.config.target_substation

        for profile in self.config.profiles:
            use_scenario = active_scenario
            if scoped_sub and profile.substation_code != scoped_sub:
                use_scenario = SimulationScenario.NORMAL

            for idx, sensor_code in enumerate(profile.sensor_codes, start=1):
                measurements = self._compute_measurements(profile, use_scenario)
                sensor_type = "TRANSFORMER_MONITOR" if idx == 1 else "PMU_MULTISENSOR"
                events.append(
                    TelemetryEventSchema(
                        event_id=uuid4(),
                        correlation_id=f"sim-{self._tick}-{profile.substation_code}",
                        source_service="grid-sensor-simulator",
                        simulated=True,
                        substation_code=profile.substation_code,
                        sensor_code=sensor_code,
                        sensor_type=sensor_type,
                        timestamp=now,
                        scenario=use_scenario,
                        measurements=measurements,
                        metadata={
                            "tick": self._tick,
                            "seed": self.config.seed,
                            "simulation_only": True,
                        },
                    )
                )
        return events

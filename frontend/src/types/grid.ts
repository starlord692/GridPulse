export type UserRole = "admin" | "operator" | "viewer";

export interface AuthUser {
  id: string;
  username: string;
  full_name: string;
  role: UserRole;
}

export interface LoginResponse {
  access_token: string;
  token_type: string;
  expires_in_minutes: number;
  user: AuthUser;
}

export interface OverviewMetrics {
  simulated_banner: string;
  total_substations: number;
  active_sensors: number;
  total_sensors: number;
  telemetry_rate_per_min: number;
  telemetry_rate_per_sec: number;
  active_alerts: number;
  critical_alerts: number;
  average_frequency_hz: number;
  system_health: "HEALTHY" | "DEGRADED";
  timestamp: string;
}

export interface TelemetryMeasurements {
  voltage_kv: number;
  current_a: number;
  frequency_hz: number;
  active_power_mw: number;
  reactive_power_mvar: number;
  power_factor: number;
  temperature_c: number;
}

export interface TelemetryReadingPoint extends TelemetryMeasurements {
  id?: string;
  substation_code: string;
  sensor_code: string;
  anomaly_score: number;
  severity: "NORMAL" | "WARNING" | "CRITICAL";
  recorded_at: string;
}

export interface SubstationSummary {
  id: string;
  code: string;
  name: string;
  region: string;
  nominal_voltage_kv: number;
  capacity_mva: number;
  latitude: number | null;
  longitude: number | null;
  status: "ONLINE" | "WARNING" | "CRITICAL" | "OFFLINE";
  sensor_count: number;
  last_telemetry_at: string | null;
  latest_reading: (TelemetryMeasurements & { severity: string; recorded_at: string }) | null;
}

export interface SensorItem {
  id: string;
  sensor_code: string;
  sensor_type: string;
  bay_name: string;
  status: "ACTIVE" | "DEGRADED" | "OFFLINE";
  substation_code: string;
  substation_name: string;
  last_seen_at: string | null;
  last_reading: {
    voltage_kv: number;
    frequency_hz: number;
    temperature_c: number;
    severity: string;
    recorded_at: string;
  } | null;
}

export interface AlertHistoryEntry {
  id: string;
  previous_status: string | null;
  new_status: string;
  actor: string;
  note: string | null;
  occurred_at: string;
}

export interface AlertItem {
  id: string;
  event_id: string;
  substation_code: string;
  substation_name: string;
  sensor_code: string;
  severity: "WARNING" | "CRITICAL";
  category: string;
  status: "OPEN" | "ACKNOWLEDGED" | "RESOLVED";
  title: string;
  description: string;
  metric_name: string;
  observed_value: number;
  threshold_value: number;
  triggered_at: string;
  acknowledged_at: string | null;
  acknowledged_by: string | null;
  resolved_at: string | null;
  resolved_by: string | null;
  history: AlertHistoryEntry[];
}

export interface SubstationDetail {
  id: string;
  code: string;
  name: string;
  region: string;
  nominal_voltage_kv: number;
  capacity_mva: number;
  status: string;
  last_telemetry_at: string | null;
  sensors: {
    id: string;
    sensor_code: string;
    sensor_type: string;
    bay_name: string;
    status: string;
    last_seen_at: string | null;
  }[];
  recent_readings: TelemetryReadingPoint[];
  alerts: {
    id: string;
    severity: string;
    category: string;
    status: string;
    title: string;
    triggered_at: string;
  }[];
}

export interface ServiceProbe {
  service: string;
  reachable: boolean;
  ready: boolean;
  status_code?: number;
  error?: string;
  details: Record<string, unknown>;
}

export interface ObservabilityStatus {
  api_gateway: { healthy: boolean; timestamp: string };
  postgresql: { healthy: boolean; latency_ms: number; detail: string | null };
  redis: { healthy: boolean; latency_ms: number; detail: string | null };
  services: ServiceProbe[];
}

export type SimulationScenario =
  | "normal"
  | "voltage_sag"
  | "voltage_swell"
  | "frequency_drift"
  | "thermal_overload"
  | "cascading_warning";

export interface SimulationStatus {
  running: boolean;
  scenario: SimulationScenario;
  interval_seconds: number;
  seed: number;
  target_substation: string | null;
  events_emitted: number;
  last_emitted_at: string | null;
  kafka_connected: boolean;
  last_error: string | null;
  simulated_disclaimer: string;
}

export type DashboardTab =
  | "overview"
  | "live"
  | "substations"
  | "alerts"
  | "sensors"
  | "observability"
  | "simulation";

import axios from "axios";
import type {
  AlertItem,
  LoginResponse,
  ObservabilityStatus,
  OverviewMetrics,
  SensorItem,
  SimulationScenario,
  SimulationStatus,
  SubstationDetail,
  SubstationSummary,
  TelemetryReadingPoint,
} from "../types/grid";

export const API_BASE_URL =
  import.meta.env.VITE_API_BASE_URL?.toString() || "http://localhost:8000";

export const WS_BASE_URL =
  import.meta.env.VITE_WS_BASE_URL?.toString() || "ws://localhost:8000";

export const apiClient = axios.create({
  baseURL: API_BASE_URL,
  timeout: 10000,
});

apiClient.interceptors.request.use((config) => {
  const token = localStorage.getItem("gridpulse_token");
  if (token) {
    config.headers.Authorization = `Bearer ${token}`;
  }
  return config;
});

export async function login(username: string, password: string): Promise<LoginResponse> {
  const { data } = await apiClient.post<LoginResponse>("/api/v1/auth/login", {
    username,
    password,
  });
  return data;
}

export async function fetchOverview(): Promise<OverviewMetrics> {
  const { data } = await apiClient.get<OverviewMetrics>("/api/v1/overview");
  return data;
}

export async function fetchSubstations(): Promise<SubstationSummary[]> {
  const { data } = await apiClient.get<SubstationSummary[]>("/api/v1/substations");
  return data;
}

export async function fetchSubstationDetail(code: string): Promise<SubstationDetail> {
  const { data } = await apiClient.get<SubstationDetail>(`/api/v1/substations/${code}`);
  return data;
}

export async function fetchSensors(substationCode?: string): Promise<SensorItem[]> {
  const { data } = await apiClient.get<SensorItem[]>("/api/v1/sensors", {
    params: substationCode ? { substation_code: substationCode } : undefined,
  });
  return data;
}

export async function fetchTelemetry(params?: {
  substation_code?: string;
  severity?: string;
  limit?: number;
}): Promise<TelemetryReadingPoint[]> {
  const { data } = await apiClient.get<TelemetryReadingPoint[]>("/api/v1/telemetry", {
    params,
  });
  return data;
}

export async function fetchAlerts(params?: {
  status?: string;
  severity?: string;
  substation_code?: string;
}): Promise<AlertItem[]> {
  const { data } = await apiClient.get<AlertItem[]>("/api/v1/alerts", { params });
  return data;
}

export async function acknowledgeAlert(alertId: string, note?: string): Promise<void> {
  await apiClient.post(`/api/v1/alerts/${alertId}/acknowledge`, { note });
}

export async function resolveAlert(alertId: string, note?: string): Promise<void> {
  await apiClient.post(`/api/v1/alerts/${alertId}/resolve`, { note });
}

export async function fetchObservability(): Promise<ObservabilityStatus> {
  const { data } = await apiClient.get<ObservabilityStatus>("/api/v1/observability");
  return data;
}

export async function fetchSimulationStatus(): Promise<SimulationStatus> {
  const { data } = await apiClient.get<SimulationStatus>("/api/v1/simulation/status");
  return data;
}

export async function startSimulation(payload?: {
  scenario?: SimulationScenario;
  interval_seconds?: number;
  seed?: number;
  target_substation?: string | null;
}): Promise<SimulationStatus> {
  const { data } = await apiClient.post<SimulationStatus>("/api/v1/simulation/start", payload || {});
  return data;
}

export async function stopSimulation(): Promise<SimulationStatus> {
  const { data } = await apiClient.post<SimulationStatus>("/api/v1/simulation/stop");
  return data;
}

export async function configureSimulation(payload: {
  scenario?: SimulationScenario;
  interval_seconds?: number;
  seed?: number;
  target_substation?: string | null;
}): Promise<SimulationStatus> {
  const { data } = await apiClient.post<SimulationStatus>("/api/v1/simulation/configure", payload);
  return data;
}

export async function injectAnomaly(payload: {
  scenario: SimulationScenario;
  substation_code: string | null;
  burst_count: number;
}): Promise<unknown> {
  const { data } = await apiClient.post("/api/v1/simulation/inject", payload);
  return data;
}

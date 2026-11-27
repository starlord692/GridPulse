import { create } from "zustand";
import type { AuthUser, DashboardTab, TelemetryReadingPoint } from "../types/grid";

interface GridStoreState {
  token: string | null;
  user: AuthUser | null;
  activeTab: DashboardTab;
  selectedSubstation: string;
  wsConnected: boolean;
  liveReadings: TelemetryReadingPoint[];
  lastWsEventAt: string | null;
  setAuth: (token: string, user: AuthUser) => void;
  logout: () => void;
  setActiveTab: (tab: DashboardTab) => void;
  setSelectedSubstation: (code: string) => void;
  setWsConnected: (connected: boolean) => void;
  pushLiveReading: (reading: TelemetryReadingPoint) => void;
  seedLiveReadings: (readings: TelemetryReadingPoint[]) => void;
}

function loadStoredUser(): AuthUser | null {
  try {
    const raw = localStorage.getItem("gridpulse_user");
    return raw ? (JSON.parse(raw) as AuthUser) : null;
  } catch {
    return null;
  }
}

export const useGridStore = create<GridStoreState>((set) => ({
  token: localStorage.getItem("gridpulse_token"),
  user: loadStoredUser(),
  activeTab: "overview",
  selectedSubstation: "ALL",
  wsConnected: false,
  liveReadings: [],
  lastWsEventAt: null,

  setAuth: (token, user) => {
    localStorage.setItem("gridpulse_token", token);
    localStorage.setItem("gridpulse_user", JSON.stringify(user));
    set({ token, user });
  },

  logout: () => {
    localStorage.removeItem("gridpulse_token");
    localStorage.removeItem("gridpulse_user");
    set({ token: null, user: null, wsConnected: false, liveReadings: [] });
  },

  setActiveTab: (activeTab) => set({ activeTab }),
  setSelectedSubstation: (selectedSubstation) => set({ selectedSubstation }),
  setWsConnected: (wsConnected) => set({ wsConnected }),

  pushLiveReading: (reading) =>
    set((state) => {
      const next = [...state.liveReadings, reading].slice(-120);
      return {
        liveReadings: next,
        lastWsEventAt: reading.recorded_at,
      };
    }),

  seedLiveReadings: (readings) =>
    set({
      liveReadings: readings.slice(-120),
    }),
}));

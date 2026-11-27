import {
  Activity,
  AlertTriangle,
  Cpu,
  LayoutDashboard,
  LogOut,
  Radio,
  Server,
  Sliders,
  Zap,
} from "lucide-react";
import { useGridWebSocket } from "./hooks/useGridWebSocket";
import { useGridStore } from "./store/useGridStore";
import type { DashboardTab } from "./types/grid";
import { AlertsScreen } from "./components/AlertsScreen";
import { LiveMonitoringScreen } from "./components/LiveMonitoringScreen";
import { LoginView } from "./components/LoginView";
import { ObservabilityScreen } from "./components/ObservabilityScreen";
import { OverviewScreen } from "./components/OverviewScreen";
import { SensorFleetScreen } from "./components/SensorFleetScreen";
import { SimulationControlScreen } from "./components/SimulationControlScreen";
import { SubstationsScreen } from "./components/SubstationsScreen";

const NAV_ITEMS: { id: DashboardTab; label: string; icon: React.ComponentType<{ className?: string }> }[] = [
  { id: "overview", label: "Overview", icon: LayoutDashboard },
  { id: "live", label: "Live Grid Monitoring", icon: Activity },
  { id: "substations", label: "Substations", icon: Server },
  { id: "alerts", label: "Alert Management", icon: AlertTriangle },
  { id: "sensors", label: "Sensor Fleet", icon: Cpu },
  { id: "observability", label: "System Observability", icon: Radio },
  { id: "simulation", label: "Simulation Controls", icon: Sliders },
];

export function App() {
  const token = useGridStore((s) => s.token);
  const user = useGridStore((s) => s.user);
  const activeTab = useGridStore((s) => s.activeTab);
  const setActiveTab = useGridStore((s) => s.setActiveTab);
  const wsConnected = useGridStore((s) => s.wsConnected);
  const logout = useGridStore((s) => s.logout);

  useGridWebSocket(token);

  if (!token || !user) {
    return <LoginView />;
  }

  return (
    <div className="min-h-screen bg-[#090e1a] text-slate-100 flex flex-col lg:flex-row">
      <aside className="w-full lg:w-64 bg-[#0d1424] border-b lg:border-b-0 lg:border-r border-[#25314a] flex flex-col justify-between shrink-0">
        <div>
          <div className="p-5 border-b border-[#1f293d] flex items-center gap-3">
            <div className="p-2 rounded-lg bg-emerald-500/10 border border-emerald-500/30 text-emerald-400">
              <Zap className="w-5 h-5" />
            </div>
            <div>
              <div className="text-sm font-semibold tracking-tight text-white">GridPulse</div>
              <div className="text-[11px] text-slate-400">Telemetry Ops Platform</div>
            </div>
          </div>

          <nav className="p-3 space-y-1">
            {NAV_ITEMS.map((item) => {
              const Icon = item.icon;
              const active = activeTab === item.id;
              return (
                <button
                  key={item.id}
                  onClick={() => setActiveTab(item.id)}
                  className={`w-full flex items-center gap-3 px-3 py-2.5 rounded-lg text-xs font-medium transition-colors ${
                    active
                      ? "bg-[#19243a] text-white border border-sky-500/40"
                      : "text-slate-400 hover:text-slate-100 hover:bg-[#141d30]"
                  }`}
                >
                  <Icon className={`w-4 h-4 ${active ? "text-sky-400" : ""}`} />
                  {item.label}
                </button>
              );
            })}
          </nav>
        </div>

        <div className="p-4 border-t border-[#1f293d] space-y-3">
          <div className="text-[11px] text-slate-400">
            <div className="text-slate-200 font-medium truncate">{user.full_name}</div>
            <div className="font-mono uppercase text-[10px] text-emerald-400">{user.role}</div>
          </div>
          <button
            onClick={logout}
            className="w-full flex items-center justify-center gap-2 px-3 py-2 rounded-lg bg-[#161f33] hover:bg-[#1e2a44] border border-[#25314a] text-xs text-slate-300"
          >
            <LogOut className="w-3.5 h-3.5" /> Sign Out
          </button>
        </div>
      </aside>

      <div className="flex-1 flex flex-col min-w-0">
        <header className="bg-[#0d1424] border-b border-[#25314a] px-6 py-3 flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-3">
            <h1 className="text-sm font-semibold text-white">
              {NAV_ITEMS.find((i) => i.id === activeTab)?.label}
            </h1>
            <span className="px-2 py-0.5 rounded bg-amber-500/10 border border-amber-500/30 text-[10px] font-medium text-amber-300">
              SIMULATED TELEMETRY ONLY
            </span>
          </div>

          <div className="flex items-center gap-2 text-xs">
            <span
              className={`inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full border ${
                wsConnected
                  ? "bg-emerald-500/10 border-emerald-500/30 text-emerald-400"
                  : "bg-slate-700/30 border-slate-600/40 text-slate-400"
              }`}
            >
              <span
                className={`w-1.5 h-1.5 rounded-full ${
                  wsConnected ? "bg-emerald-400" : "bg-slate-400"
                }`}
              />
              {wsConnected ? "WS Connected" : "WS Disconnected"}
            </span>
          </div>
        </header>

        <main className="flex-1 p-6 overflow-y-auto">
          {activeTab === "overview" && <OverviewScreen />}
          {activeTab === "live" && <LiveMonitoringScreen />}
          {activeTab === "substations" && <SubstationsScreen />}
          {activeTab === "alerts" && <AlertsScreen />}
          {activeTab === "sensors" && <SensorFleetScreen />}
          {activeTab === "observability" && <ObservabilityScreen />}
          {activeTab === "simulation" && <SimulationControlScreen />}
        </main>
      </div>
    </div>
  );
}

export default App;

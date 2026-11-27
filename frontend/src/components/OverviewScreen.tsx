import { useQuery } from "@tanstack/react-query";
import { Activity, AlertTriangle, Cpu, Gauge, Server, ShieldCheck } from "lucide-react";
import { fetchAlerts, fetchObservability, fetchOverview, fetchSubstations } from "../api/client";
import { StatusBadge } from "./StatusBadge";

export function OverviewScreen() {
  const overviewQuery = useQuery({
    queryKey: ["overview"],
    queryFn: fetchOverview,
    refetchInterval: 5000,
  });

  const substationsQuery = useQuery({
    queryKey: ["substations"],
    queryFn: fetchSubstations,
    refetchInterval: 5000,
  });

  const alertsQuery = useQuery({
    queryKey: ["alerts", "overview"],
    queryFn: () => fetchAlerts({ status: "OPEN" }),
    refetchInterval: 5000,
  });

  const obsQuery = useQuery({
    queryKey: ["observability", "overview"],
    queryFn: fetchObservability,
    refetchInterval: 10000,
  });

  if (overviewQuery.isLoading) {
    return <div className="text-sm text-slate-400 p-6">Loading grid overview telemetry...</div>;
  }

  if (overviewQuery.isError || !overviewQuery.data) {
    return (
      <div className="rounded-lg bg-rose-500/10 border border-rose-500/30 p-4 text-sm text-rose-300">
        Failed to load overview metrics from API Gateway.
      </div>
    );
  }

  const ov = overviewQuery.data;
  const processorProbe = obsQuery.data?.services.find((s) => s.service === "telemetry-processor");

  const kpis = [
    {
      label: "Total Substations",
      value: String(ov.total_substations),
      sub: "Simulated regional hubs",
      icon: Server,
      tone: "text-sky-400",
    },
    {
      label: "Active Sensors",
      value: `${ov.active_sensors} / ${ov.total_sensors}`,
      sub: "PMU & Transformer units",
      icon: Cpu,
      tone: "text-emerald-400",
    },
    {
      label: "Telemetry Rate",
      value: `${ov.telemetry_rate_per_sec} ev/s`,
      sub: `${ov.telemetry_rate_per_min} events / min`,
      icon: Activity,
      tone: "text-cyan-400",
    },
    {
      label: "Active Alerts",
      value: String(ov.active_alerts),
      sub: `${ov.critical_alerts} critical`,
      icon: AlertTriangle,
      tone: ov.critical_alerts > 0 ? "text-rose-400" : ov.active_alerts > 0 ? "text-amber-400" : "text-emerald-400",
    },
    {
      label: "Avg Grid Frequency",
      value: `${ov.average_frequency_hz.toFixed(3)} Hz`,
      sub: "Nominal target 60.000 Hz",
      icon: Gauge,
      tone: Math.abs(ov.average_frequency_hz - 60) > 0.3 ? "text-amber-400" : "text-emerald-400",
    },
    {
      label: "System & Pipeline",
      value: ov.system_health,
      sub: processorProbe?.ready ? "Processor Ready" : "Check Observability",
      icon: ShieldCheck,
      tone: ov.system_health === "HEALTHY" ? "text-emerald-400" : "text-amber-400",
    },
  ];

  return (
    <div className="space-y-6">
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-6 gap-4">
        {kpis.map((kpi) => {
          const Icon = kpi.icon;
          return (
            <div
              key={kpi.label}
              className="bg-[#111827] border border-[#25314a] rounded-xl p-4 flex flex-col justify-between"
            >
              <div className="flex items-center justify-between text-xs text-slate-400 mb-2">
                <span>{kpi.label}</span>
                <Icon className={`w-4 h-4 ${kpi.tone}`} />
              </div>
              <div className={`text-2xl font-semibold tracking-tight ${kpi.tone}`}>{kpi.value}</div>
              <div className="text-[11px] text-slate-500 mt-1">{kpi.sub}</div>
            </div>
          );
        })}
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
        <div className="lg:col-span-2 bg-[#111827] border border-[#25314a] rounded-xl p-5">
          <div className="flex items-center justify-between mb-4">
            <h2 className="text-sm font-semibold text-white">Substation Operational Matrix</h2>
            <span className="text-xs text-slate-400">Persisted state from PostgreSQL</span>
          </div>
          {substationsQuery.data && substationsQuery.data.length > 0 ? (
            <div className="overflow-x-auto">
              <table className="w-full text-left text-xs">
                <thead>
                  <tr className="border-b border-[#25314a] text-slate-400">
                    <th className="py-2 pr-3">Code</th>
                    <th className="py-2 pr-3">Name</th>
                    <th className="py-2 pr-3">Status</th>
                    <th className="py-2 pr-3">Voltage (kV)</th>
                    <th className="py-2 pr-3">Freq (Hz)</th>
                    <th className="py-2 pr-3">Load (MW)</th>
                    <th className="py-2">Temp (°C)</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-[#1b2438]">
                  {substationsQuery.data.map((sub) => (
                    <tr key={sub.id} className="hover:bg-[#161f33]/60">
                      <td className="py-2.5 pr-3 font-mono text-slate-200">{sub.code}</td>
                      <td className="py-2.5 pr-3 text-slate-300">{sub.name}</td>
                      <td className="py-2.5 pr-3">
                        <StatusBadge value={sub.status} />
                      </td>
                      <td className="py-2.5 pr-3 font-mono text-slate-200">
                        {sub.latest_reading ? sub.latest_reading.voltage_kv.toFixed(2) : "—"}
                      </td>
                      <td className="py-2.5 pr-3 font-mono text-slate-200">
                        {sub.latest_reading ? sub.latest_reading.frequency_hz.toFixed(3) : "—"}
                      </td>
                      <td className="py-2.5 pr-3 font-mono text-slate-200">
                        {sub.latest_reading ? sub.latest_reading.active_power_mw.toFixed(1) : "—"}
                      </td>
                      <td className="py-2.5 font-mono text-slate-200">
                        {sub.latest_reading ? sub.latest_reading.temperature_c.toFixed(1) : "—"}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : (
            <div className="text-xs text-slate-500 py-8 text-center">
              No substation telemetry recorded yet. Start the simulator to stream readings.
            </div>
          )}
        </div>

        <div className="bg-[#111827] border border-[#25314a] rounded-xl p-5">
          <div className="flex items-center justify-between mb-4">
            <h2 className="text-sm font-semibold text-white">Open Alerts Queue</h2>
            <span className="text-xs text-slate-400">Latest anomalies</span>
          </div>
          {alertsQuery.data && alertsQuery.data.length > 0 ? (
            <div className="space-y-3 max-h-80 overflow-y-auto pr-1">
              {alertsQuery.data.slice(0, 8).map((a) => (
                <div
                  key={a.id}
                  className="rounded-lg bg-[#0d1424] border border-[#222f4a] p-3 space-y-1"
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-mono text-xs text-slate-300">{a.substation_code}</span>
                    <StatusBadge value={a.severity} />
                  </div>
                  <p className="text-xs font-medium text-slate-100">{a.title}</p>
                  <p className="text-[11px] text-slate-400">{a.description}</p>
                </div>
              ))}
            </div>
          ) : (
            <div className="text-xs text-slate-500 py-10 text-center">
              No open alerts. Grid parameters within nominal thresholds.
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

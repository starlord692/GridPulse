import { useEffect, useMemo } from "react";
import { useQuery } from "@tanstack/react-query";
import {
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { fetchSubstations, fetchTelemetry } from "../api/client";
import { useGridStore } from "../store/useGridStore";
import { StatusBadge } from "./StatusBadge";

export function LiveMonitoringScreen() {
  const selectedSubstation = useGridStore((s) => s.selectedSubstation);
  const setSelectedSubstation = useGridStore((s) => s.setSelectedSubstation);
  const liveReadings = useGridStore((s) => s.liveReadings);
  const seedLiveReadings = useGridStore((s) => s.seedLiveReadings);
  const wsConnected = useGridStore((s) => s.wsConnected);

  const substationsQuery = useQuery({
    queryKey: ["substations"],
    queryFn: fetchSubstations,
  });

  const historyQuery = useQuery({
    queryKey: ["telemetry", selectedSubstation],
    queryFn: () =>
      fetchTelemetry({
        substation_code: selectedSubstation === "ALL" ? undefined : selectedSubstation,
        limit: 80,
      }),
  });

  useEffect(() => {
    if (historyQuery.data && liveReadings.length === 0) {
      seedLiveReadings(historyQuery.data);
    }
  }, [historyQuery.data, liveReadings.length, seedLiveReadings]);

  const filteredPoints = useMemo(() => {
    const source = liveReadings.length > 0 ? liveReadings : historyQuery.data || [];
    const scoped =
      selectedSubstation === "ALL"
        ? source
        : source.filter((p) => p.substation_code === selectedSubstation);
    return scoped.slice(-50).map((p) => ({
      ...p,
      timeLabel: new Date(p.recorded_at).toLocaleTimeString(),
    }));
  }, [liveReadings, historyQuery.data, selectedSubstation]);

  const latest = filteredPoints[filteredPoints.length - 1];

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4 bg-[#111827] border border-[#25314a] rounded-xl p-4">
        <div className="flex items-center gap-3">
          <label className="text-xs font-medium text-slate-300">Substation Scope:</label>
          <select
            value={selectedSubstation}
            onChange={(e) => setSelectedSubstation(e.target.value)}
            className="rounded-lg bg-[#0a0f1c] border border-[#25314a] px-3 py-1.5 text-xs text-slate-100"
          >
            <option value="ALL">All Substations</option>
            {substationsQuery.data?.map((s) => (
              <option key={s.id} value={s.code}>
                {s.code} — {s.name}
              </option>
            ))}
          </select>
        </div>

        <div className="flex items-center gap-3 text-xs">
          <span
            className={`inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full border ${
              wsConnected
                ? "bg-emerald-500/10 border-emerald-500/30 text-emerald-400"
                : "bg-amber-500/10 border-amber-500/30 text-amber-400"
            }`}
          >
            <span
              className={`w-2 h-2 rounded-full ${
                wsConnected ? "bg-emerald-400 animate-pulse" : "bg-amber-400"
              }`}
            />
            {wsConnected ? "WebSocket Stream Live" : "WebSocket Reconnecting"}
          </span>
          {latest && <StatusBadge value={latest.severity} />}
        </div>
      </div>

      {latest ? (
        <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-5 gap-4">
          <MetricCard label="Bus Voltage" value={`${latest.voltage_kv.toFixed(3)} kV`} sub="Nominal 13.80 kV" />
          <MetricCard label="Grid Frequency" value={`${latest.frequency_hz.toFixed(4)} Hz`} sub="Nominal 60.00 Hz" />
          <MetricCard label="Phase Current" value={`${latest.current_a.toFixed(1)} A`} sub={`PF ${latest.power_factor.toFixed(3)}`} />
          <MetricCard label="Active Power" value={`${latest.active_power_mw.toFixed(2)} MW`} sub={`${latest.reactive_power_mvar.toFixed(2)} MVAr`} />
          <MetricCard label="Equipment Temp" value={`${latest.temperature_c.toFixed(1)} °C`} sub={`Sub ${latest.substation_code}`} />
        </div>
      ) : (
        <div className="bg-[#111827] border border-[#25314a] rounded-xl p-8 text-center text-xs text-slate-400">
          Waiting for real-time telemetry events from Kafka pipeline...
        </div>
      )}

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <ChartPanel title="Voltage (kV) & Temperature (°C)">
          <ResponsiveContainer width="100%" height={260}>
            <LineChart data={filteredPoints}>
              <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
              <XAxis dataKey="timeLabel" stroke="#64748b" fontSize={10} />
              <YAxis yAxisId="left" stroke="#38bdf8" fontSize={10} domain={["auto", "auto"]} />
              <YAxis yAxisId="right" orientation="right" stroke="#f59e0b" fontSize={10} />
              <Tooltip contentStyle={{ backgroundColor: "#0f172a", borderColor: "#334155", fontSize: 12 }} />
              <Legend wrapperStyle={{ fontSize: 11 }} />
              <Line yAxisId="left" type="monotone" dataKey="voltage_kv" name="Voltage (kV)" stroke="#38bdf8" dot={false} strokeWidth={2} />
              <Line yAxisId="right" type="monotone" dataKey="temperature_c" name="Temp (°C)" stroke="#f59e0b" dot={false} strokeWidth={2} />
            </LineChart>
          </ResponsiveContainer>
        </ChartPanel>

        <ChartPanel title="Frequency (Hz) & Active Power (MW)">
          <ResponsiveContainer width="100%" height={260}>
            <LineChart data={filteredPoints}>
              <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
              <XAxis dataKey="timeLabel" stroke="#64748b" fontSize={10} />
              <YAxis yAxisId="left" stroke="#10b981" fontSize={10} domain={[58.5, 61.5]} />
              <YAxis yAxisId="right" orientation="right" stroke="#a78bfa" fontSize={10} />
              <Tooltip contentStyle={{ backgroundColor: "#0f172a", borderColor: "#334155", fontSize: 12 }} />
              <Legend wrapperStyle={{ fontSize: 11 }} />
              <Line yAxisId="left" type="monotone" dataKey="frequency_hz" name="Frequency (Hz)" stroke="#10b981" dot={false} strokeWidth={2} />
              <Line yAxisId="right" type="monotone" dataKey="active_power_mw" name="Active Power (MW)" stroke="#a78bfa" dot={false} strokeWidth={2} />
            </LineChart>
          </ResponsiveContainer>
        </ChartPanel>
      </div>
    </div>
  );
}

function MetricCard({ label, value, sub }: { label: string; value: string; sub: string }) {
  return (
    <div className="bg-[#111827] border border-[#25314a] rounded-xl p-4">
      <div className="text-xs text-slate-400">{label}</div>
      <div className="text-xl font-mono font-semibold text-white mt-1">{value}</div>
      <div className="text-[11px] text-slate-500 mt-1">{sub}</div>
    </div>
  );
}

function ChartPanel({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <div className="bg-[#111827] border border-[#25314a] rounded-xl p-5">
      <h3 className="text-sm font-semibold text-white mb-4">{title}</h3>
      {children}
    </div>
  );
}

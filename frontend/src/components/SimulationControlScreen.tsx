import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Play, ShieldAlert, Square, Zap } from "lucide-react";
import {
  configureSimulation,
  fetchSimulationStatus,
  injectAnomaly,
  startSimulation,
  stopSimulation,
} from "../api/client";
import type { SimulationScenario } from "../types/grid";
import { StatusBadge } from "./StatusBadge";

const SCENARIOS: { value: SimulationScenario; label: string }[] = [
  { value: "normal", label: "Normal Nominal Operation" },
  { value: "voltage_sag", label: "Voltage Sag (Under-voltage)" },
  { value: "voltage_swell", label: "Voltage Swell (Over-voltage)" },
  { value: "frequency_drift", label: "Frequency Excursion" },
  { value: "thermal_overload", label: "Transformer Thermal Overload" },
  { value: "cascading_warning", label: "Cascading Multi-Metric Anomaly" },
];

export function SimulationControlScreen() {
  const queryClient = useQueryClient();
  const statusQuery = useQuery({
    queryKey: ["simulation-status"],
    queryFn: fetchSimulationStatus,
    refetchInterval: 3000,
  });

  const [scenario, setScenario] = useState<SimulationScenario>("normal");
  const [intervalSec, setIntervalSec] = useState<number>(2.0);
  const [injectSubstation, setInjectSubstation] = useState<string>("SUB-NORTH-01");
  const [injectScenario, setInjectScenario] = useState<SimulationScenario>("thermal_overload");

  const refreshAll = () => {
    void queryClient.invalidateQueries({ queryKey: ["simulation-status"] });
    void queryClient.invalidateQueries({ queryKey: ["overview"] });
  };

  const startMut = useMutation({
    mutationFn: () => startSimulation({ scenario, interval_seconds: intervalSec }),
    onSuccess: refreshAll,
  });

  const stopMut = useMutation({
    mutationFn: () => stopSimulation(),
    onSuccess: refreshAll,
  });

  const configMut = useMutation({
    mutationFn: () => configureSimulation({ scenario, interval_seconds: intervalSec }),
    onSuccess: refreshAll,
  });

  const injectMut = useMutation({
    mutationFn: () =>
      injectAnomaly({
        scenario: injectScenario,
        substation_code: injectSubstation,
        burst_count: 2,
      }),
    onSuccess: refreshAll,
  });

  const sim = statusQuery.data;

  return (
    <div className="space-y-6">
      <div className="rounded-xl bg-amber-500/10 border border-amber-500/30 p-4 flex items-start gap-3 text-xs text-amber-200">
        <ShieldAlert className="w-5 h-5 shrink-0 text-amber-400" />
        <div>
          <p className="font-semibold">SOFTWARE SIMULATION ENVIRONMENT ONLY</p>
          <p className="text-amber-300/80 mt-0.5">
            Controls below drive the synthetic Python Grid Sensor Simulator publishing to Apache
            Kafka topic <code>grid.telemetry.raw</code>. No real electrical equipment is connected.
          </p>
        </div>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <div className="bg-[#111827] border border-[#25314a] rounded-xl p-5 space-y-4">
          <div className="flex items-center justify-between">
            <h2 className="text-sm font-semibold text-white">Simulator Engine Controls</h2>
            <StatusBadge value={sim?.running ? "ACTIVE" : "OFFLINE"} />
          </div>

          <div className="grid grid-cols-2 gap-3 text-xs bg-[#0d1424] border border-[#222f4a] rounded-lg p-3">
            <div>
              <span className="text-slate-500">Active Scenario: </span>
              <span className="font-mono text-slate-200">{sim?.scenario || "—"}</span>
            </div>
            <div>
              <span className="text-slate-500">Events Emitted: </span>
              <span className="font-mono text-slate-200">{sim?.events_emitted ?? 0}</span>
            </div>
            <div>
              <span className="text-slate-500">Interval: </span>
              <span className="font-mono text-slate-200">{sim?.interval_seconds ?? "—"} s</span>
            </div>
            <div>
              <span className="text-slate-500">Kafka Link: </span>
              <span className="font-mono text-slate-200">
                {sim?.kafka_connected ? "CONNECTED" : "DISCONNECTED"}
              </span>
            </div>
          </div>

          <div className="space-y-3">
            <div>
              <label className="block text-xs text-slate-300 mb-1">Continuous Scenario</label>
              <select
                value={scenario}
                onChange={(e) => setScenario(e.target.value as SimulationScenario)}
                className="w-full rounded-lg bg-[#0a0f1c] border border-[#25314a] px-3 py-2 text-xs text-white"
              >
                {SCENARIOS.map((s) => (
                  <option key={s.value} value={s.value}>
                    {s.label}
                  </option>
                ))}
              </select>
            </div>

            <div>
              <label className="block text-xs text-slate-300 mb-1">
                Emission Interval (seconds): {intervalSec.toFixed(1)}s
              </label>
              <input
                type="range"
                min={0.5}
                max={10}
                step={0.5}
                value={intervalSec}
                onChange={(e) => setIntervalSec(Number(e.target.value))}
                className="w-full accent-emerald-500"
              />
            </div>

            <div className="flex flex-wrap gap-2 pt-2">
              <button
                onClick={() => startMut.mutate()}
                className="px-4 py-2 rounded-lg bg-emerald-600 hover:bg-emerald-500 text-xs font-medium text-white inline-flex items-center gap-1.5"
              >
                <Play className="w-3.5 h-3.5" /> Start Simulator
              </button>
              <button
                onClick={() => stopMut.mutate()}
                className="px-4 py-2 rounded-lg bg-rose-600 hover:bg-rose-500 text-xs font-medium text-white inline-flex items-center gap-1.5"
              >
                <Square className="w-3.5 h-3.5" /> Stop Simulator
              </button>
              <button
                onClick={() => configMut.mutate()}
                className="px-4 py-2 rounded-lg bg-[#1d2840] hover:bg-[#263452] border border-[#324264] text-xs font-medium text-slate-100"
              >
                Apply Scenario &amp; Rate
              </button>
            </div>
          </div>
        </div>

        <div className="bg-[#111827] border border-[#25314a] rounded-xl p-5 space-y-4">
          <h2 className="text-sm font-semibold text-white">Controlled Anomaly Injection</h2>
          <p className="text-xs text-slate-400">
            Emit an immediate anomaly burst for a target substation to verify end-to-end Kafka
            processing, PostgreSQL persistence, Alert Service deduplication, and WebSocket push.
          </p>

          <div className="space-y-3">
            <div>
              <label className="block text-xs text-slate-300 mb-1">Target Substation</label>
              <select
                value={injectSubstation}
                onChange={(e) => setInjectSubstation(e.target.value)}
                className="w-full rounded-lg bg-[#0a0f1c] border border-[#25314a] px-3 py-2 text-xs text-white"
              >
                <option value="SUB-NORTH-01">SUB-NORTH-01</option>
                <option value="SUB-EAST-02">SUB-EAST-02</option>
                <option value="SUB-WEST-03">SUB-WEST-03</option>
                <option value="SUB-SOUTH-04">SUB-SOUTH-04</option>
                <option value="SUB-CENTRAL-05">SUB-CENTRAL-05</option>
              </select>
            </div>

            <div>
              <label className="block text-xs text-slate-300 mb-1">Anomaly Pattern</label>
              <select
                value={injectScenario}
                onChange={(e) => setInjectScenario(e.target.value as SimulationScenario)}
                className="w-full rounded-lg bg-[#0a0f1c] border border-[#25314a] px-3 py-2 text-xs text-white"
              >
                {SCENARIOS.filter((s) => s.value !== "normal").map((s) => (
                  <option key={s.value} value={s.value}>
                    {s.label}
                  </option>
                ))}
              </select>
            </div>

            <button
              onClick={() => injectMut.mutate()}
              disabled={injectMut.isPending}
              className="px-4 py-2 rounded-lg bg-amber-600 hover:bg-amber-500 text-xs font-medium text-white inline-flex items-center gap-1.5"
            >
              <Zap className="w-3.5 h-3.5" />
              {injectMut.isPending ? "Injecting..." : "Inject Anomaly Burst"}
            </button>
          </div>
        </div>
      </div>
    </div>
  );
}

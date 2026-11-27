import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { fetchSubstationDetail, fetchSubstations } from "../api/client";
import { StatusBadge } from "./StatusBadge";

export function SubstationsScreen() {
  const [activeCode, setActiveCode] = useState<string>("SUB-NORTH-01");

  const listQuery = useQuery({
    queryKey: ["substations"],
    queryFn: fetchSubstations,
    refetchInterval: 5000,
  });

  const detailQuery = useQuery({
    queryKey: ["substation-detail", activeCode],
    queryFn: () => fetchSubstationDetail(activeCode),
    enabled: Boolean(activeCode),
    refetchInterval: 5000,
  });

  return (
    <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
      <div className="bg-[#111827] border border-[#25314a] rounded-xl p-4 space-y-2">
        <h2 className="text-sm font-semibold text-white mb-3">Substations</h2>
        {listQuery.data?.map((sub) => (
          <button
            key={sub.id}
            onClick={() => setActiveCode(sub.code)}
            className={`w-full text-left rounded-lg p-3 border transition-colors ${
              activeCode === sub.code
                ? "bg-[#19243a] border-sky-500/50"
                : "bg-[#0d1424] border-[#222f4a] hover:border-slate-600"
            }`}
          >
            <div className="flex items-center justify-between">
              <span className="font-mono text-xs font-semibold text-white">{sub.code}</span>
              <StatusBadge value={sub.status} />
            </div>
            <div className="text-xs text-slate-300 mt-1">{sub.name}</div>
            <div className="text-[11px] text-slate-500 mt-1">
              {sub.region} • {sub.sensor_count} sensors • {sub.capacity_mva} MVA
            </div>
          </button>
        ))}
      </div>

      <div className="lg:col-span-2 space-y-6">
        {detailQuery.isLoading ? (
          <div className="bg-[#111827] border border-[#25314a] rounded-xl p-6 text-xs text-slate-400">
            Loading substation details...
          </div>
        ) : detailQuery.data ? (
          <>
            <div className="bg-[#111827] border border-[#25314a] rounded-xl p-5">
              <div className="flex items-center justify-between mb-2">
                <div>
                  <h2 className="text-base font-semibold text-white">{detailQuery.data.name}</h2>
                  <p className="text-xs text-slate-400">
                    {detailQuery.data.code} • {detailQuery.data.region} • Nominal{" "}
                    {detailQuery.data.nominal_voltage_kv} kV
                  </p>
                </div>
                <StatusBadge value={detailQuery.data.status} />
              </div>

              <h3 className="text-xs font-semibold text-slate-300 mt-5 mb-2">Associated Sensors</h3>
              <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
                {detailQuery.data.sensors.map((sen) => (
                  <div
                    key={sen.id}
                    className="rounded-lg bg-[#0d1424] border border-[#222f4a] p-3 space-y-1"
                  >
                    <div className="flex items-center justify-between">
                      <span className="font-mono text-xs text-slate-200">{sen.sensor_code}</span>
                      <StatusBadge value={sen.status} />
                    </div>
                    <div className="text-[11px] text-slate-400">{sen.bay_name}</div>
                    <div className="text-[10px] text-slate-500">{sen.sensor_type}</div>
                  </div>
                ))}
              </div>
            </div>

            <div className="bg-[#111827] border border-[#25314a] rounded-xl p-5">
              <h3 className="text-sm font-semibold text-white mb-3">Recent Substation Readings</h3>
              {detailQuery.data.recent_readings.length > 0 ? (
                <div className="overflow-x-auto max-h-64">
                  <table className="w-full text-left text-xs">
                    <thead className="text-slate-400 border-b border-[#25314a]">
                      <tr>
                        <th className="py-2 pr-3">Time</th>
                        <th className="py-2 pr-3">Voltage</th>
                        <th className="py-2 pr-3">Current</th>
                        <th className="py-2 pr-3">Freq</th>
                        <th className="py-2 pr-3">Temp</th>
                        <th className="py-2">Severity</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-[#1b2438]">
                      {detailQuery.data.recent_readings.slice(-12).reverse().map((r) => (
                        <tr key={r.id}>
                          <td className="py-2 pr-3 text-slate-400 font-mono">
                            {new Date(r.recorded_at).toLocaleTimeString()}
                          </td>
                          <td className="py-2 pr-3 font-mono">{r.voltage_kv.toFixed(2)} kV</td>
                          <td className="py-2 pr-3 font-mono">{r.current_a.toFixed(1)} A</td>
                          <td className="py-2 pr-3 font-mono">{r.frequency_hz.toFixed(3)} Hz</td>
                          <td className="py-2 pr-3 font-mono">{r.temperature_c.toFixed(1)} °C</td>
                          <td className="py-2">
                            <StatusBadge value={r.severity} />
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              ) : (
                <div className="text-xs text-slate-500 py-6 text-center">
                  No readings stored for this substation yet.
                </div>
              )}
            </div>
          </>
        ) : null}
      </div>
    </div>
  );
}

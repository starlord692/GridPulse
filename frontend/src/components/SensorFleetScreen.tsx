import { useQuery } from "@tanstack/react-query";
import { fetchSensors } from "../api/client";
import { StatusBadge } from "./StatusBadge";

export function SensorFleetScreen() {
  const sensorsQuery = useQuery({
    queryKey: ["sensors"],
    queryFn: () => fetchSensors(),
    refetchInterval: 5000,
  });

  return (
    <div className="bg-[#111827] border border-[#25314a] rounded-xl p-5">
      <div className="flex items-center justify-between mb-4">
        <h2 className="text-sm font-semibold text-white">Simulated Sensor Fleet Inventory</h2>
        <span className="text-xs text-slate-400">
          {sensorsQuery.data?.length || 0} registered endpoints
        </span>
      </div>

      {sensorsQuery.isLoading ? (
        <div className="text-xs text-slate-400 py-6">Loading sensor inventory...</div>
      ) : sensorsQuery.data && sensorsQuery.data.length > 0 ? (
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead className="border-b border-[#25314a] text-slate-400">
              <tr>
                <th className="py-2 pr-3">Sensor ID</th>
                <th className="py-2 pr-3">Substation</th>
                <th className="py-2 pr-3">Bay</th>
                <th className="py-2 pr-3">Type</th>
                <th className="py-2 pr-3">Status</th>
                <th className="py-2 pr-3">Last Reading</th>
                <th className="py-2">Last Seen</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#1b2438]">
              {sensorsQuery.data.map((s) => (
                <tr key={s.id} className="hover:bg-[#161f33]/60">
                  <td className="py-2.5 pr-3 font-mono text-slate-200">{s.sensor_code}</td>
                  <td className="py-2.5 pr-3 text-slate-300">
                    <span className="font-mono">{s.substation_code}</span>
                  </td>
                  <td className="py-2.5 pr-3 text-slate-300">{s.bay_name}</td>
                  <td className="py-2.5 pr-3 text-slate-400">{s.sensor_type}</td>
                  <td className="py-2.5 pr-3">
                    <StatusBadge value={s.status} />
                  </td>
                  <td className="py-2.5 pr-3 font-mono text-slate-200">
                    {s.last_reading
                      ? `${s.last_reading.voltage_kv.toFixed(2)} kV | ${s.last_reading.frequency_hz.toFixed(2)} Hz | ${s.last_reading.temperature_c.toFixed(1)} °C`
                      : "—"}
                  </td>
                  <td className="py-2.5 font-mono text-slate-400">
                    {s.last_seen_at ? new Date(s.last_seen_at).toLocaleTimeString() : "Never"}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <div className="text-xs text-slate-500 py-8 text-center">No sensors registered.</div>
      )}
    </div>
  );
}

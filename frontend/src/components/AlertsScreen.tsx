import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Check, CheckCheck } from "lucide-react";
import { acknowledgeAlert, fetchAlerts, resolveAlert } from "../api/client";
import type { AlertItem } from "../types/grid";
import { StatusBadge } from "./StatusBadge";

export function AlertsScreen() {
  const queryClient = useQueryClient();
  const [statusFilter, setStatusFilter] = useState<string>("");
  const [selectedAlert, setSelectedAlert] = useState<AlertItem | null>(null);
  const [note, setNote] = useState("");

  const alertsQuery = useQuery({
    queryKey: ["alerts", statusFilter],
    queryFn: () => fetchAlerts(statusFilter ? { status: statusFilter } : undefined),
    refetchInterval: 4000,
  });

  const ackMutation = useMutation({
    mutationFn: ({ id, actionNote }: { id: string; actionNote?: string }) =>
      acknowledgeAlert(id, actionNote),
    onSuccess: () => {
      setNote("");
      void queryClient.invalidateQueries({ queryKey: ["alerts"] });
      void queryClient.invalidateQueries({ queryKey: ["overview"] });
    },
  });

  const resolveMutation = useMutation({
    mutationFn: ({ id, actionNote }: { id: string; actionNote?: string }) =>
      resolveAlert(id, actionNote),
    onSuccess: () => {
      setNote("");
      void queryClient.invalidateQueries({ queryKey: ["alerts"] });
      void queryClient.invalidateQueries({ queryKey: ["overview"] });
    },
  });

  return (
    <div className="space-y-5">
      <div className="bg-[#111827] border border-[#25314a] rounded-xl p-4 flex flex-wrap items-center justify-between gap-4">
        <div className="flex items-center gap-2">
          {["", "OPEN", "ACKNOWLEDGED", "RESOLVED"].map((st) => (
            <button
              key={st || "ALL"}
              onClick={() => setStatusFilter(st)}
              className={`px-3 py-1.5 rounded-lg text-xs font-medium border transition-colors ${
                statusFilter === st
                  ? "bg-sky-500/20 border-sky-500/50 text-sky-300"
                  : "bg-[#0a0f1c] border-[#25314a] text-slate-400 hover:text-slate-200"
              }`}
            >
              {st || "ALL ALERTS"}
            </button>
          ))}
        </div>

        <input
          type="text"
          value={note}
          onChange={(e) => setNote(e.target.value)}
          placeholder="Optional operator transition note..."
          className="rounded-lg bg-[#0a0f1c] border border-[#25314a] px-3 py-1.5 text-xs text-slate-200 w-72"
        />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
        <div className="lg:col-span-2 bg-[#111827] border border-[#25314a] rounded-xl p-5 overflow-x-auto">
          {alertsQuery.data && alertsQuery.data.length > 0 ? (
            <table className="w-full text-left text-xs">
              <thead className="border-b border-[#25314a] text-slate-400">
                <tr>
                  <th className="py-2 pr-3">Severity</th>
                  <th className="py-2 pr-3">Substation / Sensor</th>
                  <th className="py-2 pr-3">Alert</th>
                  <th className="py-2 pr-3">Status</th>
                  <th className="py-2 pr-3">Triggered</th>
                  <th className="py-2">Actions</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[#1b2438]">
                {alertsQuery.data.map((alert) => (
                  <tr
                    key={alert.id}
                    onClick={() => setSelectedAlert(alert)}
                    className={`cursor-pointer hover:bg-[#161f33]/70 ${
                      selectedAlert?.id === alert.id ? "bg-[#182238]" : ""
                    }`}
                  >
                    <td className="py-3 pr-3">
                      <StatusBadge value={alert.severity} />
                    </td>
                    <td className="py-3 pr-3 font-mono text-slate-200">
                      <div>{alert.substation_code}</div>
                      <div className="text-[10px] text-slate-500">{alert.sensor_code}</div>
                    </td>
                    <td className="py-3 pr-3">
                      <div className="font-medium text-slate-100">{alert.category}</div>
                      <div className="text-[11px] text-slate-400">
                        {alert.metric_name}: {alert.observed_value} (limit {alert.threshold_value})
                      </div>
                    </td>
                    <td className="py-3 pr-3">
                      <StatusBadge value={alert.status} />
                    </td>
                    <td className="py-3 pr-3 font-mono text-slate-400">
                      {new Date(alert.triggered_at).toLocaleTimeString()}
                    </td>
                    <td className="py-3" onClick={(e) => e.stopPropagation()}>
                      <div className="flex gap-1.5">
                        {alert.status === "OPEN" && (
                          <button
                            onClick={() =>
                              ackMutation.mutate({ id: alert.id, actionNote: note || undefined })
                            }
                            className="px-2 py-1 rounded bg-amber-500/20 hover:bg-amber-500/30 text-amber-300 border border-amber-500/30 inline-flex items-center gap-1"
                          >
                            <Check className="w-3 h-3" /> Ack
                          </button>
                        )}
                        {alert.status !== "RESOLVED" && (
                          <button
                            onClick={() =>
                              resolveMutation.mutate({ id: alert.id, actionNote: note || undefined })
                            }
                            className="px-2 py-1 rounded bg-emerald-500/20 hover:bg-emerald-500/30 text-emerald-300 border border-emerald-500/30 inline-flex items-center gap-1"
                          >
                            <CheckCheck className="w-3 h-3" /> Resolve
                          </button>
                        )}
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          ) : (
            <div className="text-xs text-slate-500 py-10 text-center">
              No alerts match the current filter.
            </div>
          )}
        </div>

        <div className="bg-[#111827] border border-[#25314a] rounded-xl p-5">
          <h3 className="text-sm font-semibold text-white mb-3">Alert Lifecycle History</h3>
          {selectedAlert ? (
            <div className="space-y-4">
              <div>
                <div className="text-xs font-medium text-slate-100">{selectedAlert.title}</div>
                <div className="text-xs text-slate-400 mt-1">{selectedAlert.description}</div>
              </div>
              <div className="space-y-2 border-l border-[#25314a] pl-3">
                {selectedAlert.history.map((h) => (
                  <div key={h.id} className="text-xs space-y-0.5">
                    <div className="flex items-center gap-2">
                      <StatusBadge value={h.new_status} />
                      <span className="text-[11px] text-slate-400">by {h.actor}</span>
                    </div>
                    {h.note && <div className="text-[11px] text-slate-300">{h.note}</div>}
                    <div className="text-[10px] font-mono text-slate-500">
                      {new Date(h.occurred_at).toLocaleString()}
                    </div>
                  </div>
                ))}
              </div>
            </div>
          ) : (
            <div className="text-xs text-slate-500 py-10 text-center">
              Select an alert row to inspect its transition history.
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

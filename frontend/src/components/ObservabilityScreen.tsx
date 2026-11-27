import { useQuery } from "@tanstack/react-query";
import { fetchObservability } from "../api/client";
import { StatusBadge } from "./StatusBadge";

export function ObservabilityScreen() {
  const obsQuery = useQuery({
    queryKey: ["observability"],
    queryFn: fetchObservability,
    refetchInterval: 4000,
  });

  if (obsQuery.isLoading) {
    return <div className="text-xs text-slate-400 p-6">Probing distributed services...</div>;
  }

  if (obsQuery.isError || !obsQuery.data) {
    return (
      <div className="rounded-lg bg-rose-500/10 border border-rose-500/30 p-4 text-xs text-rose-300">
        Unable to retrieve observability telemetry from API Gateway.
      </div>
    );
  }

  const obs = obsQuery.data;

  return (
    <div className="space-y-6">
      <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
        <div className="bg-[#111827] border border-[#25314a] rounded-xl p-4">
          <div className="flex items-center justify-between">
            <span className="text-xs text-slate-400">API Gateway</span>
            <StatusBadge value={obs.api_gateway.healthy ? "HEALTHY" : "OFFLINE"} />
          </div>
          <div className="text-xs font-mono text-slate-300 mt-3">
            Checked: {new Date(obs.api_gateway.timestamp).toLocaleTimeString()}
          </div>
        </div>

        <div className="bg-[#111827] border border-[#25314a] rounded-xl p-4">
          <div className="flex items-center justify-between">
            <span className="text-xs text-slate-400">PostgreSQL Primary</span>
            <StatusBadge value={obs.postgresql.healthy ? "HEALTHY" : "CRITICAL"} />
          </div>
          <div className="text-xs font-mono text-slate-300 mt-3">
            Latency: {obs.postgresql.latency_ms} ms
          </div>
          {obs.postgresql.detail && (
            <div className="text-[11px] text-rose-400 mt-1">{obs.postgresql.detail}</div>
          )}
        </div>

        <div className="bg-[#111827] border border-[#25314a] rounded-xl p-4">
          <div className="flex items-center justify-between">
            <span className="text-xs text-slate-400">Redis Cache &amp; Pub/Sub</span>
            <StatusBadge value={obs.redis.healthy ? "HEALTHY" : "DEGRADED"} />
          </div>
          <div className="text-xs font-mono text-slate-300 mt-3">
            Latency: {obs.redis.latency_ms} ms
          </div>
          {obs.redis.detail && (
            <div className="text-[11px] text-amber-400 mt-1">{obs.redis.detail}</div>
          )}
        </div>
      </div>

      <div className="bg-[#111827] border border-[#25314a] rounded-xl p-5">
        <h2 className="text-sm font-semibold text-white mb-4">
          Microservices &amp; Kafka Pipeline Health
        </h2>
        <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
          {obs.services.map((svc) => (
            <div
              key={svc.service}
              className="rounded-lg bg-[#0d1424] border border-[#222f4a] p-4 space-y-2"
            >
              <div className="flex items-center justify-between">
                <span className="font-mono text-xs font-semibold text-white">{svc.service}</span>
                <StatusBadge
                  value={svc.ready ? "ONLINE" : svc.reachable ? "DEGRADED" : "OFFLINE"}
                />
              </div>
              {svc.error && <div className="text-xs text-rose-400">{svc.error}</div>}
              <div className="grid grid-cols-2 gap-2 text-[11px] text-slate-300 pt-1">
                {Object.entries(svc.details).map(([k, v]) => (
                  <div key={k} className="truncate">
                    <span className="text-slate-500">{k}: </span>
                    <span className="font-mono">{String(v)}</span>
                  </div>
                ))}
              </div>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}

interface StatusBadgeProps {
  value: string;
}

const STYLES: Record<string, string> = {
  NORMAL: "bg-emerald-500/15 text-emerald-400 border-emerald-500/30",
  ONLINE: "bg-emerald-500/15 text-emerald-400 border-emerald-500/30",
  ACTIVE: "bg-emerald-500/15 text-emerald-400 border-emerald-500/30",
  HEALTHY: "bg-emerald-500/15 text-emerald-400 border-emerald-500/30",
  RESOLVED: "bg-emerald-500/15 text-emerald-400 border-emerald-500/30",
  WARNING: "bg-amber-500/15 text-amber-400 border-amber-500/30",
  ACKNOWLEDGED: "bg-amber-500/15 text-amber-400 border-amber-500/30",
  DEGRADED: "bg-amber-500/15 text-amber-400 border-amber-500/30",
  CRITICAL: "bg-rose-500/15 text-rose-400 border-rose-500/30",
  OPEN: "bg-rose-500/15 text-rose-400 border-rose-500/30",
  OFFLINE: "bg-slate-600/20 text-slate-400 border-slate-500/30",
};

export function StatusBadge({ value }: StatusBadgeProps) {
  const key = value.toUpperCase();
  const cls = STYLES[key] || "bg-slate-700/30 text-slate-300 border-slate-600/40";
  return (
    <span
      className={`inline-flex items-center px-2 py-0.5 rounded text-xs font-medium border tracking-wide ${cls}`}
    >
      {key}
    </span>
  );
}

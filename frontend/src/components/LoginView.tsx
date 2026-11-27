import { useState, type FormEvent } from "react";
import { Activity, ShieldAlert, Zap } from "lucide-react";
import { login } from "../api/client";
import { useGridStore } from "../store/useGridStore";

export function LoginView() {
  const setAuth = useGridStore((s) => s.setAuth);
  const [username, setUsername] = useState("operator@gridpulse.local");
  const [password, setPassword] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setError(null);
    setLoading(true);
    try {
      const res = await login(username, password);
      setAuth(res.access_token, res.user);
    } catch (err: unknown) {
      const message =
        (err as { response?: { data?: { detail?: string } } })?.response?.data?.detail ||
        "Authentication failed. Verify API Gateway is running.";
      setError(message);
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="min-h-screen bg-[#090e1a] flex items-center justify-center p-6">
      <div className="w-full max-w-md bg-[#111827] border border-[#25314a] rounded-xl shadow-2xl p-8">
        <div className="flex items-center gap-3 mb-6">
          <div className="p-2.5 rounded-lg bg-emerald-500/10 border border-emerald-500/30 text-emerald-400">
            <Zap className="w-6 h-6" />
          </div>
          <div>
            <h1 className="text-xl font-semibold tracking-tight text-white">GridPulse</h1>
            <p className="text-xs text-slate-400">Real-Time Grid Telemetry &amp; Operations</p>
          </div>
        </div>

        <div className="mb-6 rounded-lg bg-amber-500/10 border border-amber-500/30 p-3 flex gap-2.5 text-xs text-amber-300">
          <ShieldAlert className="w-4 h-4 shrink-0 mt-0.5" />
          <span>
            Simulation environment only. Never connects to or issues commands to real electrical
            grid or SCADA hardware.
          </span>
        </div>

        <form onSubmit={handleSubmit} className="space-y-4">
          <div>
            <label className="block text-xs font-medium text-slate-300 mb-1.5">
              Operator / Admin Username
            </label>
            <input
              type="text"
              value={username}
              onChange={(e) => setUsername(e.target.value)}
              className="w-full rounded-lg bg-[#0a0f1c] border border-[#25314a] px-3 py-2 text-sm text-white focus:outline-none focus:border-emerald-500"
              required
            />
          </div>
          <div>
            <label className="block text-xs font-medium text-slate-300 mb-1.5">Password</label>
            <input
              type="password"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              placeholder="Enter configured password"
              className="w-full rounded-lg bg-[#0a0f1c] border border-[#25314a] px-3 py-2 text-sm text-white focus:outline-none focus:border-emerald-500"
              required
            />
          </div>

          {error && (
            <div className="rounded-lg bg-rose-500/10 border border-rose-500/30 p-2.5 text-xs text-rose-300">
              {error}
            </div>
          )}

          <button
            type="submit"
            disabled={loading}
            className="w-full py-2.5 px-4 rounded-lg bg-emerald-600 hover:bg-emerald-500 disabled:opacity-50 text-white text-sm font-medium transition-colors flex items-center justify-center gap-2"
          >
            <Activity className="w-4 h-4" />
            {loading ? "Authenticating..." : "Sign In to Operations Console"}
          </button>
        </form>

        <div className="mt-6 pt-4 border-t border-[#1f293d] text-xs text-slate-400 space-y-1">
          <p className="font-medium text-slate-300">Local Demo Accounts (from .env):</p>
          <p>Operator: operator@gridpulse.local</p>
          <p>Admin: admin@gridpulse.local</p>
        </div>
      </div>
    </div>
  );
}

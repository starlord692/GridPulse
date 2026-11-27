import { useEffect, useRef } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { WS_BASE_URL } from "../api/client";
import { useGridStore } from "../store/useGridStore";
import type { TelemetryReadingPoint } from "../types/grid";

interface WsEnvelope {
  type: string;
  data: Record<string, unknown>;
}

export function useGridWebSocket(token: string | null) {
  const queryClient = useQueryClient();
  const setWsConnected = useGridStore((s) => s.setWsConnected);
  const pushLiveReading = useGridStore((s) => s.pushLiveReading);
  const wsRef = useRef<WebSocket | null>(null);
  const retryRef = useRef<number>(0);
  const lastInvalidateRef = useRef<number>(0);

  useEffect(() => {
    if (!token) {
      setWsConnected(false);
      return;
    }

    let cancelled = false;
    let reconnectTimer: number | undefined;
    let pingTimer: number | undefined;

    const connect = () => {
      if (cancelled) return;
      if (wsRef.current && wsRef.current.readyState === WebSocket.OPEN) {
        return;
      }

      const url = `${WS_BASE_URL}/ws/telemetry?token=${encodeURIComponent(token)}`;
      const ws = new WebSocket(url);
      wsRef.current = ws;

      ws.onopen = () => {
        if (cancelled) return;
        retryRef.current = 0;
        setWsConnected(true);
        pingTimer = window.setInterval(() => {
          if (ws.readyState === WebSocket.OPEN) {
            ws.send("ping");
          }
        }, 25000);
      };

      ws.onmessage = (event) => {
        try {
          const parsed = JSON.parse(event.data) as WsEnvelope;
          if (parsed.type === "telemetry.reading") {
            const d = parsed.data;
            const m = d.measurements as Record<string, number>;
            if (m) {
              const point: TelemetryReadingPoint = {
                substation_code: String(d.substation_code),
                sensor_code: String(d.sensor_code),
                voltage_kv: Number(m.voltage_kv),
                current_a: Number(m.current_a),
                frequency_hz: Number(m.frequency_hz),
                active_power_mw: Number(m.active_power_mw),
                reactive_power_mvar: Number(m.reactive_power_mvar),
                power_factor: Number(m.power_factor),
                temperature_c: Number(m.temperature_c),
                anomaly_score: Number(d.anomaly_score || 0),
                severity: (d.severity as TelemetryReadingPoint["severity"]) || "NORMAL",
                recorded_at: String(d.timestamp),
              };
              pushLiveReading(point);
              const now = Date.now();
              if (now - lastInvalidateRef.current > 3000) {
                lastInvalidateRef.current = now;
                void queryClient.invalidateQueries({ queryKey: ["overview"] });
                void queryClient.invalidateQueries({ queryKey: ["substations"] });
              }
            }
          } else if (parsed.type === "alert.created" || parsed.type === "alert.updated") {
            void queryClient.invalidateQueries({ queryKey: ["alerts"] });
            void queryClient.invalidateQueries({ queryKey: ["overview"] });
          }
        } catch {
          // Ignore non-JSON frames
        }
      };

      ws.onclose = () => {
        setWsConnected(false);
        if (pingTimer) window.clearInterval(pingTimer);
        if (!cancelled) {
          const backoffMs = Math.min(15000, 1000 * Math.pow(2, retryRef.current));
          retryRef.current += 1;
          reconnectTimer = window.setTimeout(connect, backoffMs);
        }
      };

      ws.onerror = () => {
        ws.close();
      };
    };

    connect();

    return () => {
      cancelled = true;
      if (reconnectTimer) window.clearTimeout(reconnectTimer);
      if (pingTimer) window.clearInterval(pingTimer);
      if (wsRef.current) {
        wsRef.current.close();
        wsRef.current = null;
      }
      setWsConnected(false);
    };
  }, [token, pushLiveReading, queryClient, setWsConnected]);
}

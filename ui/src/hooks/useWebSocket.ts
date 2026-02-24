import { useCallback, useEffect, useRef, useState } from 'react';
import type { TagRead, ZoneEventResponse } from '../api/client';

export interface EventStreamOptions {
  /** Filter by exact EPC. */
  epc?: string;
  /** Filter by zone name. */
  zone?: string;
  /** Event types to subscribe to (e.g. ["read", "zone_entry"]). */
  eventTypes?: string[];
  /** Called for each incoming tag read event. */
  onTagRead?: (event: TagRead) => void;
  /** Called for each incoming zone event. */
  onZoneEvent?: (eventType: string, event: ZoneEventResponse) => void;
  /** Called on every heartbeat. */
  onHeartbeat?: () => void;
  /** Set to false to disable the connection. Default true. */
  enabled?: boolean;
}

export interface EventStreamState {
  connected: boolean;
  lastEvent: unknown | null;
  error: string | null;
}

const MIN_BACKOFF_MS = 1_000;
const MAX_BACKOFF_MS = 30_000;

/**
 * React hook that manages a WebSocket connection to /api/v1/ws/events.
 *
 * Auto-reconnects on disconnect with exponential backoff (1s .. 30s).
 * Backoff resets on successful connection.
 */
export function useEventStream(options: EventStreamOptions = {}): EventStreamState {
  const { epc, zone, eventTypes, onTagRead, onZoneEvent, onHeartbeat, enabled = true } = options;

  const [connected, setConnected] = useState(false);
  const [lastEvent, setLastEvent] = useState<unknown | null>(null);
  const [error, setError] = useState<string | null>(null);

  // Keep callbacks in refs so the effect doesn't re-run on every render.
  const onTagReadRef = useRef(onTagRead);
  onTagReadRef.current = onTagRead;
  const onZoneEventRef = useRef(onZoneEvent);
  onZoneEventRef.current = onZoneEvent;
  const onHeartbeatRef = useRef(onHeartbeat);
  onHeartbeatRef.current = onHeartbeat;

  const buildUrl = useCallback(() => {
    const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const params = new URLSearchParams();
    if (epc) params.set('epc', epc);
    if (zone) params.set('zone', zone);
    if (eventTypes && eventTypes.length > 0) params.set('event_types', eventTypes.join(','));
    const qs = params.toString();
    return `${proto}//${window.location.host}/api/v1/ws/events${qs ? `?${qs}` : ''}`;
  }, [epc, zone, eventTypes]);

  useEffect(() => {
    if (!enabled) {
      setConnected(false);
      return;
    }

    let ws: WebSocket | null = null;
    let backoff = MIN_BACKOFF_MS;
    let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
    let unmounted = false;

    function connect() {
      if (unmounted) return;

      const url = buildUrl();
      ws = new WebSocket(url);

      ws.onopen = () => {
        if (unmounted) return;
        setConnected(true);
        setError(null);
        backoff = MIN_BACKOFF_MS; // reset on success
      };

      ws.onmessage = (ev) => {
        if (unmounted) return;
        try {
          const msg = JSON.parse(ev.data) as { type: string; data?: unknown; timestamp?: string };
          setLastEvent(msg);

          if (msg.type === 'heartbeat') {
            onHeartbeatRef.current?.();
          } else if (msg.type === 'tag_read') {
            onTagReadRef.current?.(msg.data as TagRead);
          } else {
            // zone_entry, zone_exit, zone_transition
            onZoneEventRef.current?.(msg.type, msg.data as ZoneEventResponse);
          }
        } catch {
          // Ignore malformed messages.
        }
      };

      ws.onclose = () => {
        if (unmounted) return;
        setConnected(false);
        scheduleReconnect();
      };

      ws.onerror = () => {
        if (unmounted) return;
        setError('WebSocket connection error');
        // onclose will fire after onerror, which handles reconnect.
      };
    }

    function scheduleReconnect() {
      if (unmounted) return;
      reconnectTimer = setTimeout(() => {
        connect();
      }, backoff);
      backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
    }

    connect();

    return () => {
      unmounted = true;
      if (reconnectTimer) clearTimeout(reconnectTimer);
      if (ws) {
        ws.onclose = null; // prevent reconnect on intentional close
        ws.close();
      }
    };
  }, [enabled, buildUrl]);

  return { connected, lastEvent, error };
}

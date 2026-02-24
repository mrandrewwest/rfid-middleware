import { useCallback, useEffect, useState } from 'react';
import { NavLink, Outlet } from 'react-router-dom';
import {
  Activity,
  Box,
  ChevronLeft,
  ChevronRight,
  Cpu,
  Database,
  LayoutDashboard,
  MapPin,
  Plug,
  Radio,
  Settings,
  Tag,
  Wifi,
  WifiOff,
} from 'lucide-react';
import type { SystemStatus } from '../api/client';
import { getSystemStatus } from '../api/client';

interface NavItem {
  to: string;
  label: string;
  icon: React.ReactNode;
}

const NAV_ITEMS: NavItem[] = [
  { to: '/', label: 'Dashboard', icon: <LayoutDashboard size={20} /> },
  { to: '/zones', label: 'Zones', icon: <MapPin size={20} /> },
  { to: '/tags', label: 'Tags', icon: <Tag size={20} /> },
  { to: '/readers', label: 'Readers', icon: <Radio size={20} /> },
  { to: '/items', label: 'Item Master', icon: <Database size={20} /> },
  { to: '/pipeline', label: 'Pipeline', icon: <Activity size={20} /> },
  { to: '/plugins', label: 'Plugins', icon: <Plug size={20} /> },
  { to: '/system', label: 'System', icon: <Settings size={20} /> },
];

const STATUS_COLORS: Record<string, string> = {
  healthy: 'bg-status-healthy',
  degraded: 'bg-status-degraded',
  unhealthy: 'bg-status-unhealthy',
};

export function Layout() {
  const [collapsed, setCollapsed] = useState(false);
  const [status, setStatus] = useState<SystemStatus | null>(null);

  const fetchStatus = useCallback(async () => {
    try {
      const s = await getSystemStatus();
      setStatus(s);
    } catch {
      // Silently ignore — the status indicator will remain stale.
    }
  }, []);

  useEffect(() => {
    fetchStatus();
    const id = setInterval(fetchStatus, 5_000);
    return () => clearInterval(id);
  }, [fetchStatus]);

  const statusColor = status ? STATUS_COLORS[status.status] ?? 'bg-slate-400' : 'bg-slate-400';

  return (
    <div className="flex h-screen overflow-hidden">
      {/* Sidebar */}
      <aside
        className={`flex flex-col bg-sidebar text-sidebar-text transition-[width] duration-200 ${
          collapsed ? 'w-16' : 'w-56'
        }`}
      >
        {/* Logo / header */}
        <div className="flex h-14 items-center gap-2 border-b border-slate-700 px-4">
          <Box size={24} className="shrink-0 text-brand-400" />
          {!collapsed && (
            <span className="text-sm font-semibold tracking-wide text-sidebar-text-active">
              RFID Middleware
            </span>
          )}
        </div>

        {/* Navigation links */}
        <nav className="flex-1 overflow-y-auto py-2">
          {NAV_ITEMS.map((item) => (
            <NavLink
              key={item.to}
              to={item.to}
              end={item.to === '/'}
              className={({ isActive }) =>
                `flex items-center gap-3 px-4 py-2.5 text-sm transition-colors ${
                  isActive
                    ? 'bg-sidebar-active text-sidebar-text-active'
                    : 'hover:bg-sidebar-hover'
                } ${collapsed ? 'justify-center' : ''}`
              }
              title={item.label}
            >
              {item.icon}
              {!collapsed && <span>{item.label}</span>}
            </NavLink>
          ))}
        </nav>

        {/* Collapse toggle */}
        <button
          onClick={() => setCollapsed((c) => !c)}
          className="flex h-10 items-center justify-center border-t border-slate-700 text-sidebar-text hover:bg-sidebar-hover"
          title={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
        >
          {collapsed ? <ChevronRight size={18} /> : <ChevronLeft size={18} />}
        </button>
      </aside>

      {/* Main content area */}
      <div className="flex flex-1 flex-col overflow-hidden">
        {/* Top bar */}
        <header className="flex h-14 items-center justify-between border-b border-slate-200 bg-white px-6">
          <div className="flex items-center gap-4">
            {/* System status dot */}
            <div className="flex items-center gap-2">
              <span className={`inline-block h-2.5 w-2.5 rounded-full ${statusColor}`} />
              <span className="text-xs font-medium uppercase tracking-wider text-slate-500">
                {status?.status ?? 'unknown'}
              </span>
            </div>

            {/* MQTT status */}
            <div className="flex items-center gap-1.5 text-xs text-slate-500">
              {status?.mqtt_connected ? (
                <Wifi size={14} className="text-status-healthy" />
              ) : (
                <WifiOff size={14} className="text-status-unhealthy" />
              )}
              <span>MQTT</span>
            </div>
          </div>

          <div className="flex items-center gap-6 text-xs text-slate-500">
            {/* Active tags */}
            <div className="flex items-center gap-1.5">
              <Cpu size={14} />
              <span>{status?.active_tags ?? 0} tags</span>
            </div>

            {/* Version */}
            <span className="rounded bg-slate-100 px-2 py-0.5 font-mono text-[10px]">
              v{status?.version ?? '—'}
            </span>
          </div>
        </header>

        {/* Page content */}
        <main className="flex-1 overflow-y-auto p-6">
          <Outlet />
        </main>
      </div>
    </div>
  );
}

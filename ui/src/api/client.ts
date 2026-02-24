/**
 * Typed API client for the RFID Middleware backend.
 *
 * All paths are relative — the UI is served from the same origin.
 * During development, Vite proxies /api to localhost:8000.
 */

const BASE_URL = '/api/v1';

// ---------------------------------------------------------------------------
// Error handling
// ---------------------------------------------------------------------------

export class ApiError extends Error {
  constructor(
    public readonly status: number,
    public readonly statusText: string,
    public readonly body: unknown,
  ) {
    super(`API error ${status}: ${statusText}`);
    this.name = 'ApiError';
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const url = path.startsWith('http') ? path : `${BASE_URL}${path}`;
  const res = await fetch(url, {
    ...init,
    headers: {
      'Content-Type': 'application/json',
      ...init?.headers,
    },
  });
  if (!res.ok) {
    let body: unknown;
    try {
      body = await res.json();
    } catch {
      body = await res.text();
    }
    throw new ApiError(res.status, res.statusText, body);
  }
  if (res.status === 204) return undefined as T;
  return res.json() as Promise<T>;
}

// ---------------------------------------------------------------------------
// Shared types
// ---------------------------------------------------------------------------

export interface PaginatedResponse<T> {
  items: T[];
  total: number;
  skip: number;
  limit: number;
  has_more: boolean;
}

// ---------------------------------------------------------------------------
// System
// ---------------------------------------------------------------------------

export interface PipelineStageStats {
  stage_name: string;
  stats: Record<string, unknown>;
}

export interface PipelineStageDetail {
  name: string;
  type: string;
  enabled: boolean;
  config: Record<string, unknown>;
  stats: Record<string, unknown>;
}

export interface SystemStatus {
  status: 'healthy' | 'degraded' | 'unhealthy';
  uptime_seconds: number;
  mqtt_connected: boolean;
  database_connected: boolean;
  pipeline_stages: PipelineStageStats[];
  buffer_utilization: number;
  active_tags: number;
  tags_per_second: number;
  version: string;
}

export interface HealthCheck {
  status: string;
  mqtt_connected: boolean;
  version: string;
}

export interface ReadyCheck {
  status: 'ready' | 'not_ready';
  checks: {
    database: 'ok' | 'unavailable';
    mqtt: 'ok' | 'unavailable';
  };
}

export function getHealth(): Promise<HealthCheck> {
  return request<HealthCheck>('/health'.replace('/api/v1', ''));
}

export function getReady(): Promise<ReadyCheck> {
  return request<ReadyCheck>('/ready'.replace('/api/v1', ''));
}

export function getSystemStatus(): Promise<SystemStatus> {
  return request<SystemStatus>('/system/status');
}

export function getSystemConfig(): Promise<Record<string, unknown>> {
  return request<Record<string, unknown>>('/system/config');
}

export function getPipelineStages(): Promise<PipelineStageDetail[]> {
  return request<PipelineStageDetail[]>('/system/pipeline');
}

export function enablePipelineStage(name: string): Promise<PipelineStageDetail> {
  return request<PipelineStageDetail>(`/system/pipeline/${encodeURIComponent(name)}/enable`, {
    method: 'POST',
  });
}

export function disablePipelineStage(name: string): Promise<PipelineStageDetail> {
  return request<PipelineStageDetail>(`/system/pipeline/${encodeURIComponent(name)}/disable`, {
    method: 'POST',
  });
}

export function triggerRetention(): Promise<{ status: string }> {
  return request<{ status: string }>('/system/retention/run', { method: 'POST' });
}

// ---------------------------------------------------------------------------
// Zones
// ---------------------------------------------------------------------------

export interface TagPresence {
  epc: string;
  zone: string;
  entered_at: string;
  last_seen_at: string;
  dwell_seconds: number;
  read_count: number;
  last_rssi: number;
  sku: string | null;
  product_name: string | null;
}

export interface ZoneStatus {
  zone: string;
  zone_type: string;
  description: string | null;
  active_tag_count: number;
  tags?: TagPresence[] | null;
}

export interface HourlyEntryCount {
  hour: number;
  count: number;
}

export interface ZoneAnalytics {
  zone: string;
  period: string;
  since: string;
  until: string;
  total_entries: number;
  total_exits: number;
  unique_tags: number;
  avg_dwell_seconds: number;
  min_dwell_seconds: number;
  max_dwell_seconds: number;
  p50_dwell_seconds: number;
  p90_dwell_seconds: number;
  p99_dwell_seconds: number;
  entries_by_hour: HourlyEntryCount[];
  peak_occupancy: number;
  avg_occupancy: number;
}

export interface ZoneEventResponse {
  id: string;
  event_type: string;
  epc: string;
  zone: string | null;
  from_zone: string | null;
  to_zone: string | null;
  dwell_seconds: number | null;
  read_count: number | null;
  rssi: number | null;
  reader_name: string | null;
  antenna_port: number | null;
  enrichment_data: Record<string, unknown> | null;
  timestamp: string;
}

export function getZones(): Promise<ZoneStatus[]> {
  return request<ZoneStatus[]>('/zones');
}

export function getZoneDetail(name: string): Promise<ZoneStatus> {
  return request<ZoneStatus>(`/zones/${encodeURIComponent(name)}`);
}

export interface ZoneEventsQuery {
  event_type?: string;
  since?: string;
  until?: string;
  skip?: number;
  limit?: number;
}

export function getZoneEvents(
  zone: string,
  params?: ZoneEventsQuery,
): Promise<PaginatedResponse<ZoneEventResponse>> {
  const qs = buildQuery(params);
  return request<PaginatedResponse<ZoneEventResponse>>(
    `/zones/${encodeURIComponent(zone)}/events${qs}`,
  );
}

export interface ZoneAnalyticsQuery {
  period?: 'hour' | 'day' | 'week';
  since?: string;
  until?: string;
}

export function getZoneAnalytics(
  zone: string,
  params?: ZoneAnalyticsQuery,
): Promise<ZoneAnalytics> {
  const qs = buildQuery(params);
  return request<ZoneAnalytics>(`/zones/${encodeURIComponent(zone)}/analytics${qs}`);
}

// ---------------------------------------------------------------------------
// Tags
// ---------------------------------------------------------------------------

export interface EnrichmentData {
  sku: string | null;
  product_name: string | null;
  category: string | null;
  description: string | null;
  location: string | null;
  owner: string | null;
  metadata: Record<string, unknown>;
  matched: boolean;
}

export interface TagTrack {
  epc: string;
  current_zone: string | null;
  current_dwell_seconds: number | null;
  enrichment: EnrichmentData | null;
  recent_reads: TagRead[];
  zone_history: ZoneEventResponse[];
}

export interface TagQuery {
  zone?: string;
  epc_prefix?: string;
  skip?: number;
  limit?: number;
}

export function getTags(params?: TagQuery): Promise<PaginatedResponse<TagPresence>> {
  const qs = buildQuery(params);
  return request<PaginatedResponse<TagPresence>>(`/tags${qs}`);
}

export interface TagSearchQuery {
  q: string;
  skip?: number;
  limit?: number;
}

export function searchTags(params: TagSearchQuery): Promise<PaginatedResponse<TagTrack>> {
  const qs = buildQuery(params);
  return request<PaginatedResponse<TagTrack>>(`/tags/search${qs}`);
}

export function getTagDetail(epc: string): Promise<TagTrack> {
  return request<TagTrack>(`/tags/${encodeURIComponent(epc)}`);
}

export function getTagReadsForEpc(
  epc: string,
  params?: { skip?: number; limit?: number; since?: string; until?: string },
): Promise<PaginatedResponse<TagRead>> {
  const qs = buildQuery(params);
  return request<PaginatedResponse<TagRead>>(`/tags/${encodeURIComponent(epc)}/reads${qs}`);
}

export function getTagEventsForEpc(
  epc: string,
  params?: { skip?: number; limit?: number; since?: string; until?: string },
): Promise<PaginatedResponse<ZoneEventResponse>> {
  const qs = buildQuery(params);
  return request<PaginatedResponse<ZoneEventResponse>>(
    `/tags/${encodeURIComponent(epc)}/events${qs}`,
  );
}

// ---------------------------------------------------------------------------
// Tag Reads
// ---------------------------------------------------------------------------

export interface TagRead {
  id: string;
  epc: string;
  tid: string | null;
  reader_name: string;
  antenna_port: number;
  rssi: number;
  phase_angle: number | null;
  frequency: number | null;
  read_timestamp: string;
  zone: string | null;
  sku: string | null;
  product_name: string | null;
  category: string | null;
  enrichment_data: Record<string, unknown> | null;
  pipeline_timestamp: string;
}

export interface TagReadQuery {
  epc?: string;
  zone?: string;
  reader_name?: string;
  antenna_port?: number;
  min_rssi?: number;
  max_rssi?: number;
  sku?: string;
  category?: string;
  count?: boolean;
  skip?: number;
  limit?: number;
  since?: string;
  until?: string;
  sort_by?: string;
  sort_order?: 'asc' | 'desc';
}

export function getTagReads(params?: TagReadQuery): Promise<PaginatedResponse<TagRead>> {
  const qs = buildQuery(params);
  return request<PaginatedResponse<TagRead>>(`/reads${qs}`);
}

export interface LatestReadsQuery {
  zone?: string;
  since?: string;
  count?: boolean;
  skip?: number;
  limit?: number;
}

export function getLatestReads(params?: LatestReadsQuery): Promise<PaginatedResponse<TagRead>> {
  const qs = buildQuery(params);
  return request<PaginatedResponse<TagRead>>(`/reads/latest${qs}`);
}

// ---------------------------------------------------------------------------
// Readers
// ---------------------------------------------------------------------------

export interface ReaderStatus {
  name: string;
  host: string;
  port: number;
  preset: string;
  antennas: number[];
  online: boolean;
  details?: Record<string, unknown> | null;
  error?: string | null;
}

export function getReaders(): Promise<ReaderStatus[]> {
  return request<ReaderStatus[]>('/readers');
}

export function getReaderDetail(name: string): Promise<ReaderStatus> {
  return request<ReaderStatus>(`/readers/${encodeURIComponent(name)}`);
}

export function startReader(
  name: string,
  preset?: string,
): Promise<Record<string, unknown>> {
  return request<Record<string, unknown>>(`/readers/${encodeURIComponent(name)}/start`, {
    method: 'POST',
    body: JSON.stringify(preset ? { preset } : {}),
  });
}

export function stopReader(name: string): Promise<Record<string, unknown>> {
  return request<Record<string, unknown>>(`/readers/${encodeURIComponent(name)}/stop`, {
    method: 'POST',
  });
}

export function getReaderConfig(name: string): Promise<Record<string, unknown>> {
  return request<Record<string, unknown>>(`/readers/${encodeURIComponent(name)}/config`);
}

export function updateReaderConfig(
  name: string,
  config: Record<string, unknown>,
  confirm = false,
): Promise<Record<string, unknown>> {
  return request<Record<string, unknown>>(
    `/readers/${encodeURIComponent(name)}/config?confirm=${confirm}`,
    { method: 'PUT', body: JSON.stringify({ config }) },
  );
}

export function configureReaderMqtt(
  name: string,
  brokerHost: string,
  brokerPort = 1883,
): Promise<Record<string, unknown>> {
  return request<Record<string, unknown>>(`/readers/${encodeURIComponent(name)}/mqtt`, {
    method: 'POST',
    body: JSON.stringify({ broker_host: brokerHost, broker_port: brokerPort }),
  });
}

// ---------------------------------------------------------------------------
// Plugins
// ---------------------------------------------------------------------------

export interface PluginInfo {
  name: string;
  class_name: string;
  source: string;
  enabled: boolean;
  status: 'active' | 'disabled' | 'error';
  loaded_at: string;
  error: string | null;
  event_count: number;
  config: Record<string, unknown>;
}

export interface PluginStats {
  name: string;
  events_processed: number;
  events_passed: number;
  events_filtered: number;
  errors: number;
  avg_process_time_ms: number;
  last_error: string | null;
  last_error_at: string | null;
}

export interface PluginAvailable {
  file: string;
  loaded: boolean;
}

export interface PluginValidation {
  valid: boolean;
  errors: string[];
  class_name: string;
  methods: string[];
}

export function getPlugins(): Promise<PluginInfo[]> {
  return request<PluginInfo[]>('/plugins');
}

export function getPluginDetail(name: string): Promise<PluginInfo> {
  return request<PluginInfo>(`/plugins/${encodeURIComponent(name)}`);
}

export function getPluginStats(name: string): Promise<PluginStats> {
  return request<PluginStats>(`/plugins/${encodeURIComponent(name)}/stats`);
}

export function enablePlugin(name: string): Promise<PluginInfo> {
  return request<PluginInfo>(`/plugins/${encodeURIComponent(name)}/enable`, { method: 'POST' });
}

export function disablePlugin(name: string): Promise<PluginInfo> {
  return request<PluginInfo>(`/plugins/${encodeURIComponent(name)}/disable`, { method: 'POST' });
}

export function reloadPlugin(name: string): Promise<PluginInfo> {
  return request<PluginInfo>(`/plugins/${encodeURIComponent(name)}/reload`, { method: 'POST' });
}

export function getAvailablePlugins(): Promise<PluginAvailable[]> {
  return request<PluginAvailable[]>('/plugins/available');
}

export function validatePlugin(spec: {
  file?: string;
  module?: string;
  class_name: string;
  config?: Record<string, unknown>;
}): Promise<PluginValidation> {
  return request<PluginValidation>('/plugins/validate', {
    method: 'POST',
    body: JSON.stringify(spec),
  });
}

// ---------------------------------------------------------------------------
// Item Master
// ---------------------------------------------------------------------------

export interface ItemMaster {
  id: string;
  epc: string;
  tid: string | null;
  sku: string | null;
  product_name: string | null;
  category: string | null;
  description: string | null;
  location: string | null;
  owner: string | null;
  metadata: Record<string, unknown>;
  is_active: boolean;
  created_at: string;
  updated_at: string;
}

export interface ItemMasterStats {
  total_active: number;
  total_inactive: number;
  categories: string[];
}

export interface ItemMasterCreate {
  epc: string;
  sku?: string | null;
  product_name?: string | null;
  category?: string | null;
  description?: string | null;
  location?: string | null;
  owner?: string | null;
  metadata?: Record<string, unknown>;
}

export interface ItemMasterUpdate {
  sku?: string | null;
  product_name?: string | null;
  category?: string | null;
  description?: string | null;
  location?: string | null;
  owner?: string | null;
  metadata?: Record<string, unknown>;
}

export interface ItemListQuery {
  skip?: number;
  limit?: number;
  category?: string;
  sku?: string;
  search?: string;
}

export interface ItemListResponse {
  items: ItemMaster[];
  total: number;
  skip: number;
  limit: number;
}

export function getItems(params?: ItemListQuery): Promise<ItemListResponse> {
  const qs = buildQuery(params);
  return request<ItemListResponse>(`/items${qs}`);
}

export function getItemDetail(epc: string): Promise<ItemMaster> {
  return request<ItemMaster>(`/items/${encodeURIComponent(epc)}`);
}

export function createItem(item: ItemMasterCreate): Promise<ItemMaster> {
  return request<ItemMaster>('/items', {
    method: 'POST',
    body: JSON.stringify(item),
  });
}

export function updateItem(epc: string, updates: ItemMasterUpdate): Promise<ItemMaster> {
  return request<ItemMaster>(`/items/${encodeURIComponent(epc)}`, {
    method: 'PATCH',
    body: JSON.stringify(updates),
  });
}

export function deleteItem(epc: string): Promise<void> {
  return request<void>(`/items/${encodeURIComponent(epc)}`, { method: 'DELETE' });
}

export function getItemStats(): Promise<ItemMasterStats> {
  return request<ItemMasterStats>('/items/stats');
}

export function bulkUpsertItems(
  items: ItemMasterCreate[],
): Promise<{ upserted: number }> {
  return request<{ upserted: number }>('/items/bulk', {
    method: 'POST',
    body: JSON.stringify({ items }),
  });
}

// ---------------------------------------------------------------------------
// Webhooks
// ---------------------------------------------------------------------------

export type WebhookEventType =
  | 'zone_entry'
  | 'zone_exit'
  | 'zone_transition'
  | 'tag_first_seen';

export interface WebhookFilters {
  epcs?: string[] | null;
  zones?: string[] | null;
  categories?: string[] | null;
}

export interface WebhookConfig {
  id: string;
  name: string;
  url: string;
  events: WebhookEventType[];
  filters?: WebhookFilters | null;
  enabled: boolean;
  secret?: string | null;
  retry_attempts: number;
  timeout_seconds: number;
}

export interface WebhookCreate {
  name: string;
  url: string;
  events: WebhookEventType[];
  filters?: WebhookFilters;
  enabled?: boolean;
  secret?: string | null;
  retry_attempts?: number;
  timeout_seconds?: number;
}

export interface WebhookUpdate {
  name?: string;
  url?: string;
  events?: WebhookEventType[];
  filters?: WebhookFilters;
  enabled?: boolean;
  secret?: string | null;
  retry_attempts?: number;
  timeout_seconds?: number;
}

export interface WebhookDeliveryStats {
  total_deliveries: number;
  successful: number;
  failed: number;
  avg_response_ms: number;
  last_delivery: string | null;
  last_error: string | null;
}

export interface WebhookTestResult {
  success: boolean;
  status_code: number | null;
  response_time_ms: number;
  error: string | null;
}

export function getWebhooks(): Promise<WebhookConfig[]> {
  return request<WebhookConfig[]>('/webhooks');
}

export function getWebhook(id: string): Promise<WebhookConfig> {
  return request<WebhookConfig>(`/webhooks/${encodeURIComponent(id)}`);
}

export function createWebhook(webhook: WebhookCreate): Promise<WebhookConfig> {
  return request<WebhookConfig>('/webhooks', {
    method: 'POST',
    body: JSON.stringify(webhook),
  });
}

export function updateWebhook(id: string, updates: WebhookUpdate): Promise<WebhookConfig> {
  return request<WebhookConfig>(`/webhooks/${encodeURIComponent(id)}`, {
    method: 'PATCH',
    body: JSON.stringify(updates),
  });
}

export function deleteWebhook(id: string): Promise<void> {
  return request<void>(`/webhooks/${encodeURIComponent(id)}`, { method: 'DELETE' });
}

export function testWebhook(id: string): Promise<WebhookTestResult> {
  return request<WebhookTestResult>(`/webhooks/${encodeURIComponent(id)}/test`, {
    method: 'POST',
  });
}

export function getWebhookStats(id: string): Promise<WebhookDeliveryStats> {
  return request<WebhookDeliveryStats>(`/webhooks/${encodeURIComponent(id)}/stats`);
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function buildQuery<T extends object>(params?: T): string {
  if (!params) return '';
  const entries = Object.entries(params).filter(
    ([, v]) => v !== undefined && v !== null && v !== '',
  );
  if (entries.length === 0) return '';
  const qs = new URLSearchParams();
  for (const [k, v] of entries) {
    qs.set(k, String(v));
  }
  return `?${qs.toString()}`;
}

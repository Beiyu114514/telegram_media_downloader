export interface TransportFloodEvent {
  ts: string
  dc_id: number | string
  attempt: number
  delay_s: number
  source: string
}

export interface TransportPoolState {
  dc_id: number
  slots: number
  max_size: number
  flood_episodes: number
  cooldown_remaining: number
}

export interface TransportAimdState {
  current_depth: number
  base_depth: number
  flood_episodes: number
  consecutive_timeouts: number
  recovery_reads: number
}

export interface DownloadBudgetBucket {
  client_index: number
  dc_id: number | string
  small: boolean
  used_bytes: number
  limit_bytes: number
  waiting: number
  reservations: number
  waits: number
  releases: number
}

export interface DownloadBudgetStatus {
  enabled: boolean
  limit_bytes: number
  small_bucket: boolean
  total_waits: number
  buckets: DownloadBudgetBucket[]
}

export interface TransportPacingState {
  enabled: boolean
  initial_ms: number
  min_ms: number
}

export interface TransportSpeedState {
  bitrate_bps: number
  is_fast: boolean
  fresh: boolean
  samples: number
  sample_age_seconds: number | null
}

export interface TransportStatusResponse {
  transport_flood: {
    total_events: number
    active_cooldown_seconds: number
    recent_events: TransportFloodEvent[]
    pools: TransportPoolState[]
  }
  rpc_flood_wait: {
    active: boolean
    remaining_seconds: number
  }
  aimd: TransportAimdState
  download_budget: DownloadBudgetStatus
  pacing: TransportPacingState
  speed: TransportSpeedState
  config: {
    dc_pool_size_cap: number
    pipeline_depth: number
    transport_flood_base_delay: number
    transport_flood_max_delay: number
    download_byte_budget_mb: number
    download_small_bucket: boolean
    download_pacing_ms: number
  }
}

export type LogLevel =
  | 'DEBUG'
  | 'INFO'
  | 'SUCCESS'
  | 'WARNING'
  | 'ERROR'
  | 'CRITICAL'

export interface LogEntry {
  id: number
  ts: string
  level: LogLevel | string
  source: string
  message: string
}

export interface LogsResponse {
  items: LogEntry[]
  latest_id: number
  buffered: number
  max_size: number
  dropped: boolean
}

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
  config: {
    dc_pool_size_cap: number
    pipeline_depth: number
    transport_flood_base_delay: number
    transport_flood_max_delay: number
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

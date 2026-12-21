export type AdMode = 'off' | 'lenient' | 'balanced' | 'strict'
export type AdAction = 'skip' | 'strip'
export type SubscriptionKind = 'download' | 'forward' | 'both'
export type ScheduleType = 'interval' | 'daily' | 'cron'
export type InitialSyncMode = 'new_only' | 'since_date' | 'backfill_n'
export type TagMode = 'any' | 'all'

export interface MediaFilterPolicy {
  presets: string[]
  media_types: string[]
  include_exts: string[]
  exclude_exts: string[]
  min_size_bytes: number | null
  max_size_bytes: number | null
  min_duration_sec: number | null
  max_duration_sec: number | null
  min_width: number | null
  min_height: number | null
  skip_no_extension: boolean
}

export interface AdFilterPolicy {
  mode: AdMode
  action: AdAction
  enabled_packs: string[]
  blacklist_keywords: string[]
  blacklist_regex: string[]
  blocked_sender_ids: string[]
  whitelist_keywords: string[]
  whitelist_domains: string[]
  whitelist_sender_ids: string[]
}

export interface MediaPresetInfo {
  id: string
  label_key: string
  media_types: string[]
  extensions: string[]
}

export interface AdPackInfo {
  id: string
  label_key: string
  default_enabled: boolean
  rule_count: number
}

export interface FilterPresetsResponse {
  media_presets: MediaPresetInfo[]
  ad_packs: AdPackInfo[]
  ad_modes: Array<{ id: AdMode; threshold: number | null }>
  ad_actions: AdAction[]
  dedup_stats: {
    entries: number
    duplicates_prevented: number
  }
}

export interface AdRuleHit {
  rule_id: string
  category: string
  score: number
  evidence: string
}

export interface FilterTestResponse {
  media: {
    allowed: boolean
    reason: string
    media_type: string
    extension: string
    category: string
    size_bytes: number
  }
  ad: {
    matched: boolean
    action: string
    score: number
    threshold: number | null
    whitelisted: boolean
    reasons: AdRuleHit[]
  }
}

export interface ScheduleSpec {
  type: ScheduleType
  interval_minutes?: number
  time_of_day?: string
  expr?: string
  timezone: string
}

export interface CronValidationResponse {
  valid: boolean
  schedule: ScheduleSpec
  next_runs: Array<{ epoch: number; iso: string; timezone: string }>
}

export interface HistoryQueryPayload {
  chat_id: string
  chat_title?: string
  source_topic_id?: number
  kind?: SubscriptionKind
  upload_telegram_chat_id?: string
  target_topic_id?: number
  start_date?: string
  end_date?: string
  timezone?: string
  hashtags?: string[]
  tag_mode?: TagMode
  include_album?: boolean
  media_filter?: Partial<MediaFilterPolicy>
  ad_policy?: Partial<AdFilterPolicy>
  custom_filter?: string
  dedup_enabled?: boolean
  re_download_if_deleted?: boolean
  limit?: number
  max_scan?: number
}

export interface PreviewSample {
  message_id: number
  date: number | null
  file_name: string
  category: string
  extension: string
  size_bytes: number
  verdict: string
  skip_reason: string
  ad_score: number
  ad_reasons: AdRuleHit[]
}

export interface HistoryPreviewResponse {
  scanned_count: number
  matched_count: number
  estimated_bytes: number
  by_category: Record<string, number>
  skipped_type: number
  skipped_ad: number
  skipped_dup: number
  truncated: boolean
  samples: PreviewSample[]
}

export interface SyncJob {
  id: string
  subscription_id: string | null
  job_type: 'history_pull' | 'subscription_tick' | 'listen_forward'
  status: 'queued' | 'running' | 'paused' | 'completed' | 'partial' | 'failed' | 'cancelled'
  chat_id: string
  chat_title: string
  source_topic_id: number
  spec: Record<string, unknown>
  scanned_count: number
  matched_count: number
  queued_count: number
  downloaded_count: number
  forwarded_count: number
  failed_count: number
  skipped_type_count: number
  skipped_ad_count: number
  skipped_dup_count: number
  total_bytes: number
  resume_offset_id?: number
  error: string
  created_at: number
  started_at: number | null
  finished_at: number | null
  updated_at: number
}

export interface JobItem {
  job_id: string
  chat_id: string
  message_id: number
  media_group_id: string
  file_unique_id: string
  status: string
  skip_reason: string
  ad_score: number
  ad_rules: AdRuleHit[]
  file_name: string
  file_path: string
  size_bytes: number
  error: string
  updated_at: number
}

export interface SubscriptionItem {
  id: string
  name: string
  enabled: boolean
  kind: SubscriptionKind
  chat_id: string
  chat_title: string
  source_topic_id: number
  source_topic_title: string
  upload_telegram_chat_id: string
  target_topic_id: number
  has_protected_content: boolean
  hashtags: string[]
  tag_mode: TagMode
  include_album: boolean
  schedule: ScheduleSpec
  filters: {
    media_filter?: MediaFilterPolicy
    custom_filter?: string
    dedup_enabled?: boolean
  }
  ad_policy: AdFilterPolicy
  initial_sync: InitialSyncMode
  initial_lookback: string
  re_download_if_deleted: boolean
  last_seen_message_id: number
  last_seen_ts: number | null
  next_run_at: number | null
  last_run_at: number | null
  last_status: string
  last_error: string
  consecutive_failures: number
  total_downloaded: number
  total_forwarded: number
  total_skipped_ad: number
  total_skipped_dup: number
  created_at: number
  updated_at: number
}

export interface SubscriptionPayload {
  name?: string
  enabled?: boolean
  kind?: SubscriptionKind
  chat_id?: string
  chat_title?: string
  source_topic_id?: number
  source_topic_title?: string
  upload_telegram_chat_id?: string
  target_topic_id?: number
  has_protected_content?: boolean
  hashtags?: string[]
  tag_mode?: TagMode
  include_album?: boolean
  schedule?: ScheduleSpec
  filters?: {
    media_filter?: Partial<MediaFilterPolicy>
    custom_filter?: string
    dedup_enabled?: boolean
  }
  ad_policy?: Partial<AdFilterPolicy>
  initial_sync?: InitialSyncMode
  initial_lookback?: string
  re_download_if_deleted?: boolean
  run_now?: boolean
}

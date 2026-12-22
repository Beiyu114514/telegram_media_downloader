import type { AdFilterPolicy, MediaFilterPolicy } from './sync'

export interface ConfigValues {
  save_path: string
  media_types: string[]
  file_path_prefix: string[]
  file_name_prefix: string[]
  file_name_prefix_split: string
  hide_file_name: boolean
  enable_download_txt: boolean
  date_format: string
  max_download_task: number
  max_concurrent_chats: number
  max_concurrent_transmissions?: number
  download_speed_limit?: number
  dc_pool_size_cap?: number
  pipeline_depth?: number
  transport_flood_base_delay?: number
  transport_flood_max_delay?: number
  download_byte_budget_mb?: number
  download_small_bucket?: boolean
  download_pacing_ms?: number
  filter_advertisement_list: string[]
  replace_advertisement_list: string[]
  ad_filter?: AdFilterPolicy
  default_media_filter?: MediaFilterPolicy
  dedup_enabled?: boolean
  re_download_if_deleted?: boolean
}

export interface SecretState {
  configured: boolean
  masked: string
}

export interface ConfigSecrets {
  api_id: SecretState
  api_hash: SecretState
  bot_token: SecretState
  web_login_secret: SecretState
}

export interface ConfigRuntime {
  version: string
  web_host: string
  web_port: number
  language: string
  upload_drive_enabled: boolean
}

export interface ConfigOptions {
  media_types: string[]
  file_path_prefix: string[]
  file_name_prefix: string[]
}

export interface ConfigResponse {
  values: ConfigValues
  secrets: ConfigSecrets
  runtime: ConfigRuntime
  options: ConfigOptions
}

export interface ConfigUpdateResponse extends ConfigResponse {
  restart_required: boolean
}

export type ChatStatus =
  | 'idle'
  | 'running'
  | 'stopping'
  | 'stopped'
  | 'completed'

export interface ChatItem {
  key: string
  chat_id: string
  last_read_message_id: number
  download_filter: string
  topic_title: string
  upload_telegram_chat_id: string
  total_task: number
  finish_task: number
  retry_count: number
  status: ChatStatus
}

export interface ChatPayload {
  chat_id?: string | number
  last_read_message_id?: number
  download_filter?: string
  topic_title?: string
  upload_telegram_chat_id?: string
  start_now?: boolean
}

export interface ChatsResponse {
  items: ChatItem[]
  client_ready: boolean
}

export interface ChatMutationResponse extends ChatsResponse {
  item: ChatItem
}

export interface ChatCreateResponse extends ChatMutationResponse {
  started: boolean
}

export interface ChatDeleteResponse extends ChatsResponse {
  deleted: string
}

import { computed, reactive, ref } from 'vue'
import * as api from '../api/client'
import { ApiError } from '../api/client'
import { createEventStream, type StreamHandle } from '../api/events'
import { t } from '../i18n'
import type {
  LiveSnapshot,
  Meta,
  Summary,
  Task,
  TaskListResponse,
} from '../types/download'
import { matchesQuery, sortTasks } from '../utils/task'

export type ConnectionState =
  | 'idle'
  | 'connecting'
  | 'connected'
  | 'reconnecting'
  | 'polling'

export interface QueryState {
  tab: 'active' | 'done'
  search: string
  sort: string
  order: 'asc' | 'desc'
  page: number
  pageSize: number
}

export interface DoneState {
  items: Task[]
  total: number
  totalPages: number
  loading: boolean
  error: string
}

export const meta = ref<Meta | null>(null)
export const authChecked = ref(false)
export const authenticated = ref(false)
export const summary = ref<Summary | null>(null)
export const activeTasks = ref<Task[]>([])
export const connection = ref<ConnectionState>('idle')
export const error = ref('')
export const loginError = ref('')
export const signingIn = ref(false)
export const busyControl = ref(false)

export const query = reactive<QueryState>({
  tab: 'active',
  search: '',
  sort: 'updated_at',
  order: 'desc',
  page: 1,
  pageSize: 25,
})

export const done = reactive<DoneState>({
  items: [],
  total: 0,
  totalPages: 1,
  loading: false,
  error: '',
})

let stream: StreamHandle | null = null
let pollTimer: ReturnType<typeof setInterval> | null = null
let lastDoneCount = -1

export const filteredActive = computed(() => {
  const filtered = activeTasks.value.filter((task) =>
    matchesQuery(task, query.search),
  )
  return sortTasks(filtered, query.sort, query.order)
})

function stopPolling(): void {
  if (pollTimer !== null) {
    clearInterval(pollTimer)
    pollTimer = null
  }
}

function startPolling(): void {
  if (pollTimer !== null) return

  const poll = async () => {
    try {
      const [nextSummary, list] = await Promise.all([
        api.getSummary(),
        api.getDownloads({
          tab: 'active',
          page: 1,
          page_size: 200,
          sort: 'updated_at',
          order: 'desc',
        }),
      ])
      summary.value = nextSummary
      activeTasks.value = list.items
      if (connection.value !== 'connected') {
        connection.value = 'polling'
      }
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) return
      // Keep polling; the next tick may recover.
    }
  }

  void poll()
  pollTimer = setInterval(() => void poll(), 2000)
}

function handleSnapshot(snapshot: LiveSnapshot): void {
  summary.value = snapshot.summary
  activeTasks.value = snapshot.tasks
  connection.value = 'connected'

  const signature =
    snapshot.summary.completed_count +
    snapshot.summary.failed_count +
    snapshot.summary.skipped_count
  if (
    lastDoneCount !== -1 &&
    signature !== lastDoneCount &&
    query.tab === 'done'
  ) {
    void loadDone()
  }
  lastDoneCount = signature
}

function startLive(): void {
  stopPolling()
  if (stream) return

  lastDoneCount = -1
  connection.value = 'connecting'
  stream = createEventStream({
    onSnapshot: handleSnapshot,
    onStatus: (status) => {
      if (status === 'connected') {
        connection.value = 'connected'
        stopPolling()
      } else if (status === 'reconnecting') {
        connection.value = 'reconnecting'
        startPolling()
      } else if (status === 'connecting') {
        connection.value = 'connecting'
      }
    },
  })
}

function stopLive(): void {
  stream?.close()
  stream = null
  stopPolling()
  connection.value = 'idle'
}

function resetData(): void {
  summary.value = null
  activeTasks.value = []
  lastDoneCount = -1
  done.items = []
  done.total = 0
  done.totalPages = 1
  done.loading = false
  done.error = ''
  error.value = ''
}

function messageForError(err: unknown, fallbackKey: string): string {
  if (err instanceof ApiError && err.code === 'network_error') {
    return t('login.network')
  }
  return t(fallbackKey)
}

api.setUnauthorizedHandler(() => {
  if (!meta.value?.auth_required) return
  authenticated.value = false
  stopLive()
  resetData()
  authChecked.value = true
})

async function enterApp(): Promise<void> {
  error.value = ''
  startLive()
  try {
    const [nextSummary, list] = await Promise.all([
      api.getSummary(),
      api.getDownloads({
        tab: 'active',
        page: 1,
        page_size: 200,
        sort: 'updated_at',
        order: 'desc',
      }),
    ])
    if (!summary.value) summary.value = nextSummary
    if (!activeTasks.value.length) activeTasks.value = list.items
  } catch {
    // SSE or polling will populate the state shortly.
  }
  if (query.tab === 'done') {
    void loadDone()
  }
}

export async function bootstrap(): Promise<void> {
  error.value = ''
  try {
    const info = await api.getMeta()
    meta.value = info
    authenticated.value = info.auth_required ? info.authenticated : true
    authChecked.value = true
    if (authenticated.value) {
      await enterApp()
    }
  } catch (err) {
    authChecked.value = true
    error.value = messageForError(err, 'error.generic')
  }
}

export async function login(password: string): Promise<boolean> {
  if (signingIn.value) return false
  signingIn.value = true
  loginError.value = ''
  try {
    await api.login(password)
    authenticated.value = true
    await enterApp()
    return true
  } catch (err) {
    if (err instanceof ApiError) {
      if (err.status === 401 || err.status === 400) {
        loginError.value = 'login.wrong'
      } else {
        loginError.value = 'login.network'
      }
    } else {
      loginError.value = 'login.network'
    }
    return false
  } finally {
    signingIn.value = false
  }
}

export async function logout(): Promise<void> {
  try {
    await api.logout()
  } catch {
    // Ignore logout network errors; clear local state anyway.
  }
  authenticated.value = false
  stopLive()
  resetData()
}

function applyControlSummary(nextSummary: Summary): void {
  summary.value = nextSummary
  const paused = nextSummary.state === 'paused'
  activeTasks.value = activeTasks.value.map((task) => {
    if (task.status === 'completed' || task.status === 'failed' || task.status === 'skipped') {
      return task
    }
    if (paused) {
      return { ...task, status: 'paused', speed_bps: 0, eta_seconds: null }
    }
    if (task.status === 'paused') {
      return { ...task, status: 'downloading' }
    }
    return task
  })
}

export async function toggleControl(): Promise<void> {
  if (busyControl.value || !summary.value) return
  busyControl.value = true
  error.value = ''
  try {
    const action = summary.value.state === 'paused' ? 'resume' : 'pause'
    applyControlSummary(await api.control(action))
  } catch (err) {
    if (!(err instanceof ApiError && err.status === 401)) {
      error.value = messageForError(err, 'error.control')
    }
  } finally {
    busyControl.value = false
  }
}

export async function loadDone(resetPage = false): Promise<void> {
  if (resetPage) query.page = 1
  done.loading = true
  done.error = ''
  try {
    const result: TaskListResponse = await api.getDownloads({
      tab: 'done',
      q: query.search.trim(),
      page: query.page,
      page_size: query.pageSize,
      sort: query.sort,
      order: query.order,
    })
    done.items = result.items
    done.total = result.total
    done.totalPages = result.total_pages
    query.page = result.page
  } catch (err) {
    if (!(err instanceof ApiError && err.status === 401)) {
      done.error = messageForError(err, 'error.load')
    }
  } finally {
    done.loading = false
  }
}

export function setTab(tab: 'active' | 'done'): void {
  if (query.tab === tab) return
  query.tab = tab
  query.page = 1
  if (tab === 'done') {
    void loadDone()
  }
}

export async function refresh(): Promise<void> {
  error.value = ''
  if (query.tab === 'done') {
    await loadDone()
    return
  }
  try {
    const [nextSummary, list] = await Promise.all([
      api.getSummary(),
      api.getDownloads({
        tab: 'active',
        page: 1,
        page_size: 200,
        sort: 'updated_at',
        order: 'desc',
      }),
    ])
    summary.value = nextSummary
    activeTasks.value = list.items
  } catch (err) {
    if (!(err instanceof ApiError && err.status === 401)) {
      error.value = messageForError(err, 'error.load')
    }
  }
}

export async function goToPage(page: number): Promise<void> {
  if (page < 1 || page > done.totalPages || page === query.page) return
  query.page = page
  await loadDone()
}

export function dismissError(): void {
  error.value = ''
}

export function useDownloadStore() {
  return {
    meta,
    authChecked,
    authenticated,
    summary,
    activeTasks,
    connection,
    error,
    loginError,
    signingIn,
    busyControl,
    query,
    done,
    filteredActive,
    bootstrap,
    login,
    logout,
    toggleControl,
    loadDone,
    setTab,
    refresh,
    goToPage,
    dismissError,
  }
}

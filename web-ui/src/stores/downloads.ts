import { computed, reactive, ref, shallowRef } from 'vue'
import * as api from '../api/client'
import { ApiError } from '../api/client'
import { createEventStream, type StreamHandle } from '../api/events'
import type {
  LiveSnapshot,
  Meta,
  SpeedSample,
  Summary,
  Task,
  TaskListResponse,
  TaskStatus,
} from '../types/download'
import { matchesQuery, sortTasks } from '../utils/task'
import { resetBotState } from './bot'
import { resetChatsState, setOnChatsChanged } from './chats'
import { resetConfigState } from './config'

export type ConnectionState =
  | 'idle'
  | 'connecting'
  | 'connected'
  | 'reconnecting'
  | 'polling'

export type DownloadTab = 'active' | 'queued' | 'paused' | 'failed' | 'done'

export interface QueryState {
  tab: DownloadTab
  statusFilter: 'all' | TaskStatus
  sourceFilter: string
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
export const activeTasks = shallowRef<Task[]>([])
export const speedSamples = ref<SpeedSample[]>([])
export const selectedTask = ref<Task | null>(null)
export const busyTaskIds = reactive<Record<string, boolean>>({})
export const clearingQueued = ref(false)
export const clearingDone = ref(false)
export const retryingAll = ref(false)
export const connection = ref<ConnectionState>('idle')
export const error = ref('')
export const loginError = ref('')
export const signingIn = ref(false)
export const busyControl = ref(false)

export const query = reactive<QueryState>({
  tab: 'active',
  statusFilter: 'all',
  sourceFilter: '',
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
let pollTimer: ReturnType<typeof setTimeout> | null = null
let pollingActive = false
let lastDoneSignature = ''
let sessionVersion = 0
let doneRequestId = 0
let doneController: AbortController | null = null
let receivedSnapshot = false

export const filteredActive = computed(() => {
  const filtered = activeTasks.value.filter((task) => {
    if (query.statusFilter !== 'all' && task.status !== query.statusFilter) {
      return false
    }
    if (query.sourceFilter && (task.source || 'config') !== query.sourceFilter) {
      return false
    }
    return matchesQuery(task, query.search)
  })
  return sortTasks(filtered, query.sort, query.order)
})

export const activeTotalPages = computed(() =>
  Math.max(1, Math.ceil(filteredActive.value.length / query.pageSize)),
)

export const paginatedActive = computed(() => {
  const safePage = Math.min(Math.max(1, query.page), activeTotalPages.value)
  const start = (safePage - 1) * query.pageSize
  return filteredActive.value.slice(start, start + query.pageSize)
})

function syncSpeedHistory(nextSummary: Summary): void {
  if (Array.isArray(nextSummary.speed_history) && nextSummary.speed_history.length > 0) {
    speedSamples.value = nextSummary.speed_history.slice(-60)
    return
  }
  const nowTs = Math.round((nextSummary.updated_at || Date.now() / 1000) * 10) / 10
  const last = speedSamples.value[speedSamples.value.length - 1]
  if (last && Math.abs(nowTs - last.ts) < 0.7) {
    speedSamples.value = [
      ...speedSamples.value.slice(0, -1),
      { ts: nowTs, bps: Math.max(0, nextSummary.speed_bps) },
    ]
    return
  }
  speedSamples.value = [
    ...speedSamples.value.slice(-59),
    { ts: nowTs, bps: Math.max(0, nextSummary.speed_bps) },
  ]
}

function syncSelectedTask(): void {
  const current = selectedTask.value
  if (!current) return
  const fromActive = activeTasks.value.find((item) => item.id === current.id)
  if (fromActive) {
    selectedTask.value = fromActive
    return
  }
  const fromDone = done.items.find((item) => item.id === current.id)
  if (fromDone) {
    selectedTask.value = fromDone
  }
}

function stopPolling(): void {
  pollingActive = false
  if (pollTimer !== null) {
    clearTimeout(pollTimer)
    pollTimer = null
  }
}

function startPolling(): void {
  if (pollingActive) return
  pollingActive = true
  const currentSession = sessionVersion

  const scheduleNext = () => {
    if (!pollingActive || currentSession !== sessionVersion) return
    pollTimer = setTimeout(() => void tick(), 2000)
  }

  const tick = async () => {
    if (!pollingActive || currentSession !== sessionVersion) return
    try {
      const [nextSummary, list] = await Promise.all([
        api.getSummary(),
        api.getDownloads({
          tab: 'active',
          page: 1,
          page_size: 50,
          sort: 'updated_at',
          order: 'desc',
        }),
      ])
      if (!pollingActive || currentSession !== sessionVersion) return
      summary.value = nextSummary
      activeTasks.value = list.items
      syncSpeedHistory(nextSummary)
      syncSelectedTask()
      if (connection.value !== 'connected') {
        connection.value = 'polling'
      }
      const sig = `${nextSummary.paused_count ?? 0}:${nextSummary.queued_count ?? 0}:${nextSummary.completed_count}:${nextSummary.failed_count}:${nextSummary.skipped_count}`
      if (
        lastDoneSignature &&
        sig !== lastDoneSignature &&
        query.tab !== 'active' &&
        query.tab !== 'queued'
      ) {
        void loadDone()
      }
      lastDoneSignature = sig
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) return
      // Keep polling; the next tick may recover.
    }
    scheduleNext()
  }

  void tick()
}

function handleSnapshot(snapshot: LiveSnapshot): void {
  receivedSnapshot = true
  stopPolling()
  summary.value = snapshot.summary
  activeTasks.value = snapshot.tasks
  syncSpeedHistory(snapshot.summary)
  syncSelectedTask()
  connection.value = 'connected'

  const signature = `${snapshot.summary.paused_count ?? 0}:${snapshot.summary.queued_count ?? 0}:${snapshot.summary.completed_count}:${snapshot.summary.failed_count}:${snapshot.summary.skipped_count}`
  if (
    lastDoneSignature &&
    signature !== lastDoneSignature &&
    query.tab !== 'active' &&
    query.tab !== 'queued'
  ) {
    void loadDone()
  }
  lastDoneSignature = signature
}

function startLive(): void {
  stopPolling()
  if (stream) return

  receivedSnapshot = false
  lastDoneSignature = ''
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

export function stopLive(): void {
  stream?.close()
  stream = null
  stopPolling()
  connection.value = 'idle'
}

function abortDoneRequest(): void {
  if (doneController) {
    doneController.abort()
    doneController = null
  }
}

function resetData(): void {
  abortDoneRequest()
  doneRequestId++
  receivedSnapshot = false
  summary.value = null
  activeTasks.value = []
  speedSamples.value = []
  selectedTask.value = null
  clearingQueued.value = false
  clearingDone.value = false
  for (const key of Object.keys(busyTaskIds)) {
    delete busyTaskIds[key]
  }
  lastDoneSignature = ''
  done.items = []
  done.total = 0
  done.totalPages = 1
  done.loading = false
  done.error = ''
  error.value = ''
  loginError.value = ''
  busyControl.value = false
  query.tab = 'active'
  query.statusFilter = 'all'
  query.sourceFilter = ''
  query.search = ''
  query.sort = 'updated_at'
  query.order = 'desc'
  query.page = 1
  resetBotState()
  resetChatsState()
  resetConfigState()
}

function errorKeyFor(err: unknown, fallbackKey: string): string {
  if (err instanceof ApiError) {
    if (err.code === 'network_error') return 'login.network'
    if (err.status === 403 && err.code === 'auth_required') {
      return 'error.remote_auth_required'
    }
  }
  return fallbackKey
}

api.setUnauthorizedHandler(() => {
  sessionVersion++
  if (meta.value) {
    meta.value = { ...meta.value, auth_required: true, authenticated: false }
  } else {
    meta.value = { version: '—', auth_required: true, authenticated: false }
  }
  authenticated.value = false
  stopLive()
  resetData()
  authChecked.value = true
})

async function enterApp(): Promise<void> {
  const currentSession = sessionVersion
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
    if (currentSession !== sessionVersion) return
    if (!receivedSnapshot) {
      summary.value = nextSummary
      activeTasks.value = list.items
      syncSpeedHistory(nextSummary)
    }
  } catch {
    // SSE or polling will populate the state shortly.
  }
  if (currentSession === sessionVersion && query.tab === 'done') {
    void loadDone()
  }
}

export async function bootstrap(): Promise<void> {
  const currentSession = ++sessionVersion
  error.value = ''
  try {
    const info = await api.getMeta()
    if (currentSession !== sessionVersion) return
    meta.value = info
    authenticated.value = info.auth_required ? info.authenticated : true
    authChecked.value = true
    if (authenticated.value) {
      await enterApp()
    }
  } catch (err) {
    if (currentSession !== sessionVersion) return
    meta.value = null
    authChecked.value = true
    error.value = errorKeyFor(err, 'error.generic')
  }
}

export async function login(password: string): Promise<boolean> {
  if (signingIn.value) return false
  signingIn.value = true
  loginError.value = ''
  try {
    await api.login(password)
    sessionVersion++
    authenticated.value = true
    if (meta.value) {
      meta.value = { ...meta.value, authenticated: true }
    }
    await enterApp()
    return true
  } catch (err) {
    if (err instanceof ApiError) {
      if (err.status === 401 || err.status === 400) {
        loginError.value = 'login.wrong'
      } else if (err.status === 429) {
        loginError.value = 'login.rate_limited'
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
  sessionVersion++
  try {
    await api.logout()
  } catch {
    // Ignore logout network errors; clear local state anyway.
  }
  authenticated.value = false
  if (meta.value) {
    meta.value = { ...meta.value, authenticated: false }
  }
  stopLive()
  resetData()
}

function applyControlSummary(nextSummary: Summary): void {
  summary.value = nextSummary
  const paused = nextSummary.state === 'paused'
  if (paused) {
    activeTasks.value = []
    if (
      selectedTask.value &&
      selectedTask.value.status === 'downloading'
    ) {
      selectedTask.value = {
        ...selectedTask.value,
        status: 'paused',
        speed_bps: 0,
        eta_seconds: null,
        paused_by: 'global',
      }
    }
  }
  if (query.tab !== 'active') {
    void loadDone()
  }
}

export async function toggleControl(): Promise<void> {
  if (busyControl.value || !summary.value) return
  const currentSession = sessionVersion
  busyControl.value = true
  error.value = ''
  try {
    const action = summary.value.state === 'paused' ? 'resume' : 'pause'
    const nextSummary = await api.control(action)
    if (currentSession !== sessionVersion) return
    applyControlSummary(nextSummary)
  } catch (err) {
    if (currentSession !== sessionVersion) return
    if (!(err instanceof ApiError && err.status === 401)) {
      error.value = errorKeyFor(err, 'error.control')
    }
  } finally {
    busyControl.value = false
  }
}

export async function loadDone(resetPage = false): Promise<void> {
  if (resetPage) query.page = 1
  abortDoneRequest()
  const reqId = ++doneRequestId
  const currentSession = sessionVersion
  const controller = new AbortController()
  doneController = controller
  done.loading = true
  done.error = ''
  try {
    const result: TaskListResponse = await api.getDownloads({
      tab: query.tab === 'active' ? 'done' : query.tab,
      q: query.search.trim(),
      status: query.statusFilter !== 'all' ? query.statusFilter : undefined,
      source: query.sourceFilter || undefined,
      page: query.page,
      page_size: query.pageSize,
      sort: query.sort,
      order: query.order,
      signal: controller.signal,
    })
    if (reqId !== doneRequestId || currentSession !== sessionVersion) return
    done.items = result.items
    done.total = result.total
    done.totalPages = result.total_pages
    query.page = result.page
  } catch (err) {
    if (reqId !== doneRequestId || currentSession !== sessionVersion) return
    if (!(err instanceof ApiError && err.status === 401)) {
      done.error = errorKeyFor(err, 'error.load')
    }
  } finally {
    if (reqId === doneRequestId) {
      doneController = null
      done.loading = false
    }
  }
}

export function setTab(tab: DownloadTab): void {
  if (query.tab === tab) return
  query.tab = tab
  query.statusFilter = 'all'
  query.page = 1
  if (tab !== 'active') {
    void loadDone()
  }
}

export async function pauseTask(taskId: string): Promise<boolean> {
  if (busyTaskIds[taskId]) return false
  const currentSession = sessionVersion
  busyTaskIds[taskId] = true
  error.value = ''
  try {
    const nextSummary = await api.pauseDownload(taskId)
    if (currentSession !== sessionVersion) return false
    summary.value = nextSummary
    syncSpeedHistory(nextSummary)
    activeTasks.value = activeTasks.value.filter((item) => item.id !== taskId)
    if (query.tab === 'queued') {
      done.items = done.items.filter((item) => item.id !== taskId)
    }
    if (selectedTask.value?.id === taskId) {
      selectedTask.value = {
        ...selectedTask.value,
        status: 'paused',
        speed_bps: 0,
        eta_seconds: null,
        paused_by: 'task',
      }
    }
    if (query.tab !== 'active') void loadDone()
    return true
  } catch (err) {
    if (currentSession !== sessionVersion) return false
    if (!(err instanceof ApiError && err.status === 401)) {
      error.value = errorKeyFor(err, 'error.control')
    }
    return false
  } finally {
    delete busyTaskIds[taskId]
  }
}

export async function resumeTask(taskId: string, force = false): Promise<boolean> {
  if (busyTaskIds[taskId]) return false
  const currentSession = sessionVersion
  busyTaskIds[taskId] = true
  error.value = ''
  try {
    const nextSummary = await api.resumeDownload(taskId, force)
    if (currentSession !== sessionVersion) return false
    summary.value = nextSummary
    syncSpeedHistory(nextSummary)
    if (query.tab === 'paused') {
      done.items = done.items.filter((item) => item.id !== taskId)
    }
    if (selectedTask.value?.id === taskId) {
      selectedTask.value = { ...selectedTask.value, status: 'downloading', paused_by: '' }
    }
    if (query.tab !== 'active') void loadDone()
    return true
  } catch (err) {
    if (currentSession !== sessionVersion) return false
    if (!(err instanceof ApiError && err.status === 401)) {
      error.value = errorKeyFor(err, 'error.control')
    }
    return false
  } finally {
    delete busyTaskIds[taskId]
  }
}

export async function retryTask(taskId: string, force = false): Promise<boolean> {
  if (busyTaskIds[taskId]) return false
  const currentSession = sessionVersion
  busyTaskIds[taskId] = true
  error.value = ''
  try {
    const nextSummary = await api.retryDownload(taskId, force)
    if (currentSession !== sessionVersion) return false
    summary.value = nextSummary
    syncSpeedHistory(nextSummary)
    if (query.tab !== 'active') void loadDone()
    return true
  } catch (err) {
    if (currentSession !== sessionVersion) return false
    if (!(err instanceof ApiError && err.status === 401)) {
      error.value = errorKeyFor(err, 'error.control')
    }
    return false
  } finally {
    delete busyTaskIds[taskId]
  }
}

export async function retryAllFailed(opts?: {
  source?: string
  media_group_id?: string
  force?: boolean
}): Promise<boolean> {
  if (retryingAll.value) return false
  const currentSession = sessionVersion
  retryingAll.value = true
  error.value = ''
  try {
    const result = await api.retryAllFailedDownloads(opts)
    if (currentSession !== sessionVersion) return false
    summary.value = result.summary
    syncSpeedHistory(result.summary)
    if (query.tab !== 'active') void loadDone()
    return true
  } catch (err) {
    if (currentSession !== sessionVersion) return false
    if (!(err instanceof ApiError && err.status === 401)) {
      error.value = errorKeyFor(err, 'error.control')
    }
    return false
  } finally {
    retryingAll.value = false
  }
}

export async function cancelTask(taskId: string): Promise<boolean> {
  if (busyTaskIds[taskId]) return false
  const currentSession = sessionVersion
  busyTaskIds[taskId] = true
  error.value = ''
  try {
    const nextSummary = await api.cancelDownload(taskId)
    if (currentSession !== sessionVersion) return false
    summary.value = nextSummary
    syncSpeedHistory(nextSummary)
    activeTasks.value = activeTasks.value.filter((item) => item.id !== taskId)
    if (query.tab === 'queued') {
      done.items = done.items.filter((item) => item.id !== taskId)
    }
    if (selectedTask.value?.id === taskId) {
      selectedTask.value = {
        ...selectedTask.value,
        status: 'skipped',
        speed_bps: 0,
        eta_seconds: null,
      }
    }
    if (query.tab !== 'active') {
      void loadDone()
    }
    return true
  } catch (err) {
    if (currentSession !== sessionVersion) return false
    if (!(err instanceof ApiError && err.status === 401)) {
      error.value = errorKeyFor(err, 'error.control')
    }
    return false
  } finally {
    delete busyTaskIds[taskId]
  }
}

export async function clearQueued(): Promise<boolean> {
  if (clearingQueued.value) return false
  const currentSession = sessionVersion
  clearingQueued.value = true
  error.value = ''
  try {
    abortDoneRequest()
    doneRequestId++
    const result = await api.clearQueuedDownloads()
    if (currentSession !== sessionVersion) return false
    summary.value = result.summary
    syncSpeedHistory(result.summary)
    if (query.tab === 'queued') {
      done.items = []
      done.total = 0
      done.totalPages = 1
      query.page = 1
    }
    if (selectedTask.value && selectedTask.value.status === 'pending') {
      selectedTask.value = null
    }
    return true
  } catch (err) {
    if (currentSession !== sessionVersion) return false
    if (!(err instanceof ApiError && err.status === 401)) {
      error.value = errorKeyFor(err, 'error.control')
    }
    return false
  } finally {
    clearingQueued.value = false
  }
}

export async function clearDone(): Promise<boolean> {
  if (clearingDone.value) return false
  const currentSession = sessionVersion
  clearingDone.value = true
  error.value = ''
  abortDoneRequest()
  doneRequestId++
  done.loading = false
  try {
    const result = await api.clearDoneDownloads()
    if (currentSession !== sessionVersion) return false
    summary.value = result.summary
    syncSpeedHistory(result.summary)
    done.items = []
    done.total = 0
    done.totalPages = 1
    query.page = 1
    if (
      selectedTask.value &&
      (selectedTask.value.status === 'completed' ||
        selectedTask.value.status === 'failed' ||
        selectedTask.value.status === 'skipped')
    ) {
      selectedTask.value = null
    }
    return true
  } catch (err) {
    if (currentSession !== sessionVersion) return false
    if (!(err instanceof ApiError && err.status === 401)) {
      error.value = errorKeyFor(err, 'error.control')
    }
    return false
  } finally {
    clearingDone.value = false
  }
}

export function selectTask(task: Task | null): void {
  selectedTask.value = task
}

export async function refresh(): Promise<void> {
  const currentSession = sessionVersion
  error.value = ''
  if (query.tab !== 'active') {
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
    if (currentSession !== sessionVersion) return
    summary.value = nextSummary
    activeTasks.value = list.items
  } catch (err) {
    if (currentSession !== sessionVersion) return
    if (!(err instanceof ApiError && err.status === 401)) {
      error.value = errorKeyFor(err, 'error.load')
    }
  }
}

export async function goToPage(page: number): Promise<void> {
  if (query.tab === 'active') {
    const maxPage = activeTotalPages.value
    if (page < 1 || page > maxPage || page === query.page) return
    query.page = page
    return
  }
  if (page < 1 || page > done.totalPages || page === query.page) return
  query.page = page
  await loadDone()
}

export function dismissError(): void {
  error.value = ''
}

setOnChatsChanged(() => {
  if (!authenticated.value) return
  void refresh()
  if (query.tab !== 'active') {
    const currentSession = sessionVersion
    void api.getSummary().then(
      (nextSummary) => {
        if (currentSession === sessionVersion) {
          summary.value = nextSummary
        }
      },
      () => {},
    )
  }
})

export function useDownloadStore() {
  return {
    meta,
    authChecked,
    authenticated,
    summary,
    activeTasks,
    speedSamples,
    selectedTask,
    busyTaskIds,
    clearingQueued,
    clearingDone,
    retryingAll,
    connection,
    error,
    loginError,
    signingIn,
    busyControl,
    query,
    done,
    filteredActive,
    activeTotalPages,
    paginatedActive,
    bootstrap,
    login,
    logout,
    stopLive,
    toggleControl,
    pauseTask,
    resumeTask,
    retryTask,
    retryAllFailed,
    cancelTask,
    clearQueued,
    clearDone,
    selectTask,
    loadDone,
    setTab,
    refresh,
    goToPage,
    dismissError,
  }
}

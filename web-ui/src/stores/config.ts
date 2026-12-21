import { reactive, ref } from 'vue'
import * as api from '../api/client'
import { ApiError } from '../api/client'
import type { ConfigResponse, ConfigValues } from '../types/config'

export const config = ref<ConfigResponse | null>(null)
export const configDirty = ref(false)
export const configLoading = ref(false)
export const configSaving = ref(false)
export const configError = ref('')
export const configSaved = ref(false)
export const restartRequired = ref(false)
export const configFieldErrors = reactive<Record<string, string>>({})

let savedTimer: ReturnType<typeof setTimeout> | null = null
let loadRequestId = 0

function clearSavedTimer(): void {
  if (savedTimer !== null) {
    clearTimeout(savedTimer)
    savedTimer = null
  }
}

export function clearFieldErrors(): void {
  for (const key of Object.keys(configFieldErrors)) {
    delete configFieldErrors[key]
  }
}

export function clearFieldError(field: string): void {
  delete configFieldErrors[field]
  configError.value = ''
  configSaved.value = false
  clearSavedTimer()
}

function markSaved(): void {
  configSaved.value = true
  clearSavedTimer()
  savedTimer = setTimeout(() => {
    configSaved.value = false
    savedTimer = null
  }, 5000)
}

export async function loadConfig(): Promise<void> {
  const reqId = ++loadRequestId
  configLoading.value = true
  configError.value = ''
  configSaved.value = false
  restartRequired.value = false
  clearSavedTimer()
  clearFieldErrors()
  try {
    const result = await api.getConfig()
    if (reqId !== loadRequestId) return
    config.value = result
  } catch (err) {
    if (reqId !== loadRequestId) return
    if (!(err instanceof ApiError && err.status === 401)) {
      configError.value =
        err instanceof ApiError &&
        err.status === 403 &&
        err.code === 'auth_required'
          ? 'error.remote_auth_required'
          : 'config.load_error'
    }
  } finally {
    if (reqId === loadRequestId) {
      configLoading.value = false
    }
  }
}

export async function saveConfig(
  values: Partial<ConfigValues>,
): Promise<boolean> {
  if (configSaving.value) return false
  // Invalidate any in-flight loadConfig() so stale reads cannot overwrite saved data.
  loadRequestId++
  configLoading.value = false
  configSaving.value = true
  configError.value = ''
  configSaved.value = false
  clearSavedTimer()
  clearFieldErrors()
  try {
    const response = await api.updateConfig(values)
    config.value = {
      values: response.values,
      secrets: response.secrets,
      runtime: response.runtime,
      options: response.options,
    }
    restartRequired.value = response.restart_required
    configDirty.value = false
    markSaved()
    return true
  } catch (err) {
    if (err instanceof ApiError) {
      if (err.fields) {
        Object.assign(configFieldErrors, err.fields)
      }
      if (err.status === 403 && err.code === 'auth_required') {
        configError.value = 'error.remote_auth_required'
      } else if (err.status !== 401) {
        configError.value = 'config.save_error'
      }
    } else {
      configError.value = 'config.save_error'
    }
    return false
  } finally {
    configSaving.value = false
  }
}

export function resetConfigFeedback(): void {
  clearSavedTimer()
  configError.value = ''
  configSaved.value = false
  restartRequired.value = false
  clearFieldErrors()
}

export function resetConfigState(): void {
  loadRequestId++
  clearSavedTimer()
  config.value = null
  configDirty.value = false
  configLoading.value = false
  configSaving.value = false
  configError.value = ''
  configSaved.value = false
  restartRequired.value = false
  clearFieldErrors()
}

export function useConfigStore() {
  return {
    config,
    configDirty,
    configLoading,
    configSaving,
    configError,
    configSaved,
    restartRequired,
    configFieldErrors,
    loadConfig,
    saveConfig,
    clearFieldErrors,
    clearFieldError,
    resetConfigFeedback,
    resetConfigState,
  }
}

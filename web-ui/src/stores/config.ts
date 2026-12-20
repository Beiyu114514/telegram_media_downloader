import { reactive, ref } from 'vue'
import * as api from '../api/client'
import { ApiError } from '../api/client'
import { t } from '../i18n'
import type { ConfigResponse, ConfigValues } from '../types/config'

export const config = ref<ConfigResponse | null>(null)
export const configLoading = ref(false)
export const configSaving = ref(false)
export const configError = ref('')
export const configSaved = ref(false)
export const restartRequired = ref(false)
export const configFieldErrors = reactive<Record<string, string>>({})

let savedTimer: ReturnType<typeof setTimeout> | null = null

export function clearFieldErrors(): void {
  for (const key of Object.keys(configFieldErrors)) {
    delete configFieldErrors[key]
  }
}

export function clearFieldError(field: string): void {
  delete configFieldErrors[field]
  configError.value = ''
  configSaved.value = false
}

function markSaved(): void {
  configSaved.value = true
  if (savedTimer) clearTimeout(savedTimer)
  savedTimer = setTimeout(() => {
    configSaved.value = false
    savedTimer = null
  }, 5000)
}

export async function loadConfig(): Promise<void> {
  configLoading.value = true
  configError.value = ''
  configSaved.value = false
  restartRequired.value = false
  clearFieldErrors()
  try {
    config.value = await api.getConfig()
  } catch (err) {
    if (!(err instanceof ApiError && err.status === 401)) {
      configError.value = t('config.load_error')
    }
  } finally {
    configLoading.value = false
  }
}

export async function saveConfig(
  values: Partial<ConfigValues>,
): Promise<boolean> {
  if (configSaving.value) return false
  configSaving.value = true
  configError.value = ''
  configSaved.value = false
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
    markSaved()
    return true
  } catch (err) {
    if (err instanceof ApiError) {
      if (err.fields) {
        Object.assign(configFieldErrors, err.fields)
      }
      if (err.status !== 401) {
        configError.value = t('config.save_error')
      }
    } else {
      configError.value = t('config.save_error')
    }
    return false
  } finally {
    configSaving.value = false
  }
}

export function resetConfigFeedback(): void {
  configError.value = ''
  configSaved.value = false
  restartRequired.value = false
  clearFieldErrors()
}

export function useConfigStore() {
  return {
    config,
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
  }
}

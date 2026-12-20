import { ref } from 'vue'

export type Theme = 'light' | 'dark'

const STORAGE_KEY = 'tmd-theme'

export const theme = ref<Theme>('light')

function applyTheme(value: Theme): void {
  if (typeof document !== 'undefined') {
    document.documentElement.dataset.theme = value
    document.documentElement.classList.toggle('dark', value === 'dark')
  }
}

export function initTheme(): void {
  let initial: Theme = 'light'
  try {
    const saved = localStorage.getItem(STORAGE_KEY)
    if (saved === 'light' || saved === 'dark') {
      initial = saved
    } else if (window.matchMedia('(prefers-color-scheme: dark)').matches) {
      initial = 'dark'
    }
  } catch {
    // Ignore storage failures.
  }
  theme.value = initial
  applyTheme(initial)
}

export function toggleTheme(): void {
  theme.value = theme.value === 'light' ? 'dark' : 'light'
  applyTheme(theme.value)
  try {
    localStorage.setItem(STORAGE_KEY, theme.value)
  } catch {
    // Ignore storage failures.
  }
}

export function useUiStore() {
  return { theme, toggleTheme }
}

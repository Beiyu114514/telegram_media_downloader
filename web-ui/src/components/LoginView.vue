<script setup lang="ts">
import { nextTick, onMounted, ref } from 'vue'
import {
  Download,
  Languages,
  LoaderCircle,
  Lock,
  Moon,
  Sun,
  TriangleExclamationPoint,
} from '@lucide/vue'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import {
  Card,
  CardContent,
  CardDescription,
  CardFooter,
  CardHeader,
  CardTitle,
} from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { locale, t, toggleLocale } from '../i18n'
import { useDownloadStore } from '../stores/downloads'
import { useUiStore } from '../stores/ui'

const { meta, signingIn, loginError, login } = useDownloadStore()
const { theme, toggleTheme } = useUiStore()

const password = ref('')

function focusPassword(): void {
  if (typeof document === 'undefined') return
  const input = document.getElementById('login-password')
  if (input instanceof HTMLInputElement) input.focus()
}

async function submit(): Promise<void> {
  if (signingIn.value) return
  if (!password.value) {
    loginError.value = 'login.no_password'
    await nextTick()
    focusPassword()
    return
  }
  const ok = await login(password.value)
  if (!ok) {
    password.value = ''
    await nextTick()
    focusPassword()
  }
}

onMounted(() => {
  focusPassword()
})
</script>

<template>
  <div class="relative flex min-h-screen items-center justify-center bg-background px-4 py-8">
    <div class="absolute right-4 top-4 flex items-center gap-2">
      <Button
        variant="outline"
        size="icon"
        type="button"
        :title="t('header.theme')"
        :aria-label="t('header.theme')"
        @click="toggleTheme"
      >
        <Moon v-if="theme === 'light'" class="size-4" />
        <Sun v-else class="size-4" />
      </Button>
      <Button
        variant="outline"
        size="icon"
        class="w-auto gap-1 px-2"
        type="button"
        :title="t('header.language')"
        :aria-label="t('header.language')"
        @click="toggleLocale"
      >
        <Languages class="size-4" />
        <span class="text-xs font-medium">{{ locale === 'zh' ? '中' : 'EN' }}</span>
      </Button>
    </div>

    <Card class="w-full max-w-sm">
      <CardHeader class="justify-items-center gap-1.5 text-center">
        <div class="mb-2 flex size-11 items-center justify-center rounded-lg bg-primary text-primary-foreground">
          <Download class="size-5" />
        </div>
        <CardTitle class="text-xl font-semibold tracking-tight">
          Telegram Media Downloader
        </CardTitle>
        <CardDescription>{{ t('login.subtitle') }}</CardDescription>
      </CardHeader>

      <CardContent>
        <form class="flex flex-col gap-4" @submit.prevent="submit">
          <div class="grid gap-2">
            <Label for="login-password">{{ t('login.label') }}</Label>
            <div class="relative">
              <Lock class="pointer-events-none absolute left-3 top-1/2 size-4 -translate-y-1/2 text-muted-foreground" />
              <Input
                id="login-password"
                v-model="password"
                type="password"
                name="password"
                autocomplete="current-password"
                class="pl-9"
                :placeholder="t('login.placeholder')"
                :disabled="signingIn"
                :aria-invalid="Boolean(loginError) || undefined"
                :aria-describedby="loginError ? 'login-error' : undefined"
              />
            </div>
          </div>

          <Alert v-if="loginError" id="login-error" variant="destructive" class="py-2">
            <TriangleExclamationPoint class="size-4" />
            <AlertDescription class="text-sm">{{ t(loginError) }}</AlertDescription>
          </Alert>

          <Button type="submit" class="w-full" :disabled="signingIn || !password">
            <LoaderCircle v-if="signingIn" class="size-4 animate-spin" />
            {{ signingIn ? t('login.submitting') : t('login.submit') }}
          </Button>
        </form>
      </CardContent>

      <CardFooter class="flex-col gap-2 border-t pt-4 text-center text-xs text-muted-foreground">
        <p>{{ t('login.hint') }}</p>
        <div>{{ t('footer') }} · v{{ meta?.version ?? '—' }}</div>
      </CardFooter>
    </Card>
  </div>
</template>

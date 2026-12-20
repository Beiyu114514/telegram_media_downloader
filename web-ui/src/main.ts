import { createApp } from 'vue'
import App from './App.vue'
import { initTheme } from './stores/ui'
import './styles/shadcn.css'

initTheme()
createApp(App).mount('#app')

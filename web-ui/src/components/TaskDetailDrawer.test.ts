import { mount } from '@vue/test-utils'
import { afterEach, describe, expect, it } from 'vitest'
import { defineComponent, KeepAlive, ref } from 'vue'
import { useDownloadStore } from '../stores/downloads'
import type { Task } from '../types/download'
import SlideDrawer from './SlideDrawer.vue'
import TaskDetailDrawer from './TaskDetailDrawer.vue'

describe('TaskDetailDrawer & SlideDrawer fixes', () => {
  afterEach(() => {
    useDownloadStore().selectTask(null)
    document.body.style.overflow = ''
  })

  it('renders backend ad_notice rules with rule_id, score, and evidence', () => {
    const task: Task = {
      id: '100:5',
      chat_id: '100',
      message_id: 5,
      file_name: 'promo.mp4',
      save_path: '/downloads/promo.mp4',
      total_bytes: 4096,
      downloaded_bytes: 4096,
      progress: 100,
      speed_bps: 0,
      eta_seconds: null,
      status: 'completed',
      ad_notice: {
        score: 5,
        rules: [
          {
            rule_id: 'tg_invite_link',
            category: 'tg_promo',
            score: 3,
            evidence: 'https://t.me/+SecretInvite',
          },
        ],
      },
      started_at: 100,
      updated_at: 200,
    }

    useDownloadStore().selectTask(task)
    const wrapper = mount(TaskDetailDrawer)
    expect(wrapper.text()).toContain('tg_invite_link')
    expect(wrapper.text()).toContain('(+3)')
    expect(wrapper.text()).toContain('https://t.me/+SecretInvite')
    wrapper.unmount()
  })

  it('releases body scroll lock when deactivated inside KeepAlive', async () => {
    const ChildA = defineComponent({
      components: { SlideDrawer },
      template: '<SlideDrawer :open="true" title="Test Drawer"><p>Body</p></SlideDrawer>',
    })
    const ChildB = defineComponent({
      template: '<div>Other View</div>',
    })
    const current = ref<'A' | 'B'>('A')
    const Host = defineComponent({
      components: { KeepAlive, ChildA, ChildB },
      setup() {
        return { current }
      },
      template: '<KeepAlive><component :is="current === \'A\' ? \'ChildA\' : \'ChildB\'" /></KeepAlive>',
    })

    const wrapper = mount(Host)
    expect(document.body.style.overflow).toBe('hidden')

    current.value = 'B'
    await wrapper.vm.$nextTick()
    expect(document.body.style.overflow).toBe('')

    wrapper.unmount()
  })
})

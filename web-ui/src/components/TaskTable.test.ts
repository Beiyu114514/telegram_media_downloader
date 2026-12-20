import { mount } from '@vue/test-utils'
import { describe, expect, it } from 'vitest'
import type { Task } from '../types/download'
import TaskTable from './TaskTable.vue'

const task: Task = {
  id: '100:1',
  chat_id: '100',
  message_id: 1,
  file_name: '<img src=x onerror=alert(1)>.mp4',
  save_path: '/downloads/<img src=x onerror=alert(1)>.mp4',
  total_bytes: 2048,
  downloaded_bytes: 1024,
  progress: 50,
  speed_bps: 512,
  eta_seconds: 30,
  status: 'downloading',
  started_at: 100,
  updated_at: 200,
}

describe('TaskTable', () => {
  it('renders task data as text without interpreting markup', () => {
    const wrapper = mount(TaskTable, { props: { tasks: [task] } })
    expect(wrapper.find('tbody tr').exists()).toBe(true)
    expect(wrapper.find('tbody img').exists()).toBe(false)
    expect(wrapper.text()).toContain(task.file_name)
    expect(wrapper.text()).toContain('100 : 1')
    expect(wrapper.text()).toContain('1 KB / 2 KB')
    expect(wrapper.find('[role="progressbar"]').attributes('aria-valuenow')).toBe('50')
  })

  it('renders an empty tbody when there are no tasks', () => {
    const wrapper = mount(TaskTable, { props: { tasks: [] } })
    expect(wrapper.findAll('tbody tr')).toHaveLength(0)
  })
})

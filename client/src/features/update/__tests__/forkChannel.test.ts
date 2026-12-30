import { expect, it, vi } from 'vitest'

const mocks = vi.hoisted(() => ({ check: vi.fn(), setSetting: vi.fn().mockResolvedValue(undefined) }))
const pending = { version: '9.9.9', filePath: 'C:/Temp/SayIt-9.9.9.exe', sha512: 'official' }

vi.mock('@tauri-apps/api/event', () => ({ listen: vi.fn().mockResolvedValue(() => {}) }))
vi.mock('@/services/recorder', () => ({ getState: () => 'idle' }))
vi.mock('@/services/debugLog', () => ({ addRuntimeEvent: vi.fn() }))
vi.mock('@/services/store', () => ({
  getSetting: vi.fn(async (key: string, fallback: unknown) => key === 'pendingUpdate' ? pending : fallback),
  setSetting: mocks.setSetting,
}))
vi.mock('@/services/bridge', () => ({ verifyUpdatePackage: vi.fn().mockResolvedValue(true) }))
vi.mock('@/services/runtimeConfig', () => ({
  getUpdateBaseUrl: () => 'https://updates.test',
  getOfficialUpdateBaseUrl: () => 'https://updates.test',
  isOfficialUpdateChannel: () => true,
}))
vi.mock('../updateChecker', () => ({ checkVersionUpdate: mocks.check, compareVersions: () => 1 }))

// 官方包一旦装上就会覆盖定制版：既不能去查，也不能留着官方版下载过的包等退出时安装
it('never checks the official channel and drops an official package left behind', async () => {
  const update = await import('../autoUpdate')
  await update.startUpdateService()
  await update.checkForUpdateNow()

  expect(mocks.check).not.toHaveBeenCalled()
  expect(mocks.setSetting).toHaveBeenCalledWith('pendingUpdate', null)
  expect(update.hasPendingUpdate()).toBe(false)
})

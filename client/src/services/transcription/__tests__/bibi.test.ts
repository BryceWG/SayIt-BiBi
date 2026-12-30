import { beforeEach, describe, expect, it, vi } from 'vitest'
import type { ActiveAppContext } from '@/types/appContext'

const mocks = vi.hoisted(() => ({
  invoke: vi.fn(),
  transcribe: vi.fn(),
  settings: {} as Record<string, unknown>,
}))

vi.mock('@tauri-apps/api/core', () => ({ invoke: (...args: unknown[]) => mocks.invoke(...args) }))
vi.mock('@tauri-apps/api/event', () => ({ listen: vi.fn().mockResolvedValue(() => { }) }))
vi.mock('../../store', () => ({
  getSetting: async (key: string, fallback: unknown) => (key in mocks.settings ? mocks.settings[key] : fallback),
}))
vi.mock('../../debugLog', () => ({
  addRuntimeEvent: vi.fn(),
  AI_LOG_SOURCE: 'ai',
  AI_EVENT_REQUEST: 'request',
  AI_EVENT_OUTCOME: 'outcome',
}))
vi.mock('../../bridge', () => ({
  cloudTranscribeRaw: (...args: unknown[]) => mocks.transcribe(...args),
  notifyAsrCapabilityMaybeChanged: () => { },
}))
vi.mock('../clientAiPolish', () => ({
  polishWithClientAi: async ({ asrText }: { asrText: string }) => ({ llmText: asrText, llmMs: 0 }),
}))

import { buildBibiRequest, takeBibiTextContext, usesBibiStreaming } from '../bibi'
import { CloudAPIProvider } from '../CloudAPIProvider'

const app = (): ActiveAppContext => ({
  bundleId: 'com.tencent.xinWeChat',
  processName: 'WeChat',
  textContext: { source: 'ax', textBefore: '前文', selectedText: '', textAfter: '后文', selectionTruncated: false },
})

beforeEach(() => {
  mocks.invoke.mockReset().mockResolvedValue(undefined)
  mocks.transcribe.mockReset().mockResolvedValue({ text: '批量结果', elapsed_ms: 10 })
  mocks.settings = {
    'cloudAsr.provider': 'bibi_ws',
    'cloudAsr.apiKey': '',
    'cloudAsr.baseUrl': 'http://192.168.1.5:16482',
  }
})

describe('what the phone is told', () => {
  it('dictation follows the phone settings and carries the cursor context', () => {
    const target = app()
    const text = takeBibiTextContext(target, true)
    expect(buildBibiRequest('dictate', target, text)).toEqual({
      postProcess: 'server_default',
      context: {
        app: { id: 'com.tencent.xinWeChat', name: 'WeChat' },
        text: { before: '前文', after: '后文', selected: '' },
      },
    })
  })

  it('ask and translate want the raw transcript and send no context', () => {
    for (const intent of ['ask', 'translate']) {
      expect(buildBibiRequest(intent, app(), null)).toEqual({ postProcess: 'none' })
    }
  })

  it('text read only for the phone does not reach the SayIt prompts', () => {
    const target = app()
    expect(takeBibiTextContext(target, false)?.textBefore).toBe('前文')
    expect(target.textContext).toBeUndefined()
  })

  it('applies to the WebSocket API in cloud mode only', async () => {
    expect(await usesBibiStreaming('cloud_api')).toBe(true)
    expect(await usesBibiStreaming('local')).toBe(false)
    mocks.settings['cloudAsr.provider'] = 'bibi_transcribe'
    expect(await usesBibiStreaming('cloud_api')).toBe(false)
  })
})

describe('streaming to the phone', () => {
  async function start() {
    const onFinal = vi.fn()
    const onError = vi.fn()
    const provider = new CloudAPIProvider()
    await provider.connect({ onFinal, onError })
    provider.start({ runId: 1, bibi: { postProcess: 'server_default' } })
    provider.sendAudio(new ArrayBuffer(32000))
    await vi.waitFor(() => expect(mocks.invoke).toHaveBeenCalledWith('bibi_ws_open', expect.anything()))
    return { provider, onFinal, onError }
  }

  it('streams with live captions off and passes the address and options', async () => {
    mocks.invoke.mockImplementation(async (command: string) => command === 'bibi_ws_finish' ? '流式结果' : undefined)
    const { provider, onFinal } = await start()
    provider.stop()
    await vi.waitFor(() => expect(onFinal).toHaveBeenCalled())

    const [, args] = mocks.invoke.mock.calls.find(([command]) => command === 'bibi_ws_open')!
    expect(args).toMatchObject({
      realtime: false,
      config: { extra: { baseUrl: 'http://192.168.1.5:16482', postProcess: 'server_default' } },
    })
    expect(onFinal.mock.calls[0][0]).toMatchObject({ asrText: '流式结果' })
    expect(mocks.transcribe).not.toHaveBeenCalled()
  })

  // 手机同一时间只跑一个会话：还在建连时就补传，两边会互相顶成 409
  it('waits for a connection still being set up before deciding to upload', async () => {
    let fail: (error: Error) => void = () => { }
    mocks.invoke.mockImplementation((command: string) => command === 'bibi_ws_open'
      ? new Promise((_, reject) => { fail = reject })
      : Promise.resolve(undefined))
    const { provider, onFinal } = await start()
    provider.stop()
    await new Promise((resolve) => setTimeout(resolve, 20))
    expect(mocks.transcribe).not.toHaveBeenCalled()

    fail(new Error('refused'))
    await vi.waitFor(() => expect(onFinal).toHaveBeenCalled())
    expect(mocks.transcribe).toHaveBeenCalledTimes(1)
    expect(mocks.transcribe.mock.calls[0][1]).toMatchObject({
      asr_config: { provider: 'bibi_ws', extra: { baseUrl: 'http://192.168.1.5:16482' } },
    })
  })
})

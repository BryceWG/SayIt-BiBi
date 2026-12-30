// 说点啥（BiBi-Keyboard）远程识别：每次录音要额外告诉手机的事。
//
// 协议实现在 Rust 的 providers/asr_bibi.rs，这里只决定发什么。和 SayIt 自己的
// 「上下文感知」「AI 整理」开关无关：口述的润色由手机端的设置决定。

import type { ActiveAppContext, TextContext } from '@/types/appContext'
import { usableTextContext } from '../contextAware'
import { getSetting } from '../store'
import type { WorkMode } from './types'

export interface BibiRequest {
  /** server_default = 按手机端的设置决定要不要润色；none = 只要识别原文 */
  postProcess: 'server_default' | 'none'
  context?: {
    app?: { id: string; name: string }
    text?: { before: string; after: string; selected: string }
  }
}

/** 本次录音是不是走说点啥的 WebSocket 接口。批量接口收不了润色选项和上下文，不算。 */
export async function usesBibiStreaming(mode: WorkMode): Promise<boolean> {
  if (mode !== 'cloud_api') return false
  return (await getSetting('cloudAsr.provider', '').catch(() => '')) === 'bibi_ws'
}

/**
 * 取出给手机用的光标上下文。
 *
 * `keepForSayIt` 为假表示 SayIt 自己没要正文，这次只是替手机读的：取完就从 appContext 里去掉，
 * 不然它会被当成用户开了上下文感知，走进 SayIt 的提示词和选区编辑。
 */
export function takeBibiTextContext(app: ActiveAppContext | null, keepForSayIt: boolean): TextContext | null {
  const text = usableTextContext(app?.textContext)
  if (app && !keepForSayIt) {
    delete app.textContext
    delete app.textContextDiag
  }
  return text
}

/** 随便问要的是原话，翻译由 SayIt 自己做，所以这两种都不让手机润色，也不带上下文。 */
export function buildBibiRequest(
  intent: string,
  app: ActiveAppContext | null,
  text: TextContext | null,
): BibiRequest {
  if (intent !== 'dictate') return { postProcess: 'none' }
  const id = app?.bundleId || app?.processName || ''
  return {
    postProcess: 'server_default',
    context: {
      ...(id && { app: { id, name: app?.processName || id } }),
      ...(text && { text: { before: text.textBefore, after: text.textAfter, selected: text.selectedText } }),
    },
  }
}

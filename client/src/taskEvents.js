import { apiRequest } from './api.js'
import { isTerminalStatus } from './taskEventsPolicy.js'

/**
 * 后台任务的 SSE 连接池。
 * onActiveChange 让界面（例如资料库卡片）能感知“哪些视频正在跑任务”，
 * 用户关掉侧边栏之后仍然看得到任务在进行。
 */
export function createTaskStreams({
  onActiveChange = () => {},
  request = apiRequest,
  baseDelayMs = 1_000,
  maxDelayMs = 15_000
} = {}) {
  const streams = new Map()
  const keyOf = (id, type, scope = '') => `${type}:${id}:${scope}`
  const publish = () => onActiveChange([...streams.values()]
    .map(({ id, type, scope }) => ({ id, type, scope })))

  const stop = (id, type, scope = '') => {
    const key = keyOf(id, type, scope)
    const entry = streams.get(key)
    if (!entry) return
    entry.controller.abort()
    streams.delete(key)
    publish()
  }

  const stopAll = () => {
    if (!streams.size) return
    for (const { controller } of streams.values()) controller.abort()
    streams.clear()
    publish()
  }

  const stopMedia = id => {
    let changed = false
    for (const [key, entry] of streams.entries()) {
      if (String(entry.id) !== String(id)) continue
      entry.controller.abort()
      streams.delete(key)
      changed = true
    }
    if (changed) publish()
  }

  const start = (id, type, scope, path, onEvent, onError) => {
    stop(id, type, scope)
    const key = keyOf(id, type, scope)
    const controller = new AbortController()
    const entry = { controller, id, type, scope, onEvent, onError }
    streams.set(key, entry)
    publish()
    let reconnectAttempt = 0
    const isCurrentStream = () => !controller.signal.aborted && streams.get(key)?.controller === controller

    const release = () => {
      if (streams.get(key)?.controller !== controller) return
      streams.delete(key)
      publish()
    }

    const stopThis = () => {
      if (streams.get(key)?.controller !== controller) return
      controller.abort()
      streams.delete(key)
      publish()
    }

    const run = async () => {
      while (isCurrentStream()) {
        try {
          const response = await request(path, {
            headers: { Accept: 'text/event-stream' },
            signal: controller.signal
          })
          if (!isCurrentStream()) return
          if (!response.ok) {
            const error = new Error(
              (await response.text()) || `事件流连接失败（HTTP ${response.status}）`)
            error.status = response.status
            if (isTerminalStatus(response.status)) {
              release()
              entry.onError?.(error, reconnectAttempt + 1, true)
              return
            }
            throw error
          }
          if (!response.body) throw new Error('服务端未返回事件流')
          const terminal = await consumeStream(response.body, async event => {
            if (!isCurrentStream()) return false
            reconnectAttempt = 0
            return await entry.onEvent(event)
          }, controller.signal)
          if (terminal || !isCurrentStream()) {
            release()
            return
          }
          // 非终态且未被主动中止的干净 EOF 同样视为连接断开，需通知一次进入重连退避。
          entry.onError?.(new Error('事件流连接已断开，正在重连'), reconnectAttempt + 1, false)
        } catch (error) {
          if (!isCurrentStream()) return
          entry.onError?.(error, reconnectAttempt + 1, false)
        }
        const delay = Math.min(maxDelayMs, baseDelayMs * 2 ** reconnectAttempt++)
        await waitForRetry(delay, controller.signal)
      }
    }

    run().catch(error => {
      if (!isCurrentStream()) return
      release()
      entry.onError?.(error, reconnectAttempt + 1, true)
    })

    return { controller, stop: stopThis }
  }

  /** 重新绑定同键运行中连接的新回调（例如关闭侧边栏后再重开同一任务），避免旧回调失效卡死。 */
  const reattach = (id, type, scope, onEvent, onError) => {
    const key = keyOf(id, type, scope)
    const entry = streams.get(key)
    if (!entry || entry.controller.signal.aborted) return null
    entry.onEvent = onEvent
    entry.onError = onError
    const controller = entry.controller
    return {
      controller,
      stop: () => {
        if (streams.get(key)?.controller !== controller) return
        controller.abort()
        streams.delete(key)
        publish()
      }
    }
  }

  return {
    has: (id, type, scope = '') => streams.has(keyOf(id, type, scope)),
    hasMedia: id => [...streams.values()].some(entry => String(entry.id) === String(id)),
    start,
    reattach,
    stop,
    stopMedia,
    stopAll
  }
}

function waitForRetry(delay, signal) {
  if (signal.aborted) return Promise.resolve()
  return new Promise(resolve => {
    const timer = setTimeout(finish, delay)
    signal.addEventListener('abort', finish, { once: true })

    function finish() {
      clearTimeout(timer)
      signal.removeEventListener('abort', finish)
      resolve()
    }
  })
}

async function consumeStream(body, onEvent, signal) {
  const reader = body.getReader()
  const decoder = new TextDecoder()
  let buffer = ''
  const emitFrame = async frame => {
    if (!frame) return false
    const data = frame.split(/\r?\n/)
      .filter(line => line.startsWith('data:'))
      .map(line => line.slice(5).trimStart())
      .join('\n')
    if (!data) return false
    const event = JSON.parse(data)
    const accepted = await onEvent(event)
    // 若工作台因低 seq / 过期消息拒绝该帧（返回 false），不得错误关闭底层 SSE 传输。
    if (accepted === false) return false
    return event.state === 'COMPLETED' || event.state === 'FAILED'
  }
  try {
    while (!signal.aborted) {
      const { value, done } = await reader.read()
      buffer += decoder.decode(value || new Uint8Array(), { stream: !done })
      const frames = buffer.split(/\r?\n\r?\n/)
      buffer = frames.pop() || ''
      for (const frame of frames) {
        if (await emitFrame(frame)) return true
      }
      if (done) {
        // 即使末尾帧缺少尾随空行也要完整解析，防止丢失终态帧。
        if (buffer.trim()) {
          if (await emitFrame(buffer)) return true
        }
        return false
      }
    }
    return false
  } finally {
    reader.releaseLock()
  }
}

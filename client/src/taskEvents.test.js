import test from 'node:test'
import assert from 'node:assert/strict'
import { isTerminalStatus } from './taskEventsPolicy.js'
import { createTaskStreams } from './taskEvents.js'

function sseBody(chunks) {
  const encoder = new TextEncoder()
  return new ReadableStream({
    start(controller) {
      for (const chunk of chunks) controller.enqueue(encoder.encode(chunk))
      controller.close()
    }
  })
}

test('SSE only retries recoverable HTTP statuses', () => {
  assert.equal(isTerminalStatus(400), true)
  assert.equal(isTerminalStatus(404), true)
  assert.equal(isTerminalStatus(408), false)
  assert.equal(isTerminalStatus(429), false)
  assert.equal(isTerminalStatus(500), false)
})

test('eofAbortAndTerminal handles trailing frame, clean EOF reconnect, abort, and terminal HTTP', async () => {
  // 1) 无尾随空行的最终帧依然完整解析并在 COMPLETED 时释放流。
  let calls = 0
  const events1 = []
  const errors1 = []
  const streams1 = createTaskStreams({
    baseDelayMs: 5,
    maxDelayMs: 20,
    request: async () => {
      calls += 1
      if (calls === 1) {
        // 首次连接收到 PROCESSING 后发生非终态干净 EOF -> 必须通知一次 onError(terminal=false) 并重连。
        return new Response(sseBody([
          'event:task-status\ndata:{"state":"PROCESSING","stage":"EXECUTOR_COMPLETED","seq":2}\n\n'
        ]), { status: 200 })
      }
      // 重连后返回无尾随 \n\n 的终态帧 -> 必须正确解析并结束，不再触发 onError。
      return new Response(sseBody([
        'event:task-status\ndata:{"state":"COMPLETED","result":"# ok","stage":"COMPLETED","seq":3}'
      ]), { status: 200 })
    }
  })

  await new Promise(resolve => {
    streams1.start(1, 'ai', 's1', '/analysis/analysis-events?id=1', ev => {
      events1.push(ev)
      if (ev.state === 'COMPLETED') setTimeout(resolve, 15)
    }, (err, attempt, terminal) => {
      errors1.push({ message: err.message, attempt, terminal })
    })
  })
  assert.equal(calls, 2)
  assert.equal(events1.length, 2)
  assert.equal(events1[0].stage, 'EXECUTOR_COMPLETED')
  assert.equal(events1[1].state, 'COMPLETED')
  assert.equal(errors1.length, 1)
  assert.equal(errors1[0].terminal, false)
  assert.equal(streams1.has(1, 'ai', 's1'), false)

  // 2) 主动 stop(abort) 不触发 onError。
  const errors2 = []
  const streams2 = createTaskStreams({
    baseDelayMs: 50,
    request: (_path, { signal }) => new Promise((_resolve, reject) => {
      signal.addEventListener('abort', () => reject(new DOMException('Aborted', 'AbortError')))
    })
  })
  streams2.start(2, 'ai', 's2', '/analysis/analysis-events?id=2', () => {}, err => errors2.push(err))
  streams2.stop(2, 'ai', 's2')
  await new Promise(r => setTimeout(r, 20))
  assert.equal(errors2.length, 0)
  assert.equal(streams2.has(2, 'ai', 's2'), false)

  // 3) 404 终态错误立即停止重试并上报 terminal=true。
  let terminalCalls = 0
  let terminalFlag = null
  const streams3 = createTaskStreams({
    baseDelayMs: 5,
    request: async () => {
      terminalCalls += 1
      return new Response('not found', { status: 404 })
    }
  })
  await new Promise(resolve => {
    streams3.start(3, 'ai', 's3', '/analysis/analysis-events?id=3', () => {}, (_err, _attempt, terminal) => {
      terminalFlag = terminal
      resolve()
    })
  })
  await new Promise(r => setTimeout(r, 20))
  assert.equal(terminalCalls, 1)
  assert.equal(terminalFlag, true)
  assert.equal(streams3.has(3, 'ai', 's3'), false)
})

test('rejected lower-seq terminal does not close SSE transport and controller stop is isolated', async () => {
  const seen = []
  let resolveDone
  const donePromise = new Promise(resolve => { resolveDone = resolve })
  const streams = createTaskStreams({
    baseDelayMs: 5,
    maxDelayMs: 20,
    request: async () => new Response(sseBody([
      'event:task-status\ndata:{"state":"FAILED","message":"stale","seq":1}\n\n',
      'event:task-status\ndata:{"state":"COMPLETED","result":"fresh","seq":5}\n\n'
    ]), { status: 200 })
  })

  const handleA = streams.start(9, 'ai', 'scope-9', '/analysis/analysis-events?id=9', ev => {
    seen.push(ev.seq)
    if (ev.seq < 3) return false
    if (ev.state === 'COMPLETED') setTimeout(resolveDone, 15)
    return true
  })

  await donePromise
  assert.deepEqual(seen, [1, 5])
  assert.equal(streams.has(9, 'ai', 'scope-9'), false)

  // 同键新流启动后，旧流 handleA.stop() 不得中止新流 handleB。
  const streams2 = createTaskStreams({
    baseDelayMs: 50,
    request: (_path, { signal }) => new Promise((_resolve, reject) => {
      signal.addEventListener('abort', () => reject(new DOMException('Aborted', 'AbortError')))
    })
  })
  const first = streams2.start(10, 'ai', 'k10', '/events', () => true)
  const second = streams2.start(10, 'ai', 'k10', '/events', () => true)
  first.stop()
  assert.equal(streams2.has(10, 'ai', 'k10'), true)
  assert.equal(second.controller.signal.aborted, false)
  second.stop()
  assert.equal(streams2.has(10, 'ai', 'k10'), false)
})

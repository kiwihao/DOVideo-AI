import assert from 'node:assert/strict'
import test from 'node:test'
import { useAnalysisWorkspace } from './useAnalysisWorkspace.js'

test('an older video cannot replace the active evaluation while its JSON is parsing', async t => {
  const parsing = Promise.withResolvers()
  const pendingEvaluation = Promise.withResolvers()
  const evaluation = { criticPassed: false, taskCompleted: true }
  const response = (fields = {}) => ({
    ok: true,
    headers: new Headers(),
    ...fields
  })

  t.mock.method(globalThis, 'fetch', async path => {
    const url = new URL(path, 'http://test')
    const id = url.searchParams.get('id')
    if (url.pathname === '/media/playback') return response({ text: async () => '/preview' })
    if (url.pathname === '/analysis/analysis-status') {
      return response({ json: async () => ({ state: 'COMPLETED', result: `报告 ${id}` }) })
    }
    if (url.pathname === '/analysis/agent-plan' || url.pathname === '/analysis/agent-trace') {
      return response({ ok: false })
    }
    assert.equal(url.pathname, '/analysis/agent-evaluation')
    return response({
      json: () => {
        if (id !== '1') return Promise.resolve(evaluation)
        parsing.resolve()
        return pendingEvaluation.promise
      }
    })
  })

  const previousStorage = globalThis.localStorage
  globalThis.localStorage = { getItem: () => null }
  t.after(() => {
    if (previousStorage === undefined) delete globalThis.localStorage
    else globalThis.localStorage = previousStorage
  })

  const workspace = useAnalysisWorkspace({})
  const first = workspace.openAgent({ id: 1, filename: 'previous.mp4' })
  await parsing.promise
  await workspace.openAgent({ id: 2, filename: 'cached.mp4' })
  pendingEvaluation.resolve({ criticPassed: true, taskCompleted: true })
  await first

  assert.equal(workspace.sidebar.value.mediaId, 2)
  assert.equal(workspace.sidebar.value.plan, null)
  assert.deepEqual(workspace.traceStages.value, [])
  assert.deepEqual(workspace.sidebar.value.evaluation, evaluation)
})

function stubWorkspaceEnv(t, fetchImpl) {
  const previousStorage = globalThis.localStorage
  globalThis.localStorage = { getItem: () => null, setItem: () => {} }
  t.after(() => {
    if (previousStorage === undefined) delete globalThis.localStorage
    else globalThis.localStorage = previousStorage
  })
  t.mock.method(globalThis, 'fetch', fetchImpl)
  const handlers = new Map()
  const taskStreams = {
    has: (id, type, scope = '') => handlers.has(`${type}:${id}:${scope}`),
    start: (id, type, scope, path, onEvent, onError) => {
      const key = `${type}:${id}:${scope}`
      const entry = { path, onEvent, onError, token: Symbol(key) }
      handlers.set(key, entry)
      return {
        stop: () => {
          if (handlers.get(key) === entry) handlers.delete(key)
        }
      }
    },
    reattach: (id, type, scope, onEvent, onError) => {
      const key = `${type}:${id}:${scope}`
      const entry = handlers.get(key)
      if (!entry) return null
      entry.onEvent = onEvent
      entry.onError = onError
      return {
        stop: () => {
          if (handlers.get(key) === entry) handlers.delete(key)
        }
      }
    },
    stop: (id, type, scope) => handlers.delete(`${type}:${id}:${scope}`),
    _handlers: handlers
  }
  const messages = []
  const workspace = useAnalysisWorkspace({
    demoMode: false,
    taskStreams,
    showMessage: (msg, failed) => messages.push({ msg, failed }),
    refreshMediaList: async () => {},
    findMediaItem: id => ({ id, filename: `video-${id}.mp4` })
  })
  return { workspace, taskStreams, messages }
}

const okJson = data => ({
  ok: true,
  status: 200,
  headers: new Headers({ 'content-type': 'application/json' }),
  json: async () => data,
  text: async () => JSON.stringify(data)
})

test('refreshWithoutPost recovers PROCESSING via GET status and SSE without POST /analysis/ai', async t => {
  const calls = []
  const { workspace, taskStreams } = stubWorkspaceEnv(t, async (path, opts = {}) => {
    calls.push({ path, method: opts.method || 'GET' })
    const url = new URL(path, 'http://test')
    if (url.pathname === '/media/playback') return { ok: true, headers: new Headers(), text: async () => '/preview' }
    if (url.pathname === '/analysis/analysis-status') {
      return okJson({
        state: 'PROCESSING',
        stage: 'EXECUTOR_COMPLETED',
        message: 'Executor 草稿已保存，等待 Critic 核验',
        seq: 2
      })
    }
    if (url.pathname === '/analysis/agent-trace') return okJson({ criticCheckpointResumes: 1 })
    return { ok: false, headers: new Headers(), text: async () => '' }
  })

  await workspace.openAgent({ id: 10, filename: 'demo.mp4' })
  assert.equal(workspace.sidebar.value.loading, true)
  assert.equal(workspace.sidebar.value.statusMessage, 'Executor 草稿已保存，等待 Critic 核验')
  assert.equal(calls.some(c => c.path.includes('/analysis/ai') && c.method === 'POST'), false)
  assert.equal(taskStreams._handlers.size, 1)
})

test('staleStreamIgnored ignores lower seq events and callbacks from switched video', async t => {
  const { workspace, taskStreams } = stubWorkspaceEnv(t, async path => {
    const url = new URL(path, 'http://test')
    const id = url.searchParams.get('id')
    if (url.pathname === '/media/playback') return { ok: true, headers: new Headers(), text: async () => '/preview' }
    if (url.pathname === '/analysis/analysis-status') {
      return id === '1'
        ? okJson({ state: 'PROCESSING', stage: 'EXECUTOR_COMPLETED', message: 'v1进行中', seq: 3 })
        : okJson({ state: 'COMPLETED', result: 'report-2', stage: 'COMPLETED', seq: 5 })
    }
    return { ok: false, headers: new Headers(), text: async () => '' }
  })

  await workspace.openAgent({ id: 1, filename: 'v1.mp4' })
  const v1Handler = [...taskStreams._handlers.values()][0]

  await v1Handler.onEvent({ state: 'PROCESSING', stage: 'CRITIC_STARTED', message: 'Critic 核验中', seq: 4 })
  assert.equal(workspace.sidebar.value.statusMessage, 'Critic 核验中')
  await v1Handler.onEvent({ state: 'QUEUED', stage: 'QUEUED', message: '迟到排队', seq: 2 })
  assert.equal(workspace.sidebar.value.statusMessage, 'Critic 核验中')

  await workspace.openAgent({ id: 2, filename: 'v2.mp4' })
  v1Handler.onError(new Error('old stream error'), 1, true)
  assert.equal(workspace.sidebar.value.mediaId, 2)
  assert.equal(workspace.sidebar.value.content, 'report-2')
  assert.equal(workspace.sidebar.value.error, '')
})

test('notStartedStopsSpinner and failureVisible surface errors cleanly', async t => {
  const fetchProcessing = async path => {
    const url = new URL(path, 'http://test')
    if (url.pathname === '/media/playback') return { ok: true, headers: new Headers(), text: async () => '/preview' }
    if (url.pathname === '/analysis/analysis-status') {
      return okJson({ state: 'PROCESSING', stage: 'CONSUMING', message: '开始执行', seq: 1 })
    }
    return { ok: false, headers: new Headers(), text: async () => '' }
  }

  const a = stubWorkspaceEnv(t, fetchProcessing)
  await a.workspace.openAgent({ id: 20, filename: 'v20.mp4' })
  assert.equal(a.workspace.sidebar.value.loading, true)
  const hA = [...a.taskStreams._handlers.values()][0]
  await hA.onEvent({ state: 'NOT_STARTED', message: '尚未提交' })
  assert.equal(a.workspace.sidebar.value.loading, false)
  assert.equal(a.workspace.sidebar.value.mode, 'compose')

  const b = stubWorkspaceEnv(t, fetchProcessing)
  await b.workspace.openAgent({ id: 21, filename: 'v21.mp4' })
  assert.equal(b.workspace.sidebar.value.mode, 'result')
  const hB = [...b.taskStreams._handlers.values()][0]
  hB.onError(new Error('HTTP 404 不存在'), 1, true)
  assert.equal(b.workspace.sidebar.value.loading, false)
  assert.equal(b.workspace.sidebar.value.error, 'HTTP 404 不存在')
  assert.equal(b.workspace.sidebar.value.mode, 'compose')
})

test('reopen active transcription reattaches handlers, seeds seq from GET, and guards stale cleanup', async t => {
  const { workspace, taskStreams } = stubWorkspaceEnv(t, async path => {
    const url = new URL(path, 'http://test')
    if (url.pathname === '/media/playback') return { ok: true, headers: new Headers(), text: async () => '/preview' }
    if (url.pathname === '/analysis/transcription-status') {
      return okJson({ state: 'PROCESSING', message: '正在识别', seq: 4 })
    }
    if (url.pathname === '/analysis/analysis-status') {
      return okJson({ state: 'PROCESSING', stage: 'EXECUTOR_COMPLETED', message: '已落盘', seq: 5 })
    }
    return { ok: false, headers: new Headers(), text: async () => '' }
  })

  // 1) 启动转写后关闭侧边栏再重开：必须重新挂接回调，收到 COMPLETED 时结束 loading 而不永久卡死。
  await workspace.transcribe(30)
  assert.equal(workspace.sidebar.value.loading, true)
  workspace.closeSidebar()
  await workspace.transcribe(30)
  assert.equal(workspace.sidebar.value.loading, true)
  const textHandler = taskStreams._handlers.get('text:30:')
  assert.ok(textHandler)
  await textHandler.onEvent({ state: 'COMPLETED', result: '完整转写文本', seq: 5 })
  assert.equal(workspace.sidebar.value.loading, false)
  assert.equal(workspace.sidebar.value.content, '完整转写文本')

  // 2) openAgent 从 GET 状态播种 seq=5：更低 seq=2 的终态帧必须返回 false 被拒绝且不关闭流。
  await workspace.openAgent({ id: 31, filename: 'v31.mp4' })
  const aiHandler = [...taskStreams._handlers.values()][0]
  const rejected = await aiHandler.onEvent({ state: 'FAILED', message: '旧失败', seq: 2 })
  assert.equal(rejected, false)
  assert.equal(workspace.sidebar.value.loading, true)
  assert.equal(workspace.sidebar.value.error, '')
  assert.equal(taskStreams._handlers.size, 1)
})

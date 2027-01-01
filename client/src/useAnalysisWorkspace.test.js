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

import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { test } from 'node:test'

const commitlint = new URL('./node_modules/.bin/commitlint', import.meta.url).pathname
const config = new URL('./commitlint.config.mjs', import.meta.url).pathname
const passes = (message) => spawnSync(commitlint, ['--config', config], { input: message }).status === 0

test('a Conventional Commits header passes and a plain sentence does not', () => {
  assert.equal(passes('feat: add the API (#12)'), true)
  assert.equal(passes('The API is added (#12)'), false)
})

test("GitHub's revert and merge headers are still ignored", () => {
  assert.equal(passes('Revert "feat: add the API" (#13)'), true)
  assert.equal(passes('Merge pull request #13 from owner/branch'), true)
})

test('amend!, fixup! and squash! headers fail', () => {
  assert.equal(passes('fixup! feat: add the API (#12)'), false)
  assert.equal(passes('squash! feat: add the API (#12)'), false)
  assert.equal(passes('amend! feat: add the API (#12)'), false)
})

import assert from 'node:assert/strict'
import { test } from 'node:test'
import { nextVersion, releaseVersion } from './next-version.mjs'

test('only release tags name a version', () => {
  assert.equal(releaseVersion('v1.2.3'), '1.2.3')
  assert.equal(releaseVersion('1.2.3'), undefined)
  assert.equal(releaseVersion('v1.3.0-rc.1'), undefined)
  assert.equal(releaseVersion('v1.2'), undefined)
})

test('docs, chores and plain sentences release nothing', () => {
  assert.equal(nextVersion('0.2.0', ['docs: a (#1)', 'chore: b (#2)', 'The README changes (#3)']), undefined)
})

test('below 1.0 a fix or a feature bumps the patch', () => {
  assert.equal(nextVersion('0.2.0', ['fix: a (#1)']), '0.2.1')
  assert.equal(nextVersion('0.2.0', ['feat: a (#1)', 'fix: b (#2)']), '0.2.1')
})

test('below 1.0 a breaking change bumps the minor', () => {
  assert.equal(nextVersion('0.2.0', ['feat!: a (#1)']), '0.3.0')
  assert.equal(nextVersion('0.2.0', ['refactor: a (#1)\n\nBREAKING CHANGE: b']), '0.3.0')
})

test('from 1.0 a fix bumps the patch, a feature the minor and a breaking change the major', () => {
  assert.equal(nextVersion('1.2.3', ['fix: a (#1)']), '1.2.4')
  assert.equal(nextVersion('1.2.3', ['feat: a (#1)']), '1.3.0')
  assert.equal(nextVersion('1.2.3', ['fix!: a (#1)']), '2.0.0')
})

test('a squash item counts as a commit of its own', () => {
  assert.equal(nextVersion('0.2.0', ['chore: land (#1)\n\n* fix: a']), '0.2.1')
})

test('the first release is 0.1.0', () => {
  assert.equal(nextVersion(undefined, ['feat!: a']), '0.1.0')
})

test('a breaking change an earlier release carried bumps nothing again', () => {
  const released = ['chore: first (#1)\n\n* feat!: shared']
  assert.equal(nextVersion('0.3.0', ['chore: second (#2)\n\n* feat!: shared\n\n* docs: explain'], released), undefined)
})

test("a commit's breaking change footer stays with it under a body bullet", () => {
  assert.equal(nextVersion('0.2.0', ['feat: a (#1)\n\n* the old call is gone\n\nBREAKING CHANGE: b']), '0.3.0')
})

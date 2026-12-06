import assert from 'node:assert/strict'
import { test } from 'node:test'
import { squashItems, withSquashItems } from './squash-items.mjs'

test('a message without items is the commit alone', () => {
  assert.deepEqual(squashItems('fix: a (#1)\n\nWhy it broke.'), { commit: 'fix: a (#1)\n\nWhy it broke.', items: [] })
})

test('each "* " line starts an item that keeps the lines below it', () => {
  const message = 'chore: land (#2)\n\n* feat: b\n\nBREAKING CHANGE: c\n\n* fix: d\n'
  assert.deepEqual(squashItems(message), {
    commit: 'chore: land (#2)',
    items: ['feat: b\n\nBREAKING CHANGE: c', 'fix: d'],
  })
})

test('an item an older message lists already is left out', () => {
  const older = 'chore: first (#3)\n\n* fix: shared'
  const newer = 'chore: second (#4)\n\n* fix: shared\n\n* feat: new'
  assert.deepEqual(withSquashItems([newer, older]), [
    'chore: second (#4)',
    'feat: new',
    'chore: first (#3)',
    'fix: shared',
  ])
})

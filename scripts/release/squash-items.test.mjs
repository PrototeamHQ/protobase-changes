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

test('a body bullet that is no header stays in the body of its commit', () => {
  const message = 'feat: change the API (#5)\n\n* the old call is gone\n\n* BREAKING CHANGE: removes it\n\nBREAKING CHANGE: removes it'
  assert.deepEqual(squashItems(message), { commit: message, items: [] })
})

test('an item starts only after a blank line', () => {
  const message = 'chore: land (#6)\n\n* feat: a\n* fix: listed in its body'
  assert.deepEqual(squashItems(message).items, ['feat: a\n* fix: listed in its body'])
})

test('an item an earlier release lists already is left out', () => {
  const released = ['chore: first (#7)\n\n* feat!: shared']
  assert.deepEqual(withSquashItems(['chore: second (#8)\n\n* feat!: shared\n\n* docs: explain'], released), [
    'chore: second (#8)',
    'docs: explain',
  ])
})

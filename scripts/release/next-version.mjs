import createPreset from 'conventional-changelog-conventionalcommits'
import { CommitParser } from 'conventional-commits-parser'
import semver from 'semver'
import { withSquashItems } from './squash-items.mjs'

// Features and fixes are released; any other type only with a breaking change.
const types = [
  { type: 'feat', section: 'Features', effect: 'bump' },
  { type: 'fix', section: 'Bug Fixes', effect: 'bump' },
]
const releaseTypes = ['major', 'minor', 'patch']
export const firstVersion = '0.1.0'

// The x.y.z version a release tag vx.y.z names, or undefined when `tag` is no release tag: no leading v, no semver
// version, or a prerelease.
export const releaseVersion = (tag) => {
  const version = tag.startsWith('v') ? tag.slice(1) : ''
  return semver.valid(version) === version && semver.prerelease(version) === null ? version : undefined
}

// The version after `lastVersion`, or firstVersion without one, from the commit messages since that release, newest
// first, squash items included unless a message of `released`, those up to that release, lists them already
// (./squash-items.mjs); undefined without a fix, feature or breaking change. Below 1.0 a breaking change bumps the
// minor and anything else the patch.
export const nextVersion = (lastVersion, messages, released = []) => {
  const preset = createPreset({ types, preMajor: lastVersion === undefined || semver.lt(lastVersion, '1.0.0') })
  const parser = new CommitParser(preset.parser)
  const bump = preset.whatBump(withSquashItems(messages, released).map((message) => parser.parse(message)))
  if (!bump) return
  if (!lastVersion) return firstVersion
  return semver.inc(lastVersion, releaseTypes[bump.level])
}

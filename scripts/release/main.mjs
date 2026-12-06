// Prints the tag vx.y.z the next release of HEAD takes, from the Conventional Commits since the last release tag HEAD
// holds (./next-version.mjs), or nothing when there is nothing to release (only docs, tests, chores, ...) or HEAD is a
// release already. It tags nothing; the release workflow creates the tag.
//   node scripts/release/main.mjs
import { spawnSync } from 'node:child_process'
import { nextVersion, releaseVersion } from './next-version.mjs'

const git = (...args) => {
  const result = spawnSync('git', args, { encoding: 'utf8' })
  if (result.status !== 0) throw new Error(`git ${args.join(' ')} failed with status ${result.status}`)
  return result.stdout
}

// The vx.y.z tags, newest version first, that the filter keeps.
const releaseTags = (...filter) =>
  git('tag', '--list', 'v[0-9]*', '--sort=-v:refname', ...filter)
    .split('\n')
    .filter((tag) => releaseVersion(tag) !== undefined)

const releasedAs = releaseTags('--points-at', 'HEAD')[0]
if (releasedAs) {
  console.error(`Nothing to release: HEAD is ${releasedAs} already`)
  process.exit(0)
}

const messagesOf = (range) => git('log', '-z', '--format=%B', range).split('\0').filter((message) => message.trim() !== '')

// The commits up to the last release only tell which squash items it released already.
const lastTag = releaseTags('--merged', 'HEAD')[0]
const messages = messagesOf(lastTag ? `${lastTag}..HEAD` : 'HEAD')
const released = lastTag ? messagesOf(lastTag) : []
const version = nextVersion(lastTag && releaseVersion(lastTag), messages, released)
if (!version) {
  console.error(`Nothing to release: no fix, feature or breaking change since ${lastTag ?? 'the first commit'}`)
  process.exit(0)
}
console.log(`v${version}`)

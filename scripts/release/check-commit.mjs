// Refuses a commit message, read from stdin, with a body line that would start a squash item (./squash-items.mjs), as
// the release would read it as a commit of its own once the commit lands inside a squash message:
//   git log -1 --format=%B <commit> | node scripts/release/check-commit.mjs <commit>
import { readFileSync } from 'node:fs'
import { squashItems } from './squash-items.mjs'

const { items } = squashItems(readFileSync(0, 'utf8'))
if (items.length > 0) {
  console.error(`::error::${process.argv[2]}'s body has a line the release would read as a commit of its own: "* ${items[0].split('\n')[0]}". Put that bullet without its "type: " or not right after a blank line.`)
  process.exit(1)
}

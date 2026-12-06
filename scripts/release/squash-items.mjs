// A pull request with several commits lands on main squash-merged, with a body that lists each commit's message as a
// "* " item (see .github/workflows/pr-title.yml), so a pull request titled chore can carry fixes, features and breaking
// changes. The release reads each item as a commit of its own, and the squash commit as its message above the first
// item. Pull requests stacked on the same branch list the same commits again, so an item whose message an earlier
// commit lists already, released or not, is left out.

// An item starts at a "* " line after a blank line whose rest is a Conventional Commits header, such as "* fix: x";
// any other "* " line, such as a bullet of a commit's body or "* BREAKING CHANGE: ...", stays in the body above it.
// pr-title.yml refuses a commit whose body has a line that would start an item.
export const itemStart = /^\* \w+(\([^()\r\n]*\))?!?: \S/

// The squash commit's own message and its items, each with its body and footers.
export const squashItems = (message) => {
  const lines = message.split('\n')
  const starts = lines.flatMap((line, index) =>
    index > 1 && lines[index - 1].trim() === '' && itemStart.test(line) ? [index] : [],
  )
  if (starts.length === 0) return { commit: message, items: [] }

  const commit = lines.slice(0, starts[0]).join('\n').trimEnd()
  const items = starts.map((start, index) => lines.slice(start, starts[index + 1]).join('\n').slice(2).trimEnd())
  return { commit, items }
}

// The messages, newest first as `git log` prints them, each followed by its items that neither an older message nor
// one of `released`, the messages of earlier releases, lists.
export const withSquashItems = (messages, released = []) => {
  const seen = new Set(released.flatMap((message) => squashItems(message).items))
  const expanded = messages.toReversed().map((message) => {
    const { commit, items } = squashItems(message)
    const fresh = items.filter((item) => !seen.has(item))
    for (const item of fresh) seen.add(item)
    return [commit, ...fresh]
  })
  return expanded.toReversed().flat()
}

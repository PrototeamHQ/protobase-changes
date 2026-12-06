// A pull request lands on main squash-merged, with a body that lists each of its commits' messages as a "* " item
// (see .github/workflows/pr-title.yml), so a pull request titled chore can carry fixes, features and breaking changes.
// The release reads each item as a commit of its own, and the squash commit as its message above the first item.
// Pull requests stacked on the same branch list the same commits again, so an item whose message an older commit
// lists already is left out.

// The squash commit's own message and its items. Only a line that starts with "* " starts an item; the lines below it,
// up to the next item, are its body and footers.
export const squashItems = (message) => {
  const lines = message.split('\n')
  const starts = lines.flatMap((line, index) => (index > 0 && line.startsWith('* ') ? [index] : []))
  if (starts.length === 0) return { commit: message, items: [] }

  const commit = lines.slice(0, starts[0]).join('\n').trimEnd()
  const items = starts.map((start, index) => lines.slice(start, starts[index + 1]).join('\n').slice(2).trimEnd())
  return { commit, items }
}

// The messages, newest first as `git log` prints them, each followed by its items that no older message lists.
export const withSquashItems = (messages) => {
  const seen = new Set()
  const expanded = messages.toReversed().map((message) => {
    const { commit, items } = squashItems(message)
    const fresh = items.filter((item) => !seen.has(item))
    for (const item of fresh) seen.add(item)
    return [commit, ...fresh]
  })
  return expanded.toReversed().flat()
}

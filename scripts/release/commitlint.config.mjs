import isIgnored from '@commitlint/is-ignored'

// Pull request titles, and so the squash commits on main, follow Conventional Commits; the release workflow computes
// each version from them (./next-version.mjs). commitlint's default ignores stay, such as GitHub's `Revert "..."`
// titles, except amend!, fixup! and squash! headers: such a commit landing as a pull request's subject carries no type,
// so the release would leave it out without a word.
const autosquash = /^(amend|fixup|squash)!/

export default {
  extends: ['@commitlint/config-conventional'],
  defaultIgnores: false,
  ignores: [(message) => isIgnored(message) && !autosquash.test(message)],
}

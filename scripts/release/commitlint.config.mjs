// Pull request titles, and so the squash commits on main, follow Conventional Commits; the release workflow computes
// each version from them (./next-version.mjs).
export default {
  extends: ['@commitlint/config-conventional'],
}

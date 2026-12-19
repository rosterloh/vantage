# Changelog fragments

Each pull request adds one file here instead of editing `CHANGELOG.md`, so
parallel branches never conflict on the changelog.

Name it `<name>.<type>.md`, where `<name>` is unique (the PR number or branch
name) and `<type>` is one of `added`, `changed`, `deprecated`, `removed`,
`fixed` or `security`. The body is the Markdown entry, usually one bullet:

```markdown
- Robot: report CPU temperature in telemetry.
```

To cut a release, run:

```bash
scripts/changelog_release.py prepare 0.1.0 --notes-file /tmp/notes.md
scripts/changelog_release.py finalize 0.1.0 --date "$(date -u +%F)"
```

`prepare` moves every fragment into a new `## [0.1.0] - TBD` section of
`CHANGELOG.md` under its type's heading and deletes the fragments; `finalize`
fills in the date. Commit `CHANGELOG.md` and `changelog.d/` together.

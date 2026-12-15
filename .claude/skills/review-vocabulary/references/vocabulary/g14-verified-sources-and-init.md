# G14 — Verified sources and init

**Included**

| Concept | Write |
|---|---|
| a source copied from the verified sources repository into a project | **verified source** |
| a source that ships inside dlt | **core source** |
| a one-file starting point listed by `--list-init-templates` | **single file template** |
| the git repository that `init` copies verified sources from | **verified sources repository** |
| what `init` does to a verified source | **add** (verb) |
| copying the newest files of a verified source over the copied ones | **update verified source** (`pipeline update`, `init --update`) |
| an update that overwrites all files and drops the modifications | **reinstall** (`--reinstall`) |
| what an update does with files that cannot be merged | **skip**, **keep incoming**, **keep current** (`--on-conflict skip\|keep-incoming\|keep-current`, prompt keys `s/i/c`) |
| the files of a verified source in the repository at its newest commit | **newest version** |
| the `__version__` a verified source declares in `version.py` | **version** |
| the edits a user made to the copied files | **modifications** (noun), **modify** (verb) |
| the changes between the copied files and the newest version | **incoming changes** |
| moving a pipeline from an earlier version of a verified source to a newer one | **upgrade** (the "Upgrade from an earlier version" sections and the upgrade steps in a changelog) |
| a verified source in a listing that is in the project | **installed** (adjective, listings only) |

**Excluded**

| Never | Because |
|---|---|
| upgrade, upgradeable (for copying the newest files) | **update**; `upgrade` is the migration between versions, see the rulings |
| refresh, re-init (for a verified source) | **update**, or **reinstall** when all files are overwritten; `refresh` is legal for the pipeline refresh mode |
| latest version (for a verified source) | **newest version**; `latest` is legal for data, for example the latest version of a Jira issue |
| update (as a noun: "list updates", "their updates") | **newer version**, **newest version**; the status label `update available` and the flag `--list-updates` are names |
| local changes, local edits, your changes (for the user's edits) | **modifications** |
| install (as a verb for a verified source) | **add**; `installed` is legal only as an adjective in listings |
| starter, starter pack, starter source | **verified source without a version** |
| init template, starter template (in prose) | **single file template**; `--list-init-templates` is a flag name |

**Rulings**

- **"Update verified source" is the official term.** Help text and headings write it without an
  article: "Update verified source to the newest version". With a name, write "update verified
  source `jira`". The command, the flag and the telemetry event all say `update`.
- **Update and upgrade are two steps.** A user updates verified source to get the newest version
  of its files. When the version changes, the user then upgrades the pipeline by following the
  upgrade steps in the changelog of the source. Never use one word for the other.
- **`update` is a verb.** The noun use is legal only in names: the status label `update available`
  (the `update_available` literal), the flag `--list-updates` and `TVerifiedSourceUpdateInfo`.
  In prose write "a newer version".
- **Project in shared messages, workspace in dlthub text.** Messages that both `dlt` and `dlthub`
  print say **project**, the same as "was added to your project!". Help of `dlthub` commands and the
  hub docs say **workspace**.
- **The version decides if a versioned source has an update.** A verified source with a version is
  up to date at the newest version, whatever its files are. Only a verified source without a
  version is compared file by file.
- **A verified source without a version is identified by its commit.** Listings show the short
  commit and its date in place of a version. Do not invent a version for it.
- **Keep incoming and reinstall are two scopes.** `keep incoming` replaces only the conflicting
  files of an update. `reinstall` replaces all files of the source, also when the version did not
  change.
- **Merge is only what dlt merges.** "Merge" names the automatic three-way merge of modifications
  that do not overlap the incoming changes, and the manual merge the user does. A conflict
  resolution is never called merge, overwrite or apply: write **skip**, **keep incoming** or
  **keep current**.
- **Pre-existing messages are out of scope.** The "MODIFIED locally", "CONFLICT" and "UPDATED"
  lines of `init` predate this group. Rewrite them only when a branch changes them.

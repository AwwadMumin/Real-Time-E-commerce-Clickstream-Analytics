# How we work

## Ownership

`.../` means `spark/src/main/scala/clickstream/`.

| Files | Owner | Others may… |
| --- | --- | --- |
| `docker-compose.yml`, `producer/`, `dashboard/`, `scripts/` | Mu'min | open PRs, owner reviews |
| `.../streaming/` | Rua'a (`TopProducts.scala` with Najeh) | open PRs, owner reviews |
| `.../pds/`, `.../batch/`, `spark/src/test/scala/clickstream/pds/` | Najeh | open PRs, owner reviews |
| `.../common/`, `common/`, `spark/build.sbt`, `docs/CONTRACTS.md` | **everyone** | change only with 3 approvals |

## Branches

```bash
git checkout main && git pull
git checkout -b feature/streaming-windows      # feature/<area>-<what>
# ... work, commit often ...
git push -u origin feature/streaming-windows
# open a Pull Request on GitHub → team lead approves → "Create a merge commit"
```

## Approval and merging

- `main` is protected: changes arrive through pull requests, and force pushes are blocked.
- The team lead (Mu'min) approves every pull request before it is merged (see `.github/CODEOWNERS`).
  New commits pushed after an approval need a new approval.
- Merge with **Create a merge commit**, so every member's commits stay in the history.
- GitHub does not let authors approve their own pull request. For the team lead's pull requests, a teammate
  reviews and the lead merges using the administrator bypass.

## Keeping branches healthy

- Pull `main` into your branch at least once a day: `git pull origin main`.
- Small PRs (one feature each) merge without pain. A 2,000-line PR the night before the deadline doesn't.
- `main` must always run: `docker compose up -d` + producer + streaming job without errors.

## Commits

Use a prefix: `feat:`, `fix:`, `docs:`, `test:`, `chore:`. Example: `feat(streaming): add 10-min category window with watermark`.

**Every member must have real commits** — the instructor grades individual contribution from the commit history.
Preserve authorship: do not combine several members' work into one person's commit.

## Before opening a PR

- [ ] Scala: `sbt test` passes (run inside `spark/`) and your job starts with `sbt "runMain ..."`
- [ ] Python: `pytest` passes and modules run from the repo root
- [ ] Uses names from `Config.scala` / `common/config.py`, nothing hard-coded
- [ ] No data files, `target/` folders, checkpoints, `.env` or IDE folders committed

# `my-scrapes/` (Local Scraped Cluster Traces — Gitignored)

This directory is a local workspace for traces captured with `scraper/cluster-scraper` (`infra.json`, `workflows.json`, `execution-time.json`, and generated per-scenario `README.md` summaries).

Everything inside `my-scrapes/` (including subdirectories and dotfiles) is ignored by Git via the root [`.gitignore`](../.gitignore) except this `README.md` placeholder, so production cluster data is not accidentally committed. Placing scrapes here (outside `testscenarios/`) also keeps `make scenario-readmes-check` independent of local captures.

Do not force-add (`git add -f`) files here, and store any `--dictionary-file` mapping outside your scrape directory (for example, in `my-experiments/`).

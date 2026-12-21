BASE ?= origin/main

.PHONY: check-comments
check-comments:
	uv run --script scripts/check-comments.py --base "$(BASE)"

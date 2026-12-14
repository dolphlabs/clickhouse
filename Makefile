SLANGC ?= slangc

.PHONY: test live
test:
	$(SLANGC) test src/clickhouse

# The client against clickhouse/clickhouse-server in Docker (needs docker).
live:
	SLANGC="$(SLANGC)" sh ./tests/live/run.sh

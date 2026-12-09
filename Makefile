AIKE := ../aike/target/debug/aike
ifeq ($(shell uname),Darwin)
SO_EXT := dylib
else
SO_EXT := so
endif
RUN := AIKE_LIB_PATH=$(CURDIR)/target/debug $(AIKE) -m

build:
	mbx build
	cp target/debug/libsqlite.$(SO_EXT) tests/sqlite.aike

test: build
	$(RUN) tests/crud.mjs
	$(RUN) tests/transaction.mjs
	$(RUN) tests/deferred_tx.mjs
	$(RUN) tests/concurrent_cursors.mjs
	$(RUN) tests/cursor_cancel.mjs
	$(RUN) tests/features.mjs
	$(RUN) tests/fts5.mjs
	$(RUN) tests/vec.mjs
	$(RUN) tests/deserialize.mjs
	$(RUN) tests/no_blocking.mjs
	$(RUN) tests/queued_savepoint.mjs
	$(RUN) tests/slot_settle.mjs

clean:
	mbx clean
	rm -f tests/sqlite.aike

.PHONY: build test clean

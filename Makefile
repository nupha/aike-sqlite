AIKE := ../aike/target/debug/aike
ifeq ($(shell uname),Darwin)
SO_EXT := dylib
else
SO_EXT := so
endif
RUN := AIKE_LIB_PATH=$(CURDIR)/target/debug $(AIKE) -m

build:
	cargo build
	cp target/debug/libsqlite.$(SO_EXT) tests/sqlite.aike

test: build
	$(RUN) tests/crud.mjs
	$(RUN) tests/transaction.mjs
	$(RUN) tests/concurrent_cursors.mjs
	$(RUN) tests/features.mjs
	$(RUN) tests/fts5.mjs
	$(RUN) tests/vec.mjs

clean:
	cargo clean
	rm -f tests/sqlite.aike

.PHONY: build test clean

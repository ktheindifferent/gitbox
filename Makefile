ifneq ($(strip $(RUSTV_SDK)),)
RUSTV ?= $(RUSTV_SDK)/rustv1
else
RUSTV ?= rustv1
RUSTV_SDK := $(shell compiler=$$(command -v "$(RUSTV)" 2>/dev/null) && dirname "$$(realpath "$$compiler")")
endif
export RUSTV_SDK
PREFIX ?= /usr/local
PYTHON ?= python3
SRC := src/rustv
RV_SOURCES := $(sort $(wildcard $(SRC)/*.rv))
GUI_SOURCES := $(sort $(wildcard $(SRC)/gui/*.rv)) $(SRC)/desktop_shared.rv
EXPORT_MODULES := archive archive_policy dataset document_failure imported_export research training_text filtered_receipt
EXPORT_SOURCES := $(addprefix $(SRC)/,$(addsuffix .rv,$(EXPORT_MODULES)))
SDK_VERSION := $(wildcard $(RUSTV_SDK)/sdk.version)
TOOLCHAIN := build/rustv-toolchain
MCP_TESTS := $(sort $(wildcard tests/gitbox_mcp_*.py))
APP_SUITES := gitbox gitbox_cli gitbox_pagination gitbox_admin gitbox_discovery gitbox_metadata gitbox_dataset gitbox_binary gitbox_receipts gitbox_retirement gitbox_prune gitbox_shard_recovery gitbox_head_probe gitbox_resume

.PHONY: all gitbox gitbox-gtk research-export install check check-rustv check-compat
all: gitbox gitbox-gtk
gitbox: build/gitbox
gitbox-gtk: build/gitbox-gtk
research-export: build/research-export

build:
	mkdir -p $@

# Executables embed the SDK path. An older SDK at a new location must relink too.
.PHONY: FORCE
FORCE:
$(TOOLCHAIN): FORCE | build
	@set -eu; stamp=$$(mktemp "$@.XXXXXX"); trap 'rm -f "$$stamp"' EXIT; \
	    compiler=$$(command -v "$(RUSTV)"); \
	    { realpath "$$compiler"; realpath "$(RUSTV_SDK)"; \
	      printf '%s\n' "$${RUSTV_RUNTIME_SDK:-}"; \
	      sha256sum "$$compiler" "$(RUSTV_SDK)/sdk.version"; } > "$$stamp"; \
	    if ! cmp -s "$$stamp" "$@"; then mv "$$stamp" "$@"; fi

build/gitbox: $(SRC) $(RV_SOURCES) $(SDK_VERSION) $(TOOLCHAIN) | build
	"$(RUSTV)" build $(RV_SOURCES) -o $@

build/gitbox-gtk: $(SRC)/gui $(GUI_SOURCES) $(SDK_VERSION) $(TOOLCHAIN) | build
	"$(RUSTV)" build $(GUI_SOURCES) -o $@

build/research-export: examples/research_export.rv $(EXPORT_SOURCES) $(SDK_VERSION) $(TOOLCHAIN) | build
	"$(RUSTV)" build examples/research_export.rv $(EXPORT_SOURCES) -o $@

install: all
	install -Dm755 build/gitbox "$(DESTDIR)$(PREFIX)/bin/gitbox"
	install -Dm755 build/gitbox-gtk "$(DESTDIR)$(PREFIX)/bin/gitbox-gtk"
	install -Dm644 $(SRC)/gui/dev.gitbox.Gitbox.desktop "$(DESTDIR)$(PREFIX)/share/applications/dev.gitbox.Gitbox.desktop"
	@set -e; for icon in $(SRC)/gui/icons/hicolor/*/apps/gitbox.png; do install -Dm644 "$$icon" "$(DESTDIR)$(PREFIX)/share/$${icon#$(SRC)/gui/}"; done

check: check-rustv
check-rustv: all research-export
	@set -e; for suite in $(APP_SUITES); do $(PYTHON) "tests/$$suite.py" build/gitbox; done
	@set -e; for suite in $(MCP_TESTS); do $(PYTHON) "$$suite" build/gitbox; done
	$(PYTHON) tests/gitbox_export_api.py build/research-export
	$(PYTHON) tests/gitbox_gui.py build/gitbox-gtk "$(RUSTV_SDK)"
	$(PYTHON) tests/gitbox_desktop.py build/gitbox "$(RUSTV_SDK)"
	$(PYTHON) tests/gitbox_engines.py build/gitbox "$(RUSTV_SDK)"
	$(PYTHON) tests/gitbox_sync.py build/gitbox "$(RUSTV_SDK)"
	$(PYTHON) tests/gitbox_public_transport.py build/gitbox --sdk "$(RUSTV_SDK)"
	$(PYTHON) tests/gitbox_ssh_lfs.py --candidate build/gitbox --sdk "$(RUSTV_SDK)"
	$(PYTHON) tests/gitbox_ssh_lfs.py --candidate build/gitbox --sdk "$(RUSTV_SDK)" --pure-ssh
	$(PYTHON) tests/gitbox_ssh_lfs.py --candidate build/gitbox --sdk "$(RUSTV_SDK)" --pure-ssh --identity-file

check-compat:
	cargo test --locked --all-targets

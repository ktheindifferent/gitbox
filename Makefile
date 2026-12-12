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
TOOLCHAIN := build/rustv-toolchain
MCP_TESTS := $(sort $(wildcard tests/gitbox_mcp_*.py))
APP_SUITES := gitbox gitbox_cli gitbox_pagination gitbox_admin gitbox_discovery gitbox_metadata \
              gitbox_dataset gitbox_binary gitbox_receipts gitbox_retirement gitbox_prune \
              gitbox_shard_recovery gitbox_head_probe gitbox_resume
GITBOX_REFERENCE_CHECKOUT ?= .
REFERENCE_DIR := $(abspath build/gitbox-reference)
SCENARIOS := fresh reuse migration compressed sharded sharded-reuse sharded-migration research-filtered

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
	    if ! compiler=$$(command -v "$(RUSTV)") || [ ! -r "$(RUSTV_SDK)/sdk.version" ] || \
	       [ ! -r "$(RUSTV_SDK)/packages/libgitbox_storage.rlib" ]; then \
	        echo "Set RUSTV_SDK to the extracted RustV 0.0.2 development SDK (see README.md)." >&2; exit 1; \
	    fi; \
	    version=$$("$$compiler" --version); \
	    if [ "$$version" = "rustv 0.0.1" ] || [ ! -r "$(RUSTV_SDK)/packages/gitbox_storage.sha256" ]; then \
	        echo "Gitbox needs the RustV 0.0.2 development SDK pinned in README.md. Found $$version at $(RUSTV_SDK)." >&2; exit 1; \
	    fi; \
	    { realpath "$$compiler"; realpath "$(RUSTV_SDK)"; \
	      printf '%s\n' "$${RUSTV_RUNTIME_SDK:-}"; \
	      sha256sum "$$compiler" "$(RUSTV_SDK)/sdk.version"; } > "$$stamp"; \
	    if ! cmp -s "$$stamp" "$@"; then mv "$$stamp" "$@"; fi

build/gitbox: $(SRC) $(RV_SOURCES) $(TOOLCHAIN) | build
	"$(RUSTV)" build $(RV_SOURCES) -o $@

build/gitbox-gtk: $(SRC)/gui $(GUI_SOURCES) $(TOOLCHAIN) | build
	"$(RUSTV)" build $(GUI_SOURCES) -o $@

build/research-export: examples/research_export.rv $(EXPORT_SOURCES) $(TOOLCHAIN) | build
	"$(RUSTV)" build examples/research_export.rv $(EXPORT_SOURCES) -o $@

install: all
	install -Dm755 build/gitbox "$(DESTDIR)$(PREFIX)/bin/gitbox"
	install -Dm755 build/gitbox-gtk "$(DESTDIR)$(PREFIX)/bin/gitbox-gtk"
	install -Dm644 $(SRC)/gui/dev.gitbox.Gitbox.desktop "$(DESTDIR)$(PREFIX)/share/applications/dev.gitbox.Gitbox.desktop"
	@set -e; for icon in $(SRC)/gui/icons/hicolor/*/apps/gitbox.png; do install -Dm644 "$$icon" "$(DESTDIR)$(PREFIX)/share/$${icon#$(SRC)/gui/}"; done

# The storage package is compiled when the SDK is built. A local edit in
# this directory does not change the implementation linked into the CLI.
.PHONY: check-sdk check-parity
check-sdk: $(TOOLCHAIN)
	@set -eu; sums=$$(realpath "$(RUSTV_SDK)/packages/gitbox_storage.sha256"); \
	    cd "$(SRC)"; export LC_ALL=C; \
	    sha256sum storage/*.r[sv] training_text.rv | diff -u "$$sums" - || { \
	        echo "Gitbox storage sources differ from the compiled SDK. Rebuild the matching RustV SDK (see README.md)." >&2; exit 1; \
	    }

check: check-rustv
check-rustv: check-sdk all research-export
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

# Use the PR's own Git history. No checkout, index, or branch is switched.
check-parity: check-sdk all research-export
	$(PYTHON) tools/build_gitbox_reference.py "$(GITBOX_REFERENCE_CHECKOUT)" "$(REFERENCE_DIR)"
	$(MAKE) check GITBOX_REFERENCE_CLI="$(REFERENCE_DIR)/debug/gitbox" \
	    GITBOX_REFERENCE_ARCHIVE="$(REFERENCE_DIR)/debug/examples/reference_archive" \
	    GITBOX_REFERENCE_DATASET="$(REFERENCE_DIR)/debug/examples/reference_dataset" \
	    GITBOX_REFERENCE_RESEARCH="$(REFERENCE_DIR)/debug/examples/research_export"
	@mkdir -p build/gitbox-validation
	GITBOX_REFERENCE_CLI="$(REFERENCE_DIR)/debug/gitbox" $(PYTHON) tests/gitbox_cli.py \
	    build/gitbox build/gitbox-validation/help-comparison.json
	@set -eu; for scenario in $(SCENARIOS); do \
	    echo "Checking $$scenario"; \
	    $(PYTHON) tools/gitbox_parity.py "$(GITBOX_REFERENCE_CHECKOUT)" "$(REFERENCE_DIR)/debug/gitbox" \
	        build/gitbox --scenario "$$scenario" --require behavior > "build/gitbox-validation/$$scenario.json"; \
	done

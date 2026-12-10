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
EXPORT_MODULES := archive archive_policy dataset document_failure imported_export research
EXPORT_SOURCES := $(addprefix $(SRC)/,$(addsuffix .rv,$(EXPORT_MODULES)))
SDK_VERSION := $(wildcard $(RUSTV_SDK)/sdk.version)
MCP_TESTS := $(sort $(wildcard tests/gitbox_mcp_*.py))
APP_SUITES := gitbox gitbox_cli gitbox_pagination gitbox_admin gitbox_discovery gitbox_metadata gitbox_dataset gitbox_shard_recovery gitbox_head_probe gitbox_resume

.PHONY: all gitbox gitbox-gtk research-export install check check-rustv check-compat
all: gitbox gitbox-gtk
gitbox: build/gitbox
gitbox-gtk: build/gitbox-gtk
research-export: build/research-export

build:
	mkdir -p $@

build/gitbox: $(RV_SOURCES) $(SDK_VERSION) | build
	"$(RUSTV)" build $(RV_SOURCES) -o $@

build/gitbox-gtk: $(GUI_SOURCES) $(SDK_VERSION) | build
	"$(RUSTV)" build $(GUI_SOURCES) -o $@

build/research-export: examples/research_export.rv $(EXPORT_SOURCES) $(SDK_VERSION) | build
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

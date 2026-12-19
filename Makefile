.DEFAULT_GOAL := all
PACKAGE := rpt-advanced-asl-gateway
PACKAGE_VERSION ?= 0.1.0-alpha3
SOURCE := $(PACKAGE)-$(PACKAGE_VERSION)
MULTIARCH := $(shell dpkg-architecture -qDEB_HOST_MULTIARCH)
CARGO_TARGET_DIR ?= $(CURDIR)/target
export CARGO_TARGET_DIR
export RUSTFLAGS ?= -Dwarnings
export RUSTDOCFLAGS ?= -Dwarnings
export RUST_TEST_THREADS := 1
export PYTHONDONTWRITEBYTECODE := 1
PCM_SDK_DSO := $(CARGO_TARGET_DIR)/debug/librptadv_gateway_pcm.so
PCM_SDK_TEST_DSOS := $(CURDIR)/build/pcm-sdk-fixtures
COVERAGE_TOOLCHAIN ?= nightly-2025-06-24

# On a normal Debian build use installed packages. Shared CI extracts the
# signed SDK into its workspace and never installs a competing controller.
ifneq ($(RPTADV_QUALITY_IMAGE),)
export SDK ?= $(CURDIR)/build/sdk
endif
ifneq ($(SDK),)
SDK_STAMP := $(SDK)/.ready
export RPTADV_ASL_INCLUDE := $(SDK)/usr/include
export RPTADV_IAX2_INCLUDE := $(RPTADV_ASL_INCLUDE)/rptadv_iax2
export RPTADV_CODEC_INCLUDE := $(RPTADV_ASL_INCLUDE)/rptadv-codec
export RPT_ADVANCED_LIBDIR := $(SDK)/usr/lib/$(MULTIARCH)/rpt_advanced
export LD_LIBRARY_PATH := $(RPT_ADVANCED_LIBDIR):$(SDK)/usr/lib/$(MULTIARCH):$(SDK)/usr/lib$(if $(LD_LIBRARY_PATH),:$(LD_LIBRARY_PATH))
SDK_PROFILE := -Ppkg.rpt-advanced-asl-gateway.sdk
$(SDK_STAMP):
	python3 tools/providers.py "$(SDK)"
else
export RPT_ADVANCED_LIBDIR ?= /usr/lib/$(MULTIARCH)/rpt_advanced
endif

.PHONY: all quality lint static-analysis docs test pcm-sdk-fixtures pcm-sdk-test coverage coverage-generate install install-pcm-sdk install-check platform-verify debian-package-check dist clean
all: $(SDK_STAMP)
	cargo build --locked --release -p $(PACKAGE) -p rptadv-gateway-pcm

quality: lint static-analysis docs

lint:
	cargo fmt --all -- --check
	ruff check tests tools
	ruff format --check tests tools
	shellcheck tests/*.sh
	python3 tests/test_coverage_export.py
	python3 tests/test_coverage_stamp.py

static-analysis: $(SDK_STAMP)
	cargo clippy --workspace --locked --all-targets -- -D warnings

docs: $(SDK_STAMP)
	mkdir -p build
	doxygen Doxyfile
	cargo doc --workspace --no-deps --locked

test: $(SDK_STAMP) pcm-sdk-test
	RPTADV_GATEWAY_PCM_DSO="$(PCM_SDK_DSO)" RPTADV_GATEWAY_PCM_TEST_DSOS="$(PCM_SDK_TEST_DSOS)" cargo test --locked --workspace --all-targets --no-fail-fast

pcm-sdk-fixtures:
	cargo build --locked -p rptadv-gateway-pcm
	mkdir -p "$(PCM_SDK_TEST_DSOS)"
	$(CC) -shared -fPIC -I rust/gateway-pcm/include -DINCOMPLETE rust/gateway-pcm-sdk/tests/rejected_sdk.c -o "$(PCM_SDK_TEST_DSOS)/incomplete.so"
	$(CC) -shared -fPIC -I rust/gateway-pcm/include -DLEGACY rust/gateway-pcm-sdk/tests/rejected_sdk.c -o "$(PCM_SDK_TEST_DSOS)/legacy.so"
	$(CC) -shared -fPIC -I rust/gateway-pcm/include rust/gateway-pcm-sdk/tests/rejected_sdk.c -o "$(PCM_SDK_TEST_DSOS)/rejected.so"
	set -eu; for kind in NULL SHORT NO_OFFER NO_TAKE; do \
	    $(CC) -shared -fPIC -I rust/gateway-pcm/include -DRELEASE_$$kind rust/gateway-pcm-sdk/tests/rejected_sdk.c \
	        -o "$(PCM_SDK_TEST_DSOS)/release-$$kind.so"; \
	done

pcm-sdk-test: pcm-sdk-fixtures
	sh tests/pcm-sdk.sh "$(CARGO_TARGET_DIR)/debug/librptadv_gateway_pcm.so"
	RPTADV_GATEWAY_PCM_DSO="$(CARGO_TARGET_DIR)/debug/librptadv_gateway_pcm.so" cargo test --locked -p rptadv-gateway-pcm sdk::tests::loads_provider_and_exchanges_pcm_with_linked_worker -- --ignored --exact

coverage-generate: $(SDK_STAMP) pcm-sdk-test
	mkdir -p build/coverage
	rm -f build/coverage/native-evidence.json
	set -eu; inputs_hash=$$(python3 tools/coverage_stamp.py inputs "$(COVERAGE_TOOLCHAIN)" build/coverage/rust.json "$(PCM_SDK_DSO)" "$(PCM_SDK_TEST_DSOS)"); saved_flags="$$RUSTFLAGS"; \
		export RUSTUP_TOOLCHAIN=$(COVERAGE_TOOLCHAIN); \
		export RPTADV_GATEWAY_PCM_DSO="$(PCM_SDK_DSO)" RPTADV_GATEWAY_PCM_TEST_DSOS="$(PCM_SDK_TEST_DSOS)"; \
		export CARGO_TARGET_DIR="$(abspath $(CARGO_TARGET_DIR))/llvm-cov-target"; \
		eval "$$(cargo llvm-cov show-env --branch --export-prefix)"; \
		cargo llvm-cov clean --workspace; \
		cargo test --locked --workspace --all-targets --no-fail-fast; \
		python3 tests/export_rust_coverage.py cargo llvm-cov report \
		  --ignore-filename-regex '(/tests[/.]|_tests\.rs$$|/build\.rs$$)' \
		  --json --output-path build/coverage/rust.json; \
		python3 tests/coverage_gate.py build/coverage/rust.json; \
		RUSTFLAGS="$$saved_flags" python3 tools/coverage_stamp.py record "$(COVERAGE_TOOLCHAIN)" \
		  build/coverage/rust.json "$(PCM_SDK_DSO)" "$(PCM_SDK_TEST_DSOS)" "$$inputs_hash"

coverage:
	python3 tools/coverage_stamp.py verify "$(COVERAGE_TOOLCHAIN)" build/coverage/rust.json "$(PCM_SDK_DSO)" "$(PCM_SDK_TEST_DSOS)"
	python3 tests/coverage_gate.py build/coverage/rust.json

install: all
	install -Dm755 "$(CARGO_TARGET_DIR)/release/$(PACKAGE)" "$(DESTDIR)/usr/libexec/$(PACKAGE)"
	set -eu; for name in $(PACKAGE) rpt-advanced-asl-dial rpt-advanced-asl-register; do \
		unit="$(DESTDIR)/usr/lib/systemd/system/$$name"; \
		install -Dm644 "systemd/$$name.socket" "$$unit.socket"; \
		sed 's|@MULTIARCH@|$(MULTIARCH)|g' "systemd/$$name@.service" >"$$unit@.service"; \
		chmod 0644 "$$unit@.service"; \
	done

install-pcm-sdk: all
	install -Dm755 "$(CARGO_TARGET_DIR)/release/librptadv_gateway_pcm.so" "$(DESTDIR)/usr/lib/$(MULTIARCH)/librptadv_gateway_pcm.so.1"
	ln -sfn librptadv_gateway_pcm.so.1 "$(DESTDIR)/usr/lib/$(MULTIARCH)/librptadv_gateway_pcm.so"
	install -Dm644 rust/gateway-pcm/include/rptadv_gateway_pcm_v1.h "$(DESTDIR)/usr/include/rptadv_gateway_pcm_v1.h"

install-check: all
	+set -eu; stage=$$(mktemp -d); trap 'rm -rf "$$stage"' EXIT; \
		$(MAKE) DESTDIR="$$stage" install; sh tests/installed.sh "$$stage"

dist:
	mkdir -p build
	tar --exclude=__pycache__ --transform 's,^,$(SOURCE)/,' -czf build/$(SOURCE).tar.gz \
		AGENTS.md QUALITY.md COPYING Cargo.toml Cargo.lock rust-toolchain.toml README.md \
		Makefile build.rs Doxyfile .github containers src rust tests tools systemd debian

debian-package-check: dist $(SDK_STAMP)
	mkdir -p build/debian-source
	+set -eu; stage=$$(mktemp -d); trap 'rm -rf "$$stage"' EXIT; \
		tar -xzf build/$(SOURCE).tar.gz -C "$$stage"; \
		find "$$stage/$(SOURCE)/debian" -type f -exec chmod 0644 {} +; \
		chmod 0755 "$$stage/$(SOURCE)/debian/rules"; \
		(cd "$$stage/$(SOURCE)" && DEB_BUILD_OPTIONS="nocheck $(DEB_BUILD_OPTIONS)" dpkg-buildpackage -us -uc -b $(SDK_PROFILE)); \
		cp "$$stage"/*.deb build/debian-source/
	sh tests/package-check.sh build/debian-source/$(PACKAGE)_*.deb
	sh tests/pcm-package.sh build/debian-source/librptadv-gateway-pcm1_*.deb build/debian-source/librptadv-gateway-pcm-dev_*.deb

ifeq ($(MULTIARCH),x86_64-linux-gnu)
platform-verify: coverage-generate
	+$(MAKE) install-check debian-package-check
else
platform-verify: test install-check debian-package-check
endif

clean:
	cargo clean --target-dir "$(CURDIR)/target"

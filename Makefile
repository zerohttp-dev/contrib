.PHONY: dev workspace audit cover cover-html fmt lint pre-commit test bench tidy update-deps

.DEFAULT: help
help:
	@echo "make dev"
	@echo "    setup development environment"
	@echo "make workspace"
	@echo "    create a local go.work for all modules and the core checkout"
	@echo "make audit"
	@echo "    conduct quality checks"
	@echo "make cover"
	@echo "    generate coverage report"
	@echo "make cover-html"
	@echo "    generate coverage HTML report"
	@echo "make fmt"
	@echo "    fix code format issues"
	@echo "make lint"
	@echo "    run lint checks"
	@echo "make pre-commit"
	@echo "    run pre-commit hooks"
	@echo "make test"
	@echo "    run all tests"
	@echo "make bench"
	@echo "    run all benchmarks"
	@echo "make tidy"
	@echo "    clean and tidy dependencies"
	@echo "make update-deps"
	@echo "    update dependencies"

# gotestsum: pattern is passed per-module
GOTESTSUM := go run gotest.tools/gotestsum@v1.13.0 -f testname -- -race -count=1
TESTFLAGS := -shuffle=on
COVERFLAGS := -covermode=atomic
GOLANGCI_LINT := go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
GOVULNCHECK := go run golang.org/x/vuln/cmd/govulncheck@v1.11.0

# Core checkout used for local development builds.
ZEROHTTP_DIR ?= ../zerohttp
ZEROHTTP_VERSION ?= v2.12.0

# All module directories (subdirs that contain go.mod), excluding the repo root
# and the core checkout directory.
ALL_MODULE_DIRS := $(shell find . -mindepth 2 -name go.mod -not -path './.zerohttp/*' -print0 | xargs -0 -n1 dirname | sort)

# Module directories excluding examples (for test/cover/bench)
MODULE_DIRS := $(shell find . -mindepth 2 -name go.mod -not -path './.zerohttp/*' -not -path './examples/*' -print0 | xargs -0 -n1 dirname | sort)

define run_in_modules
	for m in $(MODULE_DIRS); do \
		echo "==> $$m"; \
		( cd $$m && $(1) ) || exit $$?; \
	done
endef

define run_in_all_modules
	for m in $(ALL_MODULE_DIRS); do \
		echo "==> $$m"; \
		( cd $$m && $(1) ) || exit $$?; \
	done
endef

check-pre-commit:
ifeq (, $(shell which pre-commit))
	$(error "pre-commit not in $(PATH), pre-commit (https://pre-commit.com) is required")
endif

# Assemble a workspace against the local core checkout and leaf modules for
# development. A workspace alone does not satisfy versioned requirements for
# modules that have external dependencies, hence the explicit versioned
# replaces.
workspace:
	rm -f go.work go.work.sum
	go work init
	@# Add leaf modules before examples so local leaves satisfy the examples
	@# module's requirements while the workspace is assembled.
	@for m in $(filter-out ./examples,$(ALL_MODULE_DIRS)); do go work use ./$$m; done
	@if [ -d "$(ZEROHTTP_DIR)" ]; then \
		core_module=$$(awk '$$1 == "module" { print $$2; exit }' "$(ZEROHTTP_DIR)/go.mod"); \
		go work use "$(ZEROHTTP_DIR)"; \
		go work edit -replace="$$core_module@$(ZEROHTTP_VERSION)=$(ZEROHTTP_DIR)"; \
	else \
		echo "warning: no zerohttp checkout at $(ZEROHTTP_DIR); using published module versions"; \
	fi
	@for m in $(MODULE_DIRS); do \
		modpath=$$(awk '$$1 == "module" { print $$2; exit }' $$m/go.mod); \
		go work edit -replace="$$modpath@v2.0.0=$$m"; \
	done
	@if [ -d "./examples" ]; then go work use ./examples; fi

dev: check-pre-commit workspace
	pre-commit install

audit:
	$(call run_in_all_modules,$(GOVULNCHECK) ./...)

cover:
	$(call run_in_modules,$(GOTESTSUM) $(TESTFLAGS) $(COVERFLAGS) ./...)

cover-html:
	$(call run_in_modules,$(GOTESTSUM) $(TESTFLAGS) $(COVERFLAGS) -coverprofile=coverage.out ./...)
	# merge coverage.out files
	@echo "mode: atomic" > coverage.out
	@find . -name coverage.out -print0 | xargs -0 -I{} tail -n +2 {} >> coverage.out
	go tool cover -html=coverage.out

fmt:
	$(call run_in_all_modules, $(GOLANGCI_LINT) fmt)

lint:
	$(call run_in_all_modules,$(GOLANGCI_LINT) run)

pre-commit: check-pre-commit
	pre-commit run --all-files

test:
	$(call run_in_modules,$(GOTESTSUM) $(TESTFLAGS) ./...)
	cd examples && $(GOTESTSUM) $(TESTFLAGS) ./...

bench:
	$(call run_in_modules,go test -bench=. -benchmem -run=^$$ ./...)

tidy:
	$(call run_in_all_modules,go mod tidy -v)

update-deps: tidy
	$(call run_in_all_modules,go get -u ./...)

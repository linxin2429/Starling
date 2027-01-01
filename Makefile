# IoT 平台 Makefile —— 本地开发与 CI 的统一入口（make help 查看全部目标）
#
# 仓库为多模块工作区：go.work 汇总 api / pkg / protocol / sdk / services/* / apps/* / test 等模块；
# tools/ 为独立的开发工具模块（不加入工作区），工具二进制统一编译到 .cache/tools/bin。

SHELL := /usr/bin/env bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help
MAKEFLAGS += --no-print-directory

ROOT        := $(abspath .)
GO          ?= go
MODULE_ROOT := github.com/linxin2429/Starling
CACHE_DIR   := $(ROOT)/.cache
TOOLS_BIN   := $(CACHE_DIR)/tools/bin
# 单元测试裁剪源码路径，让 Go 在工作树之间复用编译结果。只有增量入口复用成功测试。
override UNIT_BUILD := -race -trimpath
ifeq ($(origin CI_RUN)/$(CI_RUN),command line/ci-incremental)
COVER_DIR   := $(CACHE_DIR)/cover-incremental
override UNIT_FLAGS :=
override FORK_FLAGS :=
else
COVER_DIR   := $(CACHE_DIR)/cover
override UNIT_FLAGS := -shuffle=on -count=1
override FORK_FLAGS := -count=1
endif
# 集成测试的覆盖率（make test-integration 生成），只参与变更行覆盖率，不参与 covercheck
COVER_IT_DIR := $(CACHE_DIR)/cover-integration
BIN_DIR     := $(ROOT)/bin
export PATH := $(TOOLS_BIN):$(PATH)

# 仅管理本地仓库。显式指定的缓存程序和远端作业沿用原配置。
GO_CACHE_TARGETS := ci ci-incremental test test-focus test-third-party test-integration compare-integration test-scripts test-scripts-local \
	check-scripts/% lint lint-go lint-focus lint-staged build iotctl tools
ifneq ($(and $(wildcard .git),$(filter $(GO_CACHE_TARGETS),$(MAKECMDGOALS))),)
ifeq ($(GITHUB_ACTIONS)$(GOCACHEPROG),)
ifeq ($(shell $(GO) env GOCACHEPROG | grep -q . && echo configured),)
export GOCACHE := $(shell $(GO) env GOCACHE)
export GOCACHEPROG := python3 -B '$(ROOT)/scripts/go_cache.py'
# Go 的目录索引包含工作树路径和检出时间，不能跨工作树复用。
comma := ,
export GODEBUG := $(if $(GODEBUG),$(GODEBUG)$(comma))goindex=0
endif
endif
endif

# 工作区内全部模块的目录（绝对路径），以及匹配各模块全部包的模式。lint 与单元测试一次传入全部模式，
# 由工具在所有包之间调度并只加载一次共同依赖
# go list 可能先输出部分模块再报错。命令成功后才能把清单交给调用方。
MODULE_DIRS = $(or $(shell dirs=$$($(GO) list -m -f '{{.Dir}}') && printf '%s' "$$dirs"),$(error 无法取得 Go 工作区模块清单))
MODULE_PKGS = $(addsuffix /...,$(MODULE_DIRS))
# Go 按首次匹配顺序去重。先调度计算量大的规则差分和命令分页，再调度需要等待子进程与计时器的模块。
EARLY_TEST_PKGS := $(ROOT)/services/script/% $(ROOT)/test/%
unit_pkgs = $(if $(filter $(ROOT)/pkg/...,$(1)),$(ROOT)/pkg/ruleengine) \
	$(if $(filter $(ROOT)/services/command/...,$(1)),$(ROOT)/services/command/internal/service) \
	$(filter $(EARLY_TEST_PKGS),$(1)) $(filter-out $(EARLY_TEST_PKGS) $(ROOT)/sdk/%,$(1))

VERSION    ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT     ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
BUILD_TIME ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS    := -s -w \
	-X $(MODULE_ROOT)/pkg/buildinfo.Version=$(VERSION) \
	-X $(MODULE_ROOT)/pkg/buildinfo.Commit=$(COMMIT) \
	-X $(MODULE_ROOT)/pkg/buildinfo.BuildTime=$(BUILD_TIME)

# 覆盖率门禁（百分比）
COVER_PKG_MIN  ?= 80
COVER_BIZ_MIN  ?= 70
COVER_DIFF_MIN ?= 80

# 变更行覆盖率、提交信息检查的对比基线：默认本地 main（不存在时用 origin/main），CI 中为 origin/<目标分支>；
# BREAKING_BRANCH 为 buf breaking 对比的本地分支
BASE            ?= $(shell git rev-parse -q --verify refs/heads/main >/dev/null 2>&1 && echo main || echo origin/main)
BREAKING_BRANCH ?= main

# git-cliff 输出位置
CHANGELOG_DRAFT ?= $(CACHE_DIR)/CHANGELOG.draft.md
RELEASE_NOTES   ?= $(CACHE_DIR)/RELEASE_NOTES.md

# 本地全栈（deploy/compose）：口令与端口来自 $(COMPOSE_ENV)，首次使用时由 .env.example 生成
COMPOSE_DIR := deploy/compose
COMPOSE_ENV := $(COMPOSE_DIR)/.env
# compose secret 文件（由 make env 根据 .env 生成；位于已被 git 忽略的 data/ 下）。文件以只读方式挂载进容器，
# 容器内以非 root 用户（65532）读取，因此文件权限为 0644，所在目录为 0700
COMPOSE_SECRETS := $(COMPOSE_DIR)/data/secrets
# secret 文件名=.env 变量名（文件内容为变量值，不含换行）
COMPOSE_SECRET_VARS := \
	obsdemo_api_token=IOT_DEMO_API_TOKEN \
	tdengine_root_password=IOT_TDENGINE_ROOT_PASSWORD \
	tdengine_writer_password=IOT_TDENGINE_WRITER_PASSWORD \
	tdengine_reader_password=IOT_TDENGINE_READER_PASSWORD \
	pg_superuser_password=IOT_PG_SUPERUSER_PASSWORD \
	pg_app_password=IOT_PG_APP_PASSWORD \
	pg_platform_password=IOT_PG_PLATFORM_PASSWORD \
	pg_migrator_password=IOT_PG_MIGRATOR_PASSWORD \
	valkey_connector_password=IOT_VALKEY_CONNECTOR_PASSWORD \
	valkey_rule_password=IOT_VALKEY_RULE_PASSWORD \
	valkey_command_password=IOT_VALKEY_COMMAND_PASSWORD \
	valkey_device_password=IOT_VALKEY_DEVICE_PASSWORD \
	valkey_scheduler_password=IOT_VALKEY_SCHEDULER_PASSWORD \
	valkey_data_writer_password=IOT_VALKEY_DATA_WRITER_PASSWORD \
	valkey_iam_password=IOT_VALKEY_IAM_PASSWORD \
	nats_iam_password=IOT_NATS_IAM_PASSWORD \
	valkey_apigw_password=IOT_VALKEY_APIGW_PASSWORD \
	nats_apigw_password=IOT_NATS_APIGW_PASSWORD \
	nats_iotctl_password=IOT_NATS_IOTCTL_PASSWORD \
	iam_kek=IOT_IAM_KEK \
	iam_refresh_key=IOT_IAM_REFRESH_KEY \
	iam_captcha_key=IOT_IAM_CAPTCHA_KEY \
	iam_pii_hmac_key=IOT_IAM_PII_HMAC_KEY \
	iam_key_hash_key=IOT_IAM_KEY_HASH_KEY \
	iam_pagination_key=IOT_IAM_PAGINATION_KEY \
	iam_bootstrap_password=IOT_IAM_BOOTSTRAP_PASSWORD \
	iam_seed_password=IOT_IAM_SEED_PASSWORD \
	nats_product_password=IOT_NATS_PRODUCT_PASSWORD \
	product_kek=IOT_PRODUCT_KEK \
	product_pagination_key=IOT_PRODUCT_PAGINATION_KEY \
	nats_device_password=IOT_NATS_DEVICE_PASSWORD \
	device_kek=IOT_DEVICE_KEK \
	device_pagination_key=IOT_DEVICE_PAGINATION_KEY \
	s3_device_secret_key=IOT_S3_DEVICE_SECRET_KEY
# 本地 Ed25519 密钥对（$(COMPOSE_SECRETS)/keys/<kid>.key / .pub，由 iotctl jwt keypair 生成，已存在则跳过）：
# iamdev1 为用户令牌签名密钥。服务只挂载自己的签名私钥和可信签发方公钥；e2e 用相应私钥模拟下游调用。
COMPOSE_KEY_IDS := iamdev1 apigwdev1 productdev1 devicedev1 pkidev1 datadev1 connectordev1 processordev1 commanddev1 scriptdev1 pushdev1 \
	ruledev1 rulesinkdev1 alarmdev1 notifydev1 notifyegressdev1 scriptr0dev1 iamegressdev1 schedulerdev1 otadev1
COMPOSE_KEY_IDS += ota202601
COMPOSE     := docker compose --project-directory $(COMPOSE_DIR) -f $(COMPOSE_DIR)/docker-compose.yaml --env-file $(COMPOSE_ENV)
# 覆盖全部 profile，用于 down / ps / logs / clean-data
COMPOSE_ALL := $(COMPOSE) --profile infra --profile observability --profile demo --profile tools
# demo profile 中由本仓库构建的镜像（scripts/docker-build.sh 的目标名），镜像标签取 compose 项目名
DEMO_IMAGES := obsdemo iam device product pki apigw iotctl scheduler script processor command data connector push rule alarm notify ota
# make up 等待全部服务 healthy 的超时（秒）
UP_TIMEOUT  ?= 300
# 全栈由服务直接等待初始化成功。仅单独运行 infra 时，依赖服务没有启用，
# 需在健康检查后通过 run 执行，否则 up --wait 会把退出的一次性作业视为故障。
compose_jobs = $(if $(findstring --profile demo,$(1)),,s3-init tdengine-init purge-pg-init)

# compose_up 启动指定 profile（$(1)）的常驻服务并等待 healthy，然后执行其中的初始化服务（失败即中止）
define compose_up
	@$(COMPOSE) $(1) config --no-env-resolution --format json | $(COMPOSE_DIR)/check-ports.sh
	@services=$$($(COMPOSE) $(1) config --services | grep -vxF -e '' $(foreach s,$(call compose_jobs,$(1)),-e $(s))); \
	echo ">> 启动并等待 healthy：$$(echo $$services)"; \
	$(COMPOSE) $(1) up -d --wait --wait-timeout $(UP_TIMEOUT) $$services
	@for s in $$($(COMPOSE) $(1) config --services | grep -xF -e '' $(foreach s,$(call compose_jobs,$(1)),-e $(s))); do \
		echo ">> 初始化：$$s"; $(COMPOSE) $(1) run --rm --no-TTY $$s; done
endef

# 第三方工具（包路径 → 二进制名取路径最后一段）
TOOL_PKGS := \
	github.com/bufbuild/buf/cmd/buf \
	github.com/conventionalcommit/commitlint \
	github.com/golangci/golangci-lint/v2/cmd/golangci-lint \
	github.com/google/go-licenses/v2 \
	github.com/googleapis/api-linter/v2/cmd/api-linter \
	github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-grpc-gateway \
	github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-openapiv2 \
	github.com/pressly/goose/v3/cmd/goose \
	github.com/zricethezav/gitleaks/v8 \
	go.uber.org/mock/mockgen \
	golang.org/x/tools/cmd/goimports \
	golang.org/x/vuln/cmd/govulncheck \
	google.golang.org/grpc/cmd/protoc-gen-go-grpc \
	google.golang.org/protobuf/cmd/protoc-gen-go \
	mvdan.cc/gofumpt
# 项目自研的开发工具（位于 tools/cmd/*，共用代码位于 tools/internal/*）
OWN_TOOL_PKGS := ./cmd/...
# 与 tools 主模块依赖冲突、需要独立 go.mod 隔离的工具：子模块目录（tools/<目录>）→ 其 go.mod 中声明的 tool
#   actionlint 依赖 go.yaml.in/yaml/v4 rc.3，与 gosec（golangci-lint）要求的 rc.6 不兼容
#   lefthook 使用 github.com/gobwas/glob v0 的接口，与 golangci-lint 要求的 v1 不兼容
ISOLATED_TOOL_DIRS := actionlint lefthook
# 错误码文档（由 errcodes 从 proto 描述集生成）
ERROR_CODES_DOC := docs/api/error-codes.md

##@ 帮助

.PHONY: help
help: ## 显示全部目标
	@awk 'BEGIN {FS = ":.*##"; printf "用法: make <目标>\n"} \
		/^[a-zA-Z0-9_.-]+:.*?##/ { printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2 } \
		/^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) }' $(MAKEFILE_LIST)

##@ 工具

$(TOOLS_BIN)/.stamp: scripts/install-go-tools.sh scripts/install-cache.sh $(wildcard scripts/go_cache.py) tools/go.mod tools/go.sum $(shell find tools/cmd tools/internal -name '*.go' 2>/dev/null) \
		$(foreach d,$(ISOLATED_TOOL_DIRS),tools/$(d)/go.mod tools/$(d)/go.sum)
	@echo ">> 安装开发工具 -> $(TOOLS_BIN)"
	@GO="$(GO)" ISOLATED_TOOL_DIRS="$(ISOLATED_TOOL_DIRS)" ./scripts/install-go-tools.sh "$(TOOLS_BIN)" $(TOOL_PKGS) $(OWN_TOOL_PKGS)
	@touch $@

# 只需要单个工具的目标（lint-commits、cover-diff）单独编译该工具，CI 中无需编译全部工具
$(TOOLS_BIN)/commitlint: tools/go.mod tools/go.sum
	@mkdir -p $(TOOLS_BIN)
	@cd tools && GOWORK=off $(GO) build -trimpath -o $(TOOLS_BIN)/ github.com/conventionalcommit/commitlint

$(TOOLS_BIN)/diffcover: tools/go.mod tools/go.sum $(wildcard tools/cmd/diffcover/*.go)
	@mkdir -p $(TOOLS_BIN)
	@cd tools && GOWORK=off $(GO) build -trimpath -o $(TOOLS_BIN)/ ./cmd/diffcover

# git-cliff 为 Rust 实现，按固定版本与 SHA-256 下载官方发布包（版本见脚本）
$(TOOLS_BIN)/git-cliff: scripts/install-git-cliff.sh
	@./scripts/install-git-cliff.sh $(TOOLS_BIN)
	@touch $@

.PHONY: tools-squawk tools-hadolint
tools-squawk tools-hadolint:
	@./scripts/install-deploy-lint.sh $(@:tools-%=%) "$(TOOLS_BIN)"

.PHONY: tools-tla
tools-tla:
	@./scripts/install-tla.sh "$(TOOLS_BIN)"

.PHONY: tools
tools: $(TOOLS_BIN)/.stamp $(TOOLS_BIN)/git-cliff tools-squawk tools-hadolint tools-tla ## 编译 / 安装全部开发工具到 .cache/tools/bin

.PHONY: hooks
hooks: tools ## 安装 git 提交钩子（lefthook）
	lefthook install

##@ 依赖

.PHONY: tidy
tidy: ## 对每个模块执行 go mod tidy（GOWORK=off，依赖 replace 指向本地模块），再同步工作区
	@for d in $(MODULE_DIRS); do echo ">> tidy $${d#$(ROOT)/}"; (cd $$d && GOWORK=off $(GO) mod tidy); done
	@$(GO) work sync

.PHONY: modules
modules: ## 列出工作区内全部模块
	@$(GO) list -m

##@ 代码生成

.PHONY: generate
generate: proto gogen ## 生成全部代码（proto / go generate）

.PHONY: proto
proto: tools ## buf 生成 proto 代码（api 模块），并检查 reason 唯一、生成错误码文档
	@if compgen -G "api/proto/iot/*" >/dev/null; then \
		(cd api && buf generate && buf build -o $(CACHE_DIR)/api.binpb) && \
		errcodes -descriptor-set $(CACHE_DIR)/api.binpb -out $(ERROR_CODES_DOC); \
	else echo ">> 暂无 proto，跳过"; fi

.PHONY: gogen
gogen: tools ## 各模块执行 go generate（mock 等）
	@for d in $(MODULE_DIRS); do (cd $$d && $(GO) generate ./...); done

##@ 质量门禁

.PHONY: agent-checks
agent-checks: export BASE := $(BASE)
agent-checks: ## 按 Git 差异列出本次检查与审查提示（只读，可指定 BASE）
	@node scripts/agent-checks.mjs

.PHONY: fmt
fmt: tools ## 格式化（gofumpt + goimports）
	@for d in $(MODULE_DIRS); do (cd $$d && golangci-lint fmt ./...); done

.PHONY: lint
lint: lint-go lint-proto lint-arch lint-test lint-ci lint-tidy lint-sql lint-docker ## 全部静态检查

.PHONY: lint-sql
lint-sql: $(TOOLS_BIN)/.stamp tools-squawk ## Squawk 校验 PostgreSQL 服务迁移（goose Up），并核对敏感字段的列
	@$(TOOLS_BIN)/migrationlint

.PHONY: lint-docker
lint-docker: tools-hadolint ## Hadolint 校验仓库 Dockerfile，包含尚未提交的新文件
	@test -f deploy/docker/Dockerfile
	@git ls-files -z --cached --others --exclude-standard -- ':(icase,glob)**/Dockerfile' \
		':(icase,glob)**/Dockerfile.*' ':(icase,glob)**/*.Dockerfile' ':(exclude,icase,glob)**/*.dockerignore' | \
		xargs -0 env -i "$(TOOLS_BIN)/hadolint" --config .hadolint.yaml --no-color --

.PHONY: lint-tidy
lint-tidy: ## 检查各模块（含 tools）的 go.mod / go.sum 已整理（GOWORK=off go mod tidy -diff）
	@$(MAKE) $(addprefix tidy-diff/,$(MODULE_DIRS) $(ROOT)/tools)

# 递归 make 与外层共享并行上限。每个模块有独立的 go.mod，不写回依赖。
.PHONY: force-tidy
tidy-diff/%: force-tidy
	@echo ">> tidy -diff $(patsubst $(ROOT)/%,%,$*)"
	@cd "$*" && GOWORK=off $(GO) mod tidy -diff || { echo "✗ $* 的依赖未整理，请执行 make tidy"; exit 1; }

.PHONY: lint-go
lint-go: $(TOOLS_BIN)/.stamp ## golangci-lint（全部模块，含 tools 模块中的自研工具）
	@# 默认的全局文件锁会让其他 worktree 中同时执行的 lint 直接失败；缓存按内容寻址，可以并发使用
	@flags=$$($(GO) env GOFLAGS); export GOFLAGS="$$flags -trimpath"; \
	echo ">> golangci-lint 工作区全部模块"; golangci-lint run --allow-parallel-runners $(if $(filter true,$(GITHUB_ACTIONS)),--timeout=15m) $(MODULE_PKGS); \
	echo ">> golangci-lint tools"; cd tools && GOWORK=off golangci-lint run --allow-parallel-runners ./cmd/... ./internal/...

.PHONY: lint-focus lint-staged
lint-focus: private export BASE := $(BASE)
lint-focus: $(TOOLS_BIN)/.stamp ## 开发时只对改动的 Go 包运行 golangci-lint，可指定 BASE
lint-staged: $(TOOLS_BIN)/.stamp ## 提交钩子对暂存的 Go 包运行 golangci-lint
lint-focus lint-staged:
	@flags=$$($(GO) env GOFLAGS); export GOFLAGS="$$flags -trimpath"; \
	node scripts/lint-focus.mjs $(if $(filter lint-staged,$@),--staged)

.PHONY: lint-proto
lint-proto: $(TOOLS_BIN)/.stamp ## buf lint / format / api-linter（Google AIP）/ reason 全局唯一与错误码文档一致性检查
	@if compgen -G "api/proto/iot/*" >/dev/null; then \
		cd api && buf lint && buf format -d --exit-code && buf build -o $(CACHE_DIR)/api.binpb && \
		{ api-linter --config api-linter.yaml --descriptor-set-in $(CACHE_DIR)/api.binpb --proto-path proto \
			--set-exit-status $$(cd proto && find iot -name '*.proto' | sort) >$(CACHE_DIR)/api-linter.out \
			|| { cat $(CACHE_DIR)/api-linter.out; exit 1; }; } && \
		errcodes -descriptor-set $(CACHE_DIR)/api.binpb -out $(ROOT)/$(ERROR_CODES_DOC) -check; \
	else echo ">> 暂无 proto，跳过"; fi

.PHONY: check-generated
check-generated: proto ## 检查生成代码、错误码文档与 proto 一致（CI 使用）
	@git diff --exit-code -- api/gen $(ERROR_CODES_DOC) >/dev/null || { echo "✗ 生成代码与 proto 不一致，请执行 make proto 并提交"; exit 1; }
	@test -z "$$(git status --porcelain -- api/gen $(ERROR_CODES_DOC))" || { echo "✗ 存在未提交的生成文件，请执行 make proto 并提交"; exit 1; }
	@echo "✓ 生成代码与 proto 一致"

.PHONY: lint-breaking
lint-breaking: tools ## buf breaking（对比本地分支 BREAKING_BRANCH，默认 main）
	@if git rev-parse -q --verify 'refs/heads/$(BREAKING_BRANCH)' >/dev/null && compgen -G "api/proto/iot/*" >/dev/null; then \
		cd api && buf breaking --against '../.git#branch=$(BREAKING_BRANCH),subdir=api'; else echo ">> 无基线，跳过"; fi

.PHONY: lint-ci
lint-ci: $(TOOLS_BIN)/.stamp ## GitHub Actions 工作流检查（actionlint；安装了 shellcheck 时同时检查 run 脚本）
	@actionlint
	@echo "✓ actionlint 通过"

.PHONY: lint-helm
lint-helm: tools ## Helm 模板、迁移隔离及配置装载检查（需 helm）
	@helm lint --strict deploy/observability
	@helm lint --strict deploy/helm/starling
	@helm lint --strict deploy/helm/starling --set migrationAccessFor=p1
	@helm lint --strict deploy/helm/starling --namespace databases --set readerAccessFor=p1,readerClientNamespace=iot
	@helm lint --strict deploy/helm/starling --namespace databases --set writerAccessFor=p1,writerClientNamespace=iot
	@cd test && golangci-lint run --build-tags helm ./helm && $(GO) test -race -shuffle=on -tags helm -count=1 ./helm

.PHONY: lint-commits
lint-commits: $(TOOLS_BIN)/commitlint ## 校验 BASE..HEAD 区间内每个提交的提交信息
	@./scripts/check-commits.sh '$(BASE)..HEAD'

.PHONY: lint-arch
lint-arch: $(TOOLS_BIN)/.stamp ## 模块依赖与分层规则检查
	@archcheck -root $(ROOT)

.PHONY: lint-test
lint-test: $(TOOLS_BIN)/.stamp ## 检查会造成偶发失败的测试写法
	@testcheck -root $(ROOT)

.PHONY: docs-lint
docs-lint: ## 文档检查（TLA+ 设计与审查依据、markdownlint、Mermaid、改动记录命名、代理规则引用）
	@node scripts/check-tla-docs.mjs "$(BASE)"
ifeq ($(origin CI_RUN)/$(CI_RUN),command line/ci-incremental)
	@npx --yes -p markdownlint-cli2@0.24.0 -c 'node scripts/docs-cache.mjs markdown "$$(command -v markdownlint-cli2)"'
	@./scripts/check-mermaid.sh --incremental
else
	@npx --yes markdownlint-cli2@0.24.0
	@./scripts/check-mermaid.sh
endif
	@./scripts/check-change-record.sh --names
	@./scripts/agent-rules.sh --check

.PHONY: tla-staged
tla-staged: ## 提交钩子核对暂存的 TLA+ 设计依据和模型版本
	@node scripts/check-tla-docs.mjs "$(BASE)" --staged

.PHONY: tla
tla: tools-tla ## 用 TLC 检查 docs/design/tla 下的设计模型（需要 Java；SPEC=<主题> 只检查一个，ADR-0068）
	@./scripts/check-tla.sh "$(TOOLS_BIN)/tla2tools.jar" "$(SPEC)"

.PHONY: secrets
secrets: $(TOOLS_BIN)/.stamp ## 密钥泄露扫描（gitleaks）
	@gitleaks dir . --no-banner --redact

.PHONY: vuln
vuln: tools ## 漏洞扫描（govulncheck，逐模块；VULN_DB=<地址> 指定漏洞库镜像，默认 vuln.go.dev）
	@for d in $(MODULE_DIRS); do echo ">> govulncheck $${d#$(ROOT)/}"; \
		(cd $$d && govulncheck $(if $(VULN_DB),-db '$(VULN_DB)') ./...); done

.PHONY: license-check
license-check: tools ## 依赖许可证检查
	@# -trimpath 编译的 go-licenses 可能拿不到 GOROOT，把所有绝对路径都当成标准库。先检查一项已知依赖。
	@root=$$($(GO) env GOROOT); test -n "$$root"; export GOROOT="$$root"; \
	(cd pkg && go-licenses report github.com/google/uuid) | grep -Eq '^github[.]com/google/uuid,[^,]+,BSD-3-Clause$$' || \
		{ echo "✗ go-licenses 无法识别已知依赖 github.com/google/uuid，请检查 GOROOT 与工具版本"; exit 1; }; \
	for d in $(MODULE_DIRS); do echo ">> go-licenses $${d#$(ROOT)/}"; (cd $$d && go-licenses check ./... \
		--disallowed_types=forbidden,restricted --ignore $(MODULE_ROOT)); done

.PHONY: security
security: vuln secrets license-check ## 安全检查合集（CI security job 使用；trivy 仅在 CI 执行）

##@ 测试

# 测试类目标的临时文件（t.TempDir、testcontainers 等）写到仓库 ./tmp/gotest，不写系统 /tmp（AGENTS.md §2.5）。
# private：不传给前置目标（例如 e2e → env → iotctl 构建时该目录尚未创建）
TEST_TMPDIR := $(ROOT)/tmp/gotest
TEST_TARGETS := test-workspace test-sdk-tools test-focus test-third-party test-integration compare-integration e2e spike-tdengine spike-lwm2m spike-gb28181 spike-mqtt
$(TEST_TARGETS): private export TMPDIR := $(TEST_TMPDIR)
$(TEST_TARGETS): | $(TEST_TMPDIR)
$(TEST_TMPDIR):
	@mkdir -p $@

.PHONY: test-focus
test-focus: private export BASE := $(BASE)
test-focus: ## 开发时只跑改动包的单测，可用 PACKAGES='pkg/idgen protocol/tag' 指定包
ifneq ($(filter environment,$(origin PACKAGES)),)
	@echo "请清除环境中的 PACKAGES，在 make 命令行指定包" >&2; exit 1
endif
	@node scripts/test-focus.mjs $(GO)

# 两组测试必须共用同一份模块清单和覆盖率目录，不能单独清空并只生成一部分结果。
ifneq ($(filter test-cover-init test-workspace test-sdk-tools,$(MAKECMDGOALS)),)
$(error 请使用 make test 运行完整单元测试)
endif
ifneq ($(filter test,$(MAKECMDGOALS)),)
MODULE_DIRS := $(MODULE_DIRS)
cover-check cover-diff: test
endif

.PHONY: test test-cover-init test-workspace test-sdk-tools
test: test-workspace test-sdk-tools ## 单元测试（-race -shuffle，全部模块，输出覆盖率）

test-cover-init cover-check cover-diff test-integration: private export CACHE_DIR := $(CACHE_DIR)
test-cover-init cover-check cover-diff test-integration: private export COVER_DIR := $(COVER_DIR)
test-cover-init cover-check cover-diff test-integration: private export COVER_IT_DIR := $(COVER_IT_DIR)

# 两组测试写不同的文件。并行执行时也只在开始前清空一次覆盖率目录。
test-cover-init:
	@python3 -B scripts/integration.py check-dirs
	@rm -rf -- "$(COVER_DIR)" && mkdir -p "$(COVER_DIR)"

test-workspace: test-cover-init
	@echo ">> test 工作区全部模块"; $(GO) test $(UNIT_BUILD) $(UNIT_FLAGS) -covermode=atomic \
		-coverprofile=$(COVER_DIR)/workspace.out $(call unit_pkgs,$(MODULE_PKGS))

test-sdk-tools: test-cover-init
	@# SDK 的覆盖率按整个模块统计，-coverpkg=./... 只能限定到单个模块，因此单独执行
	@for d in $(filter $(ROOT)/sdk/%,$(MODULE_DIRS)); do \
		name=$$(echo $${d#$(ROOT)/} | tr '/' '_'); echo ">> test $${d#$(ROOT)/}"; \
		(cd $$d && $(GO) test $(UNIT_BUILD) $(UNIT_FLAGS) -covermode=atomic -coverpkg=./... \
			-coverprofile=$(COVER_DIR)/$$name.out ./...); done
	@echo ">> test tools"; cd tools && GOWORK=off $(GO) test $(UNIT_BUILD) $(UNIT_FLAGS) -covermode=atomic \
		-coverprofile=$(COVER_DIR)/tools.out ./cmd/... ./internal/...

# 保留上游 go.mod 的语言版本，仅固定执行测试的工具链。含 fuzz 种子，不把 fork 加入 go.work 或覆盖率统计。
.PHONY: test-third-party
test-third-party: ## 独立测试本地 mochi fork（-race，ADR-0020）
	@echo ">> test third_party/mochi-mqtt"
	@toolchain=$$($(GO) env GOVERSION); cd third_party/mochi-mqtt && \
		GOWORK=off GOTOOLCHAIN="$$toolchain" $(GO) test $(UNIT_BUILD) $(FORK_FLAGS) ./...

# 只有模型检查器的自测需要 Java。新增脚本默认随本地 ci 执行。
SCRIPT_CHECKS := $(addprefix check-,$(filter-out scripts/check-tla-test.sh,$(wildcard scripts/*-test.sh)))
.PHONY: test-scripts test-scripts-local test-tla $(SCRIPT_CHECKS)
test-scripts-local: $(SCRIPT_CHECKS) ## 无需 TLC 的脚本自测

$(SCRIPT_CHECKS): check-%: % | $(TOOLS_BIN)/.stamp tools-squawk tools-hadolint
	@./$<

test-tla: tools-tla ## 模型检查器自测（含真实 TLC，需要 Java）
	@./scripts/check-tla-test.sh

test-scripts: test-scripts-local test-tla ## 完整脚本自测（含真实 TLC，需要 Java）

.PHONY: cover-check
cover-check: $(TOOLS_BIN)/.stamp ## 覆盖率门禁（pkg / protocol / sdk ≥ COVER_PKG_MIN；每个服务 / 应用的 biz 分别 ≥ COVER_BIZ_MIN）
	@python3 -B scripts/integration.py check-dirs
	@covercheck -dir "$(COVER_DIR)" -module-root $(MODULE_ROOT) \
		-rule 'pkg/=$(COVER_PKG_MIN)' -rule 'protocol/=$(COVER_PKG_MIN)' -rule 'sdk/=$(COVER_PKG_MIN)' \
		-rule 'services/*/internal/biz/=$(COVER_BIZ_MIN)' -rule 'apps/*/internal/biz/=$(COVER_BIZ_MIN)'

# 同时读取单元测试与集成测试（存在时）的覆盖率，只由集成测试覆盖的 data 层代码也能计入
.PHONY: cover-diff
cover-diff: private export GO := $(GO)
cover-diff: private export SUMMARY := $(SUMMARY)
cover-diff: $(TOOLS_BIN)/diffcover ## 变更行覆盖率门禁（相对 BASE 的 merge-base，≥ COVER_DIFF_MIN；合并单元与集成测试覆盖率；SUMMARY=文件 追加 Markdown 报告）
	@python3 -B scripts/integration.py cover-diff -base '$(BASE)' -dir "$(COVER_DIR)" -module-root $(MODULE_ROOT) \
		-min $(COVER_DIFF_MIN)

# 只接受命令行明确选择的模块，避免环境中的同名变量缩小验收范围。
.PHONY: test-integration
test-integration: private export GO := $(GO)
test-integration: ## 同机一次一轮全仓集成，模块按核数并行（IT_LANES=1 逐个执行）。开发可用 MODULES='pkg services/data'，CI 可用 SHARD=1/3
ifneq ($(filter environment,$(origin SHARD) $(origin MODULES)),)
	@echo "请清除环境中的 SHARD 和 MODULES，在 make 命令行指定分片" >&2; exit 1
endif
	@python3 -B scripts/integration.py

.PHONY: compare-integration
compare-integration: private export GO := $(GO)
compare-integration: ## 按需对照候选包的实际用例与语句块命中，全部相同才打印清单，不更新文件
	@python3 -B scripts/integration-compare.py

.PHONY: spike-tdengine
spike-tdengine: ## 技术验证④：TDengine STMT2 吞吐与语义（-tags spike，依赖 Docker，约 6 分钟；结果见 ADR-0019）
	@mkdir -p $(ROOT)/tmp
	@cd test && IOT_SPIKE_CLUSTER=$${IOT_SPIKE_CLUSTER:-1} IOT_SPIKE_REPORT=$${IOT_SPIKE_REPORT:-$(ROOT)/tmp/spike-tdengine.txt} \
		$(GO) test -count=1 -tags spike -timeout 60m -v ./spike/tdengine/... | grep -E '^(=== RUN|--- |ok|FAIL|PASS)|RESULT'

# 保留一个作业位置给单元测试，避免初始化覆盖率目录后长时间等待 lint 的多个子目标。
# 子 make 沿用外层 jobserver，工作区和 SDK 仍共用一次模块枚举。
ifneq ($(filter ci-unit,$(MAKECMDGOALS)),)
ifeq ($(filter ci ci-incremental,$(CI_RUN)),)
$(error 请使用 make test、make ci 或 make ci-incremental)
endif
ifneq ($(filter test cover-check cover-diff,$(MAKECMDGOALS)),)
$(error 请使用 make test cover-check cover-diff，不能与 ci-unit 混用)
endif
endif
.PHONY: ci-unit
ci-unit:
	@$(MAKE) test

# 互不依赖的检查并行执行，每个目标的输出在其结束时整体打印；覆盖率门禁读取 test 的结果，最后执行。
.PHONY: ci ci-incremental
ci: ## 本地提交检查（模型检查单独运行 make tla）
ci-incremental: ## 本地增量检查（允许 Go 测试缓存，不洗牌，最后一轮须 make ci）
ci ci-incremental:
	@if [[ $@ == ci-incremental ]]; then echo ">> 增量检查允许 Go 测试缓存，不洗牌。最后一轮须 make ci"; fi
	@$(MAKE) -j4 --output-sync=target CI_RUN=$@ ci-unit docs-lint lint test-third-party secrets test-scripts-local
	@$(MAKE) CI_RUN=$@ cover-check cover-diff

.PHONY: ci-e2e ci-e2e-clean
ci-e2e: ## GitHub 托管运行器上的 P1～P3 全栈验收（本地复现见 docs/ops/p1-e2e.md）
	@./scripts/ci-e2e.sh run

ci-e2e-clean: ## 回收本次 CI 作业创建的全栈环境
	@./scripts/ci-e2e.sh clean

##@ 技术验证

# 技术验证②：go-coap v3 自研 LwM2M 服务端与 Leshan demo client 互通（ADR-0021）。
# jar 从 Maven Central 下载到 tmp/ 并校验 sha256（不入库）；Leshan 跑在固定 tag 的 eclipse-temurin 容器中，
# 容器与网络带 project 标签 iot-spike-lwm2m，由 testcontainers 在用例结束时删除，退出时再按标签兜底清理。
LESHAN_VERSION   := 2.0.0-M18
LESHAN_SHA256    := 7519d31d94ef053aa9ccd269a12169b4d46f17cd7ffcdf1af437137114a59443
LESHAN_JAR_URL   := https://repo1.maven.org/maven2/org/eclipse/leshan/leshan-demo-client/$(LESHAN_VERSION)/leshan-demo-client-$(LESHAN_VERSION)-jar-with-dependencies.jar
SPIKE_LWM2M_DIR  := $(ROOT)/tmp/spike-lwm2m
SPIKE_LWM2M_PROJ := iot-spike-lwm2m
SPIKE_FLAGS      ?=

.PHONY: spike-lwm2m
spike-lwm2m: ## 技术验证②：LwM2M 服务端原型与 Leshan 互通（依赖 Docker 与 Maven Central；SPIKE_FLAGS=-v 输出详细日志）
	@mkdir -p $(SPIKE_LWM2M_DIR)
	@trap 'rm -rf $(SPIKE_LWM2M_DIR); \
		docker ps -aq --filter label=com.docker.compose.project=$(SPIKE_LWM2M_PROJ) | xargs -r docker rm -f >/dev/null; \
		docker network ls -q --filter label=com.docker.compose.project=$(SPIKE_LWM2M_PROJ) | xargs -r docker network rm >/dev/null' EXIT; \
	jar=$(SPIKE_LWM2M_DIR)/leshan-demo-client-$(LESHAN_VERSION).jar; \
	echo ">> 下载 leshan-demo-client $(LESHAN_VERSION)"; \
	curl -fsSL --retry 3 -o "$$jar" "$(LESHAN_JAR_URL)"; \
	echo "$(LESHAN_SHA256)  $$jar" | sha256sum -c --quiet -; \
	cd test && IOT_SPIKE_LWM2M_JAR="$$jar" $(GO) test -race -count=1 -tags spike $(SPIKE_FLAGS) ./spike/lwm2m/...

.PHONY: spike-gb28181
spike-gb28181: ## 技术验证③：GB28181 信令 + ZLMediaKit 点播端到端（Docker，结束后清理；KEEP=1 保留环境，RUN= 过滤用例）
	@./test/spike/gb28181/run.sh

# 技术验证①：mochi-mqtt v2.7.9 在 JetStream PubAck 之后回 PUBACK、跨节点踢线与 QoS1 下行回执（ADR-0020）。
# 容器（nats:2.15.4、valkey/valkey:8.1.11）带 project 标签 iot-spike-mqtt，由 testcontainers 删除，退出时再按标签兜底清理。
# 先以 -race 运行全部验证用例，再以非 -race 单独运行基准矩阵（-race 会扭曲吞吐）；结果表汇总到 tmp/ 后输出并删除。
SPIKE_MQTT_DIR   := $(ROOT)/tmp/spike-mqtt
SPIKE_MQTT_PROJ  := iot-spike-mqtt
SPIKE_MQTT_BENCH_SECONDS ?= 2

.PHONY: spike-mqtt
spike-mqtt: ## 技术验证①：mochi 同步提交 JetStream / 跨节点踢线 / 下行回执与基准（依赖 Docker；SPIKE_FLAGS=-v 输出详细日志）
	@mkdir -p $(SPIKE_MQTT_DIR)
	@trap 'rm -rf $(SPIKE_MQTT_DIR); \
		docker ps -aq --filter label=com.docker.compose.project=$(SPIKE_MQTT_PROJ) | xargs -r docker rm -f >/dev/null' EXIT; \
	report=$(SPIKE_MQTT_DIR)/report.md; \
	cd test; \
	echo ">> 技术验证用例（-race）"; \
	IOT_SPIKE_MQTT_REPORT="$$report" $(GO) test -race -count=1 -tags spike $(SPIKE_FLAGS) ./spike/mqtt/...; \
	echo ">> 基准矩阵（每格 $(SPIKE_MQTT_BENCH_SECONDS) 秒，非 -race）"; \
	IOT_SPIKE_MQTT_REPORT="$$report" IOT_SPIKE_MQTT_BENCH=1 IOT_SPIKE_MQTT_BENCH_SECONDS=$(SPIKE_MQTT_BENCH_SECONDS) \
		$(GO) test -count=1 -tags spike -run '^TestSpikeBenchmark$$' $(SPIKE_FLAGS) ./spike/mqtt/...; \
	echo ">> 结果汇总"; cat "$$report"

##@ 构建

.PHONY: build
build: ## 构建全部服务与应用二进制到 bin/（发布物；test/cmd/* 的示例服务不在其中）
	@mkdir -p $(BIN_DIR)
	@for m in $$(find services apps -mindepth 3 -maxdepth 3 -path '*/cmd/*' -type d 2>/dev/null); do \
		echo ">> build $$m"; CGO_ENABLED=0 $(GO) build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN_DIR)/ ./$$m; done

.PHONY: docker
docker: ## 构建服务 / 应用镜像（SVC=xxx 只构建单个；PLATFORMS、PUSH、IMAGE_REPO 见 scripts/docker-build.sh）
	@VERSION='$(VERSION)' COMMIT='$(COMMIT)' BUILD_TIME='$(BUILD_TIME)' ./scripts/docker-build.sh $(SVC)

.PHONY: iotctl
iotctl: ## 只构建 bin/iotctl
	@mkdir -p $(BIN_DIR)
	@CGO_ENABLED=0 $(GO) build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN_DIR)/iotctl ./apps/iotctl/cmd/iotctl

##@ 本地环境

$(COMPOSE_ENV):
	@cp $(COMPOSE_DIR)/.env.example $@
	@echo ">> 已由 .env.example 生成 $@（本地修改只改该文件，不要提交）"

.PHONY: env
env: $(COMPOSE_ENV) iotctl ## 生成 deploy/compose/.env（检查是否缺少 .env.example 中的新变量），并由它生成 compose secret 文件与本地密钥对
	@missing=$$(comm -23 <(grep -oE '^[A-Z0-9_]+=' $(COMPOSE_DIR)/.env.example | sort -u) \
		<(grep -oE '^[A-Z0-9_]+=' $(COMPOSE_ENV) | sort -u) | tr -d '=' | tr '\n' ' '); \
	if [ -n "$$missing" ]; then echo "✗ $(COMPOSE_ENV) 缺少变量：$$missing（参照 .env.example 补充）"; exit 1; fi
	@umask 077; mkdir -p $(COMPOSE_SECRETS); set -a; . ./$(COMPOSE_ENV); set +a; \
	for pair in $(COMPOSE_SECRET_VARS); do \
		file=$${pair%%=*}; var=$${pair#*=}; \
		if [ -z "$${!var:-}" ]; then echo "✗ $(COMPOSE_ENV) 中 $$var 为空"; exit 1; fi; \
		printf '%s' "$${!var}" >$(COMPOSE_SECRETS)/$$file; chmod 0644 $(COMPOSE_SECRETS)/$$file; \
	done
	@set -a; . ./$(COMPOSE_ENV); set +a; $(COMPOSE_DIR)/init-data-plane.sh "$(COMPOSE_SECRETS)"
	@set -a; . ./$(COMPOSE_ENV); set +a; $(COMPOSE_DIR)/init-p3.sh "$(COMPOSE_SECRETS)/p3"
	@$(COMPOSE_DIR)/init-purge.sh "$(COMPOSE_SECRETS)"
	@$(COMPOSE_DIR)/init-p4.sh "$(COMPOSE_SECRETS)/p4"
	@$(COMPOSE_DIR)/init-mqtt.sh "$(COMPOSE_SECRETS)"
	@umask 077; mkdir -p $(COMPOSE_SECRETS)/keys; \
	for kid in $(COMPOSE_KEY_IDS); do \
		if [ -f $(COMPOSE_SECRETS)/keys/$$kid.key ] && [ -f $(COMPOSE_SECRETS)/keys/$$kid.pub ]; then continue; fi; \
		echo ">> 生成本地密钥对 $$kid"; $(BIN_DIR)/iotctl jwt keypair --dir $(COMPOSE_SECRETS)/keys --kid $$kid; \
	done; \
	for kid in $(COMPOSE_KEY_IDS); do chmod 0644 $(COMPOSE_SECRETS)/keys/$$kid.key $(COMPOSE_SECRETS)/keys/$$kid.pub; done
	@$(COMPOSE_DIR)/init-pki.sh $(BIN_DIR)/iotctl $(COMPOSE_SECRETS)/pki
	@$(COMPOSE_DIR)/register-dev-secrets.sh "$(COMPOSE_SECRETS)"

.PHONY: docker-demo
docker-demo: env ## 构建 demo profile 的镜像（标签为 .env 中的 COMPOSE_PROJECT_NAME，多套环境互不覆盖）
	@set -a; . ./$(COMPOSE_ENV); set +a; \
	IMAGE_TAG="$${COMPOSE_PROJECT_NAME:-starling}" VERSION='$(VERSION)' COMMIT='$(COMMIT)' BUILD_TIME='$(BUILD_TIME)' \
		./scripts/docker-build.sh $(DEMO_IMAGES)

.PHONY: up
up: env docker-demo ## 启动本地全栈（infra + observability + demo）、等待全部服务 healthy 并执行初始化
	$(call compose_up,--profile infra --profile observability --profile demo)

.PHONY: up-infra
up-infra: env ## 只启动数据与中间件（infra profile）
	$(call compose_up,--profile infra)

.PHONY: up-obs
up-obs: env ## 只启动可观测性栈（observability profile）
	$(call compose_up,--profile observability)

.PHONY: down
down: env ## 停止并删除本地全栈容器（保留数据卷）
	$(COMPOSE_ALL) down --remove-orphans

.PHONY: ps
ps: env ## 查看本地全栈状态
	$(COMPOSE_ALL) ps -a

.PHONY: logs
logs: env ## 跟踪本地全栈日志（S=服务名，可多个）
	$(COMPOSE_ALL) logs -f --tail=200 $(S)

.PHONY: clean-data
clean-data: env ## 删除本地全栈容器与全部数据卷（需 CONFIRM=1）
	@if [ "$(CONFIRM)" != "1" ]; then echo "✗ 将删除全部本地数据卷，确认请执行：make clean-data CONFIRM=1"; exit 1; fi
	$(COMPOSE_ALL) down -v --remove-orphans

.PHONY: smoke
smoke: env ## 本地全栈冒烟验证（账号权限、存储、可观测性链路）
	@COMPOSE="$(COMPOSE)" ENV_FILE="$(COMPOSE_ENV)" $(COMPOSE_DIR)/smoke.sh

.PHONY: verify-obs
verify-obs: env ## 验证示例服务的指标 exemplar → Tempo 追踪 → Loki 日志关联与 Grafana 数据源关联配置（需先 make up）
	@ENV_FILE="$(COMPOSE_ENV)" ./scripts/verify-observability.sh

.PHONY: verify-obs-p3
verify-obs-p3: ## 由受控业务追踪与消息标识核对 P3 观测关联
	@ENV_FILE="$(COMPOSE_ENV)" ./scripts/verify-observability-p3.sh

# 本地全栈的连接参数：读取 $(COMPOSE_ENV)，宿主地址固定为 127.0.0.1（IOT_BIND_ADDR 为 0.0.0.0 时同样可达）
LOCAL_HOST := 127.0.0.1
# 拥有 PostgreSQL 库的服务（与 deploy/postgres/initdb/10-iot-databases.sh 一致）
PG_SERVICES := iam,product,device,pki,command,scheduler,rule,alarm,notify,ota,data,asset,edge,video
IOTCTL_CONFIG ?= configs/iotctl/dev.yaml
SEED_FLAGS ?=
E2E_FLAGS ?=

.PHONY: partitions
partitions: env ## 本地检查并维护未来月份分区（需先 make up）
	@for svc in rule alarm notify scheduler; do \
		$(COMPOSE) --profile infra --profile demo --profile tools run --rm --no-TTY "$$svc-partitions" || exit 1; \
	done

.PHONY: seed
seed: env iotctl ## 初始化本地全栈的 TDengine 库、执行种子步骤（iotctl；SEED_FLAGS 透传给 seed run），再写入 iam、product 与 device 演示数据（需先 make up）
	@set -a; . ./$(COMPOSE_ENV); set +a; \
	export IOT_IOTCTL_TDENGINE__ENDPOINTS="$(LOCAL_HOST):$${IOT_TDENGINE_REST_PORT}" \
		IOT_IOTCTL_TDENGINE__PASSWORD="$${IOT_TDENGINE_ROOT_PASSWORD}"; \
	$(BIN_DIR)/iotctl -c $(IOTCTL_CONFIG) tdengine init && \
	$(BIN_DIR)/iotctl -c $(IOTCTL_CONFIG) seed run $(SEED_FLAGS)
	@echo ">> iam seed demo（演示租户 demo 与用户 admin、viewer，口令为 .env 中的 IOT_IAM_SEED_PASSWORD）"
	@$(COMPOSE) --profile infra --profile demo --profile tools run --rm --no-TTY iam-seed
	@echo ">> iam seed demo（P3 订阅验收租户，密钥沿用演示口令）"
	@$(COMPOSE) --profile infra --profile demo --profile tools run --rm --no-TTY iam-seed \
		seed demo --tenant-code p3subscriber --tenant-id 019ba570-0000-7000-8000-000000000001 --password-file /run/secrets/iam_seed_password
	@echo ">> product 演示产品（经 apigw 以 demo 租户管理员创建，product 设计 §20 Q7）"
	@ENV_FILE="$(COMPOSE_ENV)" $(COMPOSE_DIR)/seed-product.sh
	@echo ">> device seed demo（演示水泵设备）"
	@ENV_FILE="$(COMPOSE_ENV)" $(COMPOSE_DIR)/seed-device.sh

# iam、product、device 与 pki 的北向用例经 apigw 访问；平台租户的验证码
# 恒为 ALWAYS，平台超级管理员的访问令牌由测试以本地用户令牌签名密钥 iamdev1 签发（IOT_E2E_IAM_JWT_KEY_FILE），demo 租户
# 用户需先 make seed；product 的内部接口由测试以下游服务的本地密钥（IOT_E2E_KEYS_DIR 下的 devicedev1、datadev1）签发
# 服务令牌，经 product 的 gRPC 端口（IOT_E2E_PRODUCT_GRPC_ADDR）调用
.PHONY: e2e
e2e: env ## 隔离环境全栈验收（需先 make up 和 make seed，末项会注入截断事件并留下处理证明缺口）
	@set -a; . ./$(COMPOSE_ENV); set +a; h=$(LOCAL_HOST); \
	export IOT_E2E_HOST="$$h" IOT_E2E_PG_PORT="$${IOT_PG_PORT}" IOT_E2E_PG_APP_PASSWORD="$${IOT_PG_APP_PASSWORD}" \
		IOT_E2E_PG_SERVICES="$(PG_SERVICES)" \
		IOT_E2E_VALKEY_PORT="$${IOT_VALKEY_PORT}" IOT_E2E_VALKEY_PASSWORD="$${IOT_VALKEY_PASSWORD}" \
		IOT_E2E_NATS_PORT="$${IOT_NATS_PORT}" IOT_E2E_NATS_USER=iotctl IOT_E2E_NATS_PASSWORD="$${IOT_NATS_IOTCTL_PASSWORD}" \
		IOT_E2E_TDENGINE_PORT="$${IOT_TDENGINE_REST_PORT}" IOT_E2E_TDENGINE_USER=iot_reader \
		IOT_E2E_TDENGINE_PASSWORD="$${IOT_TDENGINE_READER_PASSWORD}" \
		IOT_E2E_ZLM_PORT="$${IOT_ZLM_HTTP_PORT}" IOT_E2E_ZLM_SECRET="$${IOT_ZLM_SECRET}" \
		IOT_E2E_DEMO_URL="http://$$h:$${IOT_DEMO_HTTP_PORT}" IOT_E2E_DEMO_TOKEN="$${IOT_DEMO_API_TOKEN}" \
		IOT_E2E_APIGW_URL="http://$$h:$${IOT_APIGW_HTTP_PORT}" IOT_E2E_IAM_SEED_PASSWORD="$${IOT_IAM_SEED_PASSWORD}" \
		IOT_E2E_APIGW_ADMIN_URL="http://$$h:$${IOT_APIGW_ADMIN_PORT}" \
		IOT_E2E_IAM_GRPC_ADDR="$$h:$${IOT_IAM_GRPC_PORT}" IOT_E2E_IAM_JWT_KEY_FILE="$(CURDIR)/$(COMPOSE_SECRETS)/keys/iamdev1.key" \
		IOT_E2E_KEYS_DIR="$(CURDIR)/$(COMPOSE_SECRETS)/keys" IOT_E2E_PRODUCT_GRPC_ADDR="$$h:$${IOT_PRODUCT_GRPC_PORT}" \
		IOT_E2E_DEVICE_GRPC_ADDR="$$h:$${IOT_DEVICE_GRPC_PORT}" IOT_E2E_PKI_GRPC_ADDR="$$h:$${IOT_PKI_GRPC_PORT}" \
		IOT_E2E_PKI_TRUST_FILE="$(CURDIR)/$(COMPOSE_SECRETS)/pki/ca/trust-bundle.pem" IOT_E2E_S3_ENDPOINT="http://$$h:$${IOT_S3_PORT}" \
		IOT_E2E_MQTT_TRUST_FILE="$(CURDIR)/$(COMPOSE_SECRETS)/mqtt/trust.pem" \
		IOT_E2E_PUSH_URL="http://$$h:$${IOT_PUSH_HTTP_PORT}" \
		IOT_E2E_CONNECTOR1_MQTT_PORT="$${IOT_CONNECTOR1_MQTT_PORT}" IOT_E2E_CONNECTOR1_MQTTS_PORT="$${IOT_CONNECTOR1_MQTTS_PORT}" \
		IOT_E2E_CONNECTOR1_WS_PORT="$${IOT_CONNECTOR1_WS_PORT}" IOT_E2E_CONNECTOR1_WSS_PORT="$${IOT_CONNECTOR1_WSS_PORT}" \
		IOT_E2E_CONNECTOR2_MQTT_PORT="$${IOT_CONNECTOR2_MQTT_PORT}" IOT_E2E_CONNECTOR2_MQTTS_PORT="$${IOT_CONNECTOR2_MQTTS_PORT}" \
		IOT_E2E_CONNECTOR2_WS_PORT="$${IOT_CONNECTOR2_WS_PORT}" IOT_E2E_CONNECTOR2_WSS_PORT="$${IOT_CONNECTOR2_WSS_PORT}" \
		IOT_E2E_SCHEDULER_GRPC_ADDR="$$h:$${IOT_SCHEDULER_GRPC_PORT}" \
		IOT_E2E_COMMAND_GRPC_ADDR="$$h:$${IOT_COMMAND_GRPC_PORT}" \
		IOT_E2E_PROCESSOR_GRPC_ADDR="$$h:$${IOT_PROCESSOR_GRPC_PORT}" \
		IOT_E2E_DATA_API_GRPC_ADDR="$$h:$${IOT_DATA_API_GRPC_PORT}" \
		IOT_E2E_CONNECTOR1_GRPC_ADDR="$$h:$${IOT_CONNECTOR1_GRPC_PORT}" \
		IOT_E2E_CONNECTOR2_GRPC_ADDR="$$h:$${IOT_CONNECTOR2_GRPC_PORT}" \
		IOT_E2E_SCRIPT_P0_GRPC_ADDR="$$h:$${IOT_SCRIPT_P0_GRPC_PORT}" \
		IOT_E2E_SCRIPT_P1_GRPC_ADDR="$$h:$${IOT_SCRIPT_P1_GRPC_PORT}" \
		IOT_E2E_RULE_SUB_TENANT_ID=019ba570-0000-7000-8000-000000000001 IOT_E2E_RULE_SUB_TENANT_CODE=p3subscriber \
		IOT_E2E_RULE_GRPC_ADDR="$$h:$${IOT_RULE_EVAL_GRPC_PORT}" IOT_E2E_RULE_WS_URL="wss://$$h:$${IOT_LOCAL_HTTPS_PORT}" \
		IOT_E2E_RULE_HTTPS_URL="https://$$h:$${IOT_LOCAL_HTTPS_PORT}" IOT_E2E_RULE_CA_CERT="$(CURDIR)/$(COMPOSE_SECRETS)/p3/tls/ca.crt" \
		IOT_E2E_ALARM_GRPC_ADDR="$$h:$${IOT_ALARM_GRPC_PORT}" IOT_E2E_NOTIFY_GRPC_ADDR="$$h:$${IOT_NOTIFY_API_GRPC_PORT}" \
		IOT_E2E_SCRIPT_R0_GRPC_ADDR="$$h:$${IOT_SCRIPT_R0_GRPC_PORT}" \
		IOT_E2E_HTTP_CHECKS="ota=http://$$h:$${IOT_OTA_ADMIN_PORT}/readyz,iam-egress=http://$$h:$${IOT_IAM_EGRESS_ADMIN_PORT}/readyz,s3=http://$$h:$${IOT_S3_PORT}/healthz,nats-jetstream=http://$$h:$${IOT_NATS_MONITOR_PORT}/healthz?js-enabled-only=true,prometheus=http://$$h:$${IOT_PROMETHEUS_PORT}/-/ready,alertmanager=http://$$h:$${IOT_ALERTMANAGER_PORT}/-/ready,loki=http://$$h:$${IOT_LOKI_PORT}/ready,tempo=http://$$h:$${IOT_TEMPO_PORT}/ready,grafana=http://$$h:$${IOT_GRAFANA_PORT}/api/health,obsdemo=http://$$h:$${IOT_DEMO_ADMIN_PORT}/readyz,iam=http://$$h:$${IOT_IAM_ADMIN_PORT}/readyz,product=http://$$h:$${IOT_PRODUCT_ADMIN_PORT}/readyz,device=http://$$h:$${IOT_DEVICE_ADMIN_PORT}/readyz,pki=http://$$h:$${IOT_PKI_ADMIN_PORT}/readyz,apigw=http://$$h:$${IOT_APIGW_ADMIN_PORT}/readyz,scheduler=http://$$h:$${IOT_SCHEDULER_ADMIN_PORT}/readyz,script-p0=http://$$h:$${IOT_SCRIPT_P0_ADMIN_PORT}/readyz,script-p1=http://$$h:$${IOT_SCRIPT_P1_ADMIN_PORT}/readyz,processor=http://$$h:$${IOT_PROCESSOR_ADMIN_PORT}/readyz,command=http://$$h:$${IOT_COMMAND_ADMIN_PORT}/readyz,data-api=http://$$h:$${IOT_DATA_API_ADMIN_PORT}/readyz,data-writer=http://$$h:$${IOT_DATA_WRITER_ADMIN_PORT}/readyz,connector-1=http://$$h:$${IOT_CONNECTOR1_ADMIN_PORT}/readyz,connector-2=http://$$h:$${IOT_CONNECTOR2_ADMIN_PORT}/readyz,push=http://$$h:$${IOT_PUSH_ADMIN_PORT}/readyz,rule-eval=http://$$h:$${IOT_RULE_EVAL_ADMIN_PORT}/readyz,rule-sink-default=http://$$h:$${IOT_RULE_SINK_DEFAULT_ADMIN_PORT}/readyz,alarm=http://$$h:$${IOT_ALARM_ADMIN_PORT}/readyz,notify-api=http://$$h:$${IOT_NOTIFY_API_ADMIN_PORT}/readyz,notify-egress=http://$$h:$${IOT_NOTIFY_EGRESS_ADMIN_PORT}/readyz,script-r0=http://$$h:$${IOT_SCRIPT_R0_ADMIN_PORT}/readyz"; \
	cd test && GO="$(GO)" ./e2e/run.sh -race -count=1 -tags e2e -timeout=30m $(E2E_FLAGS)

##@ 本地压测

.PHONY: load-up load load-down load-clean
load-up: $(COMPOSE_ENV) ## 启动独立的三副本压测环境（须先停止日常环境）
	@test/load/pipeline/environment.sh check
	@$(MAKE) --no-print-directory env
	@set -a; . ./$(COMPOSE_ENV); set +a; \
	IMAGE_TAG="$${IOT_LOAD_PROJECT:-starling-load}" VERSION='$(VERSION)' COMMIT='$(COMMIT)' BUILD_TIME='$(BUILD_TIME)' \
		./scripts/docker-build.sh $(DEMO_IMAGES)
	@IOT_LOAD_TIMEOUT="$(UP_TIMEOUT)" IOT_LOAD_INIT_SERVICES="" \
		test/load/pipeline/environment.sh up

load: $(COMPOSE_ENV) ## 执行本机压测与故障注入（SCENARIO=smoke 使用日常环境）
	@mkdir -p $(BIN_DIR)
	@CGO_ENABLED=0 $(GO) build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN_DIR)/simulator ./apps/simulator/cmd/simulator
	@GO="$(GO)" test/load/pipeline/environment.sh run

load-down: $(COMPOSE_ENV) ## 停止压测项目并保留其数据卷
	@test/load/pipeline/environment.sh down

load-clean: $(COMPOSE_ENV) ## 清理压测卷、tmp/load/ 和演示租户的 smoke 应用密钥
	@GO="$(GO)" test/load/pipeline/environment.sh clean

##@ 改动记录

.PHONY: next-change-id
next-change-id: ## 输出下一个改动记录编号（统计全部 worktree 与本地分支）
	@./scripts/next-change-id.sh

.PHONY: changes
changes: ## 列出全部改动记录
	@ls -1 docs/[0-9][0-9][0-9][0-9]-*.md

##@ 变更日志

.PHONY: changelog
changelog: tools ## 用 git-cliff 生成 [Unreleased] 草稿（TAG=vX.Y.Z 时按该版本命名），人工校对后写入 CHANGELOG.md
	@RUST_LOG=warn git-cliff --config cliff.toml --unreleased $(if $(TAG),--tag '$(TAG)') --output $(CHANGELOG_DRAFT)
	@cat $(CHANGELOG_DRAFT)
	@echo ">> 草稿已写入 $(CHANGELOG_DRAFT)，校对后按 Keep a Changelog 格式合并到 CHANGELOG.md"

.PHONY: release-notes
release-notes: tools ## 用 git-cliff 生成最新 tag 的发布说明到 RELEASE_NOTES（release 工作流使用）
	@mkdir -p $(dir $(RELEASE_NOTES))
	@RUST_LOG=warn git-cliff --config cliff.toml --latest --strip all --output $(RELEASE_NOTES)
	@echo ">> 发布说明已写入 $(RELEASE_NOTES)"

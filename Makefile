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
MODULE_ROOT := github.com/dengxinlin/iot-platform
CACHE_DIR   := $(ROOT)/.cache
TOOLS_BIN   := $(CACHE_DIR)/tools/bin
COVER_DIR   := $(CACHE_DIR)/cover
BIN_DIR     := $(ROOT)/bin
export PATH := $(TOOLS_BIN):$(PATH)

# 工作区内全部模块的目录（绝对路径）
MODULE_DIRS = $(shell $(GO) list -m -f '{{.Dir}}' 2>/dev/null)

VERSION    ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT     ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
BUILD_TIME ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS    := -s -w \
	-X $(MODULE_ROOT)/pkg/buildinfo.Version=$(VERSION) \
	-X $(MODULE_ROOT)/pkg/buildinfo.Commit=$(COMMIT) \
	-X $(MODULE_ROOT)/pkg/buildinfo.BuildTime=$(BUILD_TIME)

# 覆盖率门禁（百分比）
COVER_PKG_MIN ?= 80
COVER_BIZ_MIN ?= 70

# 本地全栈（deploy/compose）：口令与端口来自 $(COMPOSE_ENV)，首次使用时由 .env.example 生成
COMPOSE_DIR := deploy/compose
COMPOSE_ENV := $(COMPOSE_DIR)/.env
COMPOSE     := docker compose --project-directory $(COMPOSE_DIR) -f $(COMPOSE_DIR)/docker-compose.yaml --env-file $(COMPOSE_ENV)
# 覆盖全部 profile，用于 down / ps / logs / clean-data（demo profile 落地后加入）
COMPOSE_ALL := $(COMPOSE) --profile infra --profile observability --profile tools
# make up 等待全部服务 healthy 的超时（秒）
UP_TIMEOUT  ?= 300
# 一次性初始化服务：docker compose up --wait 会把「已退出」视为失败，因此先等待常驻服务 healthy，再用 run 逐个执行
COMPOSE_INIT_SERVICES := tdengine-init s3-init

# compose_up 启动指定 profile（$(1)）的常驻服务并等待 healthy，然后执行其中的初始化服务（失败即中止）
define compose_up
	@services=$$($(COMPOSE) $(1) config --services | grep -vxF $(foreach s,$(COMPOSE_INIT_SERVICES),-e $(s))); \
	echo ">> 启动并等待 healthy：$$(echo $$services)"; \
	$(COMPOSE) $(1) up -d --wait --wait-timeout $(UP_TIMEOUT) $$services
	@for s in $$($(COMPOSE) $(1) config --services | grep -xF $(foreach s,$(COMPOSE_INIT_SERVICES),-e $(s))); do \
		echo ">> 初始化：$$s"; $(COMPOSE) $(1) run --rm --no-TTY $$s; done
endef

# 第三方工具（包路径 → 二进制名取路径最后一段）
TOOL_PKGS := \
	github.com/bufbuild/buf/cmd/buf \
	github.com/conventionalcommit/commitlint \
	github.com/evilmartians/lefthook/v2 \
	github.com/golangci/golangci-lint/v2/cmd/golangci-lint \
	github.com/google/go-licenses/v2 \
	github.com/googleapis/api-linter/v2/cmd/api-linter \
	github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-grpc-gateway \
	github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-openapiv2 \
	github.com/pressly/goose/v3/cmd/goose \
	github.com/sqlc-dev/sqlc/cmd/sqlc \
	github.com/zricethezav/gitleaks/v8 \
	go.uber.org/mock/mockgen \
	golang.org/x/tools/cmd/goimports \
	golang.org/x/vuln/cmd/govulncheck \
	google.golang.org/grpc/cmd/protoc-gen-go-grpc \
	google.golang.org/protobuf/cmd/protoc-gen-go \
	mvdan.cc/gofumpt
# 项目自研的开发工具（位于 tools/cmd/*）
OWN_TOOL_PKGS := ./cmd/...

##@ 帮助

.PHONY: help
help: ## 显示全部目标
	@awk 'BEGIN {FS = ":.*##"; printf "用法: make <目标>\n"} \
		/^[a-zA-Z0-9_.-]+:.*?##/ { printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2 } \
		/^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) }' $(MAKEFILE_LIST)

##@ 工具

$(TOOLS_BIN)/.stamp: tools/go.mod tools/go.sum $(shell find tools/cmd -name '*.go' 2>/dev/null)
	@mkdir -p $(TOOLS_BIN)
	@echo ">> 编译开发工具 -> $(TOOLS_BIN)"
	@cd tools && GOWORK=off $(GO) build -trimpath -o $(TOOLS_BIN)/ $(TOOL_PKGS)
	@if [ -d tools/cmd ]; then cd tools && GOWORK=off $(GO) build -trimpath -o $(TOOLS_BIN)/ $(OWN_TOOL_PKGS); fi
	@touch $@

.PHONY: tools
tools: $(TOOLS_BIN)/.stamp ## 编译全部开发工具到 .cache/tools/bin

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
generate: proto sqlc gogen ## 生成全部代码（proto / sqlc / go generate）

.PHONY: proto
proto: tools ## buf 生成 proto 代码（api 模块）
	@if compgen -G "api/proto/iot/*" >/dev/null; then cd api && buf generate; else echo ">> 暂无 proto，跳过"; fi

.PHONY: sqlc
sqlc: tools ## 生成 sqlc 代码（各模块中的 sqlc.yaml）
	@find services apps -name sqlc.yaml -not -path '*/node_modules/*' 2>/dev/null | while read -r f; do \
		echo ">> sqlc $$f"; (cd $$(dirname $$f) && sqlc generate); done

.PHONY: gogen
gogen: tools ## 各模块执行 go generate（mock 等）
	@for d in $(MODULE_DIRS); do (cd $$d && $(GO) generate ./...); done

##@ 质量门禁

.PHONY: fmt
fmt: tools ## 格式化（gofumpt + goimports）
	@for d in $(MODULE_DIRS); do (cd $$d && golangci-lint fmt ./...); done

.PHONY: lint
lint: lint-go lint-proto lint-arch ## 全部静态检查

.PHONY: lint-go
lint-go: tools ## golangci-lint（逐模块，含 tools 模块中的自研工具）
	@for d in $(MODULE_DIRS); do echo ">> golangci-lint $${d#$(ROOT)/}"; (cd $$d && golangci-lint run ./...); done
	@echo ">> golangci-lint tools"; cd tools && GOWORK=off golangci-lint run ./cmd/...

.PHONY: lint-proto
lint-proto: tools ## buf lint / format / api-linter（Google AIP）检查
	@if compgen -G "api/proto/iot/*" >/dev/null; then \
		cd api && buf lint && buf format -d --exit-code && buf build -o $(CACHE_DIR)/api.binpb && \
		api-linter --config api-linter.yaml --descriptor-set-in $(CACHE_DIR)/api.binpb --proto-path proto \
			--set-exit-status $$(cd proto && find iot -name '*.proto' | sort) >$(CACHE_DIR)/api-linter.out \
			|| { cat $(CACHE_DIR)/api-linter.out; exit 1; }; \
	else echo ">> 暂无 proto，跳过"; fi

.PHONY: check-generated
check-generated: proto ## 检查生成代码与 proto 一致（CI 使用）
	@git diff --exit-code -- api/gen >/dev/null || { echo "✗ 生成代码与 proto 不一致，请执行 make proto 并提交"; exit 1; }
	@test -z "$$(git status --porcelain -- api/gen)" || { echo "✗ 存在未提交的生成文件，请执行 make proto 并提交"; exit 1; }
	@echo "✓ 生成代码与 proto 一致"

.PHONY: lint-breaking
lint-breaking: tools ## buf breaking（对比 main 分支）
	@if git rev-parse -q --verify main >/dev/null && compgen -G "api/proto/iot/*" >/dev/null; then \
		cd api && buf breaking --against '../.git#branch=main,subdir=api'; else echo ">> 无基线，跳过"; fi

.PHONY: lint-arch
lint-arch: tools ## 模块依赖与分层规则检查
	@archcheck -root $(ROOT)

.PHONY: docs-lint
docs-lint: ## 文档检查（markdownlint + Mermaid 渲染校验 + 改动记录命名）
	@npx --yes markdownlint-cli2@0.24.0
	@./scripts/check-mermaid.sh
	@./scripts/check-change-record.sh --names

.PHONY: secrets
secrets: tools ## 密钥泄露扫描（gitleaks）
	@gitleaks dir . --no-banner --redact

.PHONY: vuln
vuln: tools ## 漏洞扫描（govulncheck，逐模块）
	@for d in $(MODULE_DIRS); do (cd $$d && govulncheck ./...); done

.PHONY: license-check
license-check: tools ## 依赖许可证检查
	@for d in $(MODULE_DIRS); do (cd $$d && go-licenses check ./... \
		--disallowed_types=forbidden,restricted --ignore $(MODULE_ROOT)); done

##@ 测试

.PHONY: test
test: ## 单元测试（-race -shuffle，逐模块，输出覆盖率）
	@mkdir -p $(COVER_DIR)
	@for d in $(MODULE_DIRS); do \
		name=$$(echo $${d#$(ROOT)/} | tr '/' '_'); echo ">> test $${d#$(ROOT)/}"; \
		(cd $$d && $(GO) test -race -shuffle=on -count=1 -covermode=atomic \
			-coverprofile=$(COVER_DIR)/$$name.out ./...); done
	@echo ">> test tools"; cd tools && GOWORK=off $(GO) test -race -count=1 ./cmd/...

.PHONY: cover-check
cover-check: tools ## 覆盖率门禁（pkg ≥ COVER_PKG_MIN，biz ≥ COVER_BIZ_MIN）
	@covercheck -dir $(COVER_DIR) -module-root $(MODULE_ROOT) \
		-rule 'pkg/=$(COVER_PKG_MIN)' -rule 'protocol/=$(COVER_PKG_MIN)' -rule '/internal/biz/=$(COVER_BIZ_MIN)'

.PHONY: test-integration
test-integration: ## 集成测试（-tags integration，依赖 Docker）
	@for d in $(MODULE_DIRS); do (cd $$d && $(GO) test -race -count=1 -tags integration ./...); done

.PHONY: ci
ci: lint docs-lint test cover-check secrets ## 本地等价 CI 门禁（提交前必跑）

##@ 构建

.PHONY: build
build: ## 构建全部服务与应用二进制到 bin/
	@mkdir -p $(BIN_DIR)
	@for m in $$(find services apps -mindepth 3 -maxdepth 3 -path '*/cmd/*' -type d 2>/dev/null); do \
		echo ">> build $$m"; CGO_ENABLED=0 $(GO) build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN_DIR)/ ./$$m; done

.PHONY: docker
docker: ## 构建全部服务镜像（SVC=xxx 只构建单个）
	@./scripts/docker-build.sh $(SVC)

##@ 本地环境

$(COMPOSE_ENV):
	@cp $(COMPOSE_DIR)/.env.example $@
	@echo ">> 已由 .env.example 生成 $@（本地修改只改该文件，不要提交）"

.PHONY: env
env: $(COMPOSE_ENV) ## 生成本地环境变量文件 deploy/compose/.env，并检查是否缺少 .env.example 中的新变量
	@missing=$$(comm -23 <(grep -oE '^[A-Z0-9_]+=' $(COMPOSE_DIR)/.env.example | sort -u) \
		<(grep -oE '^[A-Z0-9_]+=' $(COMPOSE_ENV) | sort -u) | tr -d '=' | tr '\n' ' '); \
	if [ -n "$$missing" ]; then echo "✗ $(COMPOSE_ENV) 缺少变量：$$missing（参照 .env.example 补充）"; exit 1; fi

.PHONY: up
up: env ## 启动本地全栈（infra + observability）、等待全部服务 healthy 并执行初始化
	$(call compose_up,--profile infra --profile observability)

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

##@ 改动记录

.PHONY: next-change-id
next-change-id: ## 输出下一个改动记录编号
	@./scripts/next-change-id.sh

.PHONY: changes
changes: ## 列出全部改动记录
	@ls -1 docs/[0-9][0-9][0-9][0-9]-*.md

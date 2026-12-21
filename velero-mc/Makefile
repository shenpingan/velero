# Run from anywhere: make -C velero-mc <target>
ROOT    := $(abspath ..)
BINARY  := velero-mc
CLI     := velero-mcctl
IMAGE   ?= velero-mc:latest
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X github.com/velero-io/velero/pkg/multicluster/version.Version=$(VERSION)
KUBECONFIG ?= $(HOME)/.kube/config

.PHONY: build test vet fmt docker-build deploy undeploy run-local

build:
	cd $(ROOT) && CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/$(BINARY) ./cmd/velero-mc
	cd $(ROOT) && CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/$(CLI) ./cmd/velero-mcctl

test:
	cd $(ROOT) && go test ./pkg/multicluster/... ./cmd/velero-mc/... ./cmd/velero-mcctl/...

vet:
	cd $(ROOT) && go vet ./pkg/multicluster/... ./cmd/velero-mc/... ./cmd/velero-mcctl/...

fmt:
	cd $(ROOT) && gofmt -w cmd/velero-mc cmd/velero-mcctl pkg/multicluster

docker-build:
	cd $(ROOT) && docker build -f velero-mc/Dockerfile --build-arg VERSION=$(VERSION) -t $(IMAGE) .

deploy:
	kubectl apply -k $(CURDIR)/deploy
	kubectl -n velero rollout status deployment/velero-mc

undeploy:
	kubectl delete -k $(CURDIR)/deploy --ignore-not-found

run-local:
	cd $(ROOT) && go run ./cmd/velero-mc --kubeconfig=$(KUBECONFIG) --namespace=velero --log-level=debug

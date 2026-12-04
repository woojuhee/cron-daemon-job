IMAGE ?= registry.example.com/platform/cron-daemon-job:v0.6.0

.PHONY: test build docker-build manifests install sample alert-adapter

test:
	go test ./...

build:
	CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o bin/cdj ./cmd/cdj

docker-build:
	docker build -t $(IMAGE) .

manifests:
	@cat config/manager/namespace.yaml > config/install.yaml
	@printf '\n---\n' >> config/install.yaml
	@cat config/crd/crondaemonjob.yaml >> config/install.yaml
	@printf '\n---\n' >> config/install.yaml
	@cat config/crd/crondaemonrun.yaml >> config/install.yaml
	@printf '\n---\n' >> config/install.yaml
	@cat config/rbac/rbac.yaml >> config/install.yaml
	@printf '\n---\n' >> config/install.yaml
	@sed 's#REGISTRY/cron-daemon-job:v0.6.0#$(IMAGE)#g' config/manager/deployment.yaml >> config/install.yaml

install: manifests
	kubectl apply -f config/install.yaml

sample:
	kubectl apply -f config/samples/busybox-basic.yaml

alert-adapter:
	@sed 's#REGISTRY/cron-daemon-job:v0.6.0#$(IMAGE)#g' config/alertmanager/adapter.yaml | kubectl apply -f -

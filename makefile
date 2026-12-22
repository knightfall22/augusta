# START: creds
CONFIG_PATH=${HOME}/.augusta/

.PHONY: init
init: gencert

.PHONY: config-dir
config-dir:
	mkdir -p "${CONFIG_PATH}"

.PHONY: gencert
gencert: config-dir
	cfssl gencert \
		-initca certs/ca-csr.json | cfssljson -bare ca
# START: server
	cfssl gencert \
		-ca=ca.pem \
		-ca-key=ca-key.pem \
		-config=certs/ca-config.json \
		-profile=server \
		certs/server-csr.json | cfssljson -bare server
# END: server

# START: client
	cfssl gencert \
		-ca=ca.pem \
		-ca-key=ca-key.pem \
		-config=certs/ca-config.json \
		-profile=client \
		certs/client-csr.json | cfssljson -bare client
# END: client

	mv *.pem *.csr "${CONFIG_PATH}"

# END: creds

# START: begin
.PHONY: compile
compile:
	protoc internal/api/v1/*.proto \
		--go_out=. \
		--go-grpc_out=. \
		--go_opt=paths=source_relative \
		--go-grpc_opt=paths=source_relative \
		--proto_path=.

# END: begin
# START: images
SCHEDULER_IMG ?= augusta-scheduler:latest
KMS_IMG ?= augusta-kms:latest
WORKER_EXAMPLE_IMG ?= augusta-worker-example:latest

.PHONY: docker-scheduler
docker-scheduler:
	docker build --build-arg CMD=./cmd/scheduler -t $(SCHEDULER_IMG) .

.PHONY: docker-kms
docker-kms:
	docker build --build-arg CMD=./kms/cmd -t $(KMS_IMG) .

.PHONY: docker-images
docker-images: docker-scheduler docker-kms

# Example only: real workers are built from their own module.
.PHONY: docker-worker-example
docker-worker-example:
	docker build -f cmd/worker/Dockerfile -t $(WORKER_EXAMPLE_IMG) .
# END: images

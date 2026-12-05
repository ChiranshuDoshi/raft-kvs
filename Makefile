.PHONY: proto build test

proto:
	protoc --go_out=. --go_opt=module=github.com/ChiranshuDoshi/raft-kvs \
	       --go-grpc_out=. --go-grpc_opt=module=github.com/ChiranshuDoshi/raft-kvs \
	       proto/*.proto

build:
	go build -o bin/ ./...

test:
	go test ./...

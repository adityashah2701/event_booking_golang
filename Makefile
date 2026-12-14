include .env
export

.PHONY: up down run worker migrate-up sqlc test

up:
	docker compose up -d

down:
	docker compose down

run:
	go run ./cmd/api

worker:
	go run ./cmd/worker

migrate-up:
	goose -dir internals/database/migrations postgres "$(DB_URL)" up

sqlc:
	sqlc generate

test:
	go test -v -race ./...
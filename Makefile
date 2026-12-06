.PHONY: check demo crash-replay down

check:
	cargo fmt --all -- --check
	cargo clippy --all-targets --all-features -- -D warnings
	cargo test --all-features

demo:
	./scripts/demo.sh

crash-replay:
	./scripts/crash-replay.sh

down:
	docker compose down -v

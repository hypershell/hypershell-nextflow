# Use the Gradle wrapper by default; override with e.g. `make GRADLE=gradle ...`.
GRADLE ?= ./gradlew

# Source local, untracked settings (NPR_API_KEY) into the environment of the command that follows.
LOAD_ENV = set -a; [ -f .env ] && . ./.env; set +a;

.PHONY: assemble test test-bridge check install release clean

assemble:
	$(GRADLE) assemble

test:
	$(GRADLE) test

test-bridge:
	uv run pytest

check: test test-bridge

install:
	$(GRADLE) install

release:
	$(LOAD_ENV) $(GRADLE) releasePlugin

clean:
	$(GRADLE) clean

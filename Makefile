# Use the Gradle wrapper by default; override with e.g. `make GRADLE=gradle ...`.
GRADLE ?= ./gradlew

# Source local, untracked settings (NPR_API_KEY) into the environment of the command that follows.
LOAD_ENV = set -a; [ -f .env ] && . ./.env; set +a;

.PHONY: assemble test test-bridge check validate verify install release clean

assemble:
	$(GRADLE) assemble

test:
	$(GRADLE) test

test-bridge:
	uv run pytest

check: test test-bridge

# The validation pipeline, end to end, against a throwaway site (bin/throwaway.sh).
validate:
	bin/throwaway.sh sh -c 'nextflow run "$$REPO_ROOT/validation" -plugins "nf-hypershell@$$NF_HYPERSHELL_VERSION" -ansi-log false'

# The full gate: what the factory's verify runs.
verify: check validate

install:
	$(GRADLE) install

release:
	$(LOAD_ENV) $(GRADLE) releasePlugin

clean:
	$(GRADLE) clean

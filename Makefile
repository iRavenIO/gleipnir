.PHONY: build check test itest proof openapi

VERSION ?= 0.0.0

# The tests of what keeps a run from starting twice. They run on the stand-in and on the real database.
PLACEMENTS = ^Test(Take|Placed|PlaceInside|Restored|MemberRuns|Speak_One|Writes|AskStop|Follow_RunsOf|Follow_AnotherNumber|Follow_PlacedTooLate|MoveOld|Child|Create_AParent|Stop_TakesTheChildren|Follow_ChildrenEnd)

build:
	go build ./...
	go build -ldflags "-X github.com/iRavenIO/odin/pkg/version.Release=$(VERSION)" -o bin/gleipnir ./cmd/gleipnir

check:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "not formatted:"; echo "$$out"; exit 1; fi
	go vet ./...
	go vet -tags=integration,fakeplace ./...
	staticcheck ./...
	staticcheck -tags=integration,fakeplace ./...

test:
	go test ./...
	go test -tags=fakeplace ./...

itest:
	go test -v -timeout 30m -tags=integration,fakeplace ./...
	@echo "The rules of the placements again, on the real rqlite:"
	GLEIPNIR_TEST_RQLITE=1 go test -v -count=1 -p 1 -timeout 30m -tags=integration -run '$(PLACEMENTS)' ./internal/store ./internal/api ./internal/follow

# A cluster of kind with the programs of the base. It needs an arm64 machine with Docker.
proof:
	test/proof/proof.sh

openapi:
	go test -run OpenAPI ./...

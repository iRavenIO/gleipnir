# Gleipnir

The runner of Odin: a closed box on Kubernetes that will take a folder, a program, an agent or a workflow, run it, and give back the changes.

**This is the beginning. Nothing here closes a program in yet, and there is no release.** The program has its API and drives a run from the queue to its end, but only in a stand-in place for tests.

| Works | Not built |
|---|---|
| Create, list, read and stop a run of one command; its events with the output, up to 1 MiB; a time limit; a cause for every end | The closed box on Kubernetes, folders in and changes out, keys, agents, workflows, the chart |

## What it will do

- Run the work on a copy of the folder.
- Send all traffic through a gateway that knows the rules and keeps the keys out of the box.
- Show the changes, so that a person decides what is taken over.
- Offer two levels: an ordinary pod, which shares the kernel of the node, and a small virtual machine of its own where the cluster supports it.

The pattern comes from [Aviary](https://github.com/iRavenIO/aviary), which does this on a Mac.

## Build and test

You need Go 1.27, and for `make itest` the development stack of [`odin`](https://github.com/iRavenIO/odin), cloned beside this folder and started with `dev/up.sh`.

```sh
make build    # bin/gleipnir
make check    # format, vet and staticcheck
make test     # the unit tests
make itest    # the tests against the development stack
```

## Run

```sh
gleipnir migrate    # makes the tables, then ends
gleipnir api        # answers the routes
gleipnir follow     # takes runs from the queue and drives them to their end
```

Each command needs `ODIN_NAME`, `ODIN_BASE_URL`, `ODIN_TENANT_ID`, `ODIN_GLEIPNIR_DB_URL` and `ODIN_CACHE_URL`. `follow` also needs `GLEIPNIR_PLACE`, the kind of the place where runs happen. The only kind today is `fake`: it runs a command as an ordinary process of the machine and **closes nothing in**. It is only in a program built with `-tags fakeplace`; every other program refuses to start with it.

Optional: `ODIN_HTTP_ADDR` (`:8080`), `ODIN_INTERNAL_ADDR` (`:8081`: `/healthz`, `/readyz`, `/metrics`), `ODIN_TRUSTED_PROXIES` (1), `ODIN_LOG_LEVEL=debug`.

The routes are in [`openapi.yaml`](openapi.yaml). A user with the role `admin` or `owner` may call them, and so may a key with the scopes `gleipnir.run.create`, `.read` and `.control`; a key that acts for a user needs that role of the user too. Each reaches only their own runs. The runs of a key that acts for nobody belong to the key.

## Part of Odin

Odin is a back end for AI agents that you run yourself: sign-in, a gateway to models, traces, and encrypted data for each person. Those parts work today. See [odin.iraven.io](https://odin.iraven.io). The charts are in [`asgard`](https://github.com/iRavenIO/asgard).

The parts of Odin have names from the old stories of the North. Gleipnir is the fetter that holds the wolf Fenrir, thin as a ribbon and stronger than chains of iron.

## Licence

Apache License 2.0. See [LICENSE](LICENSE).

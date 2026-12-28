# Gleipnir

The runner of Odin: a closed box on Kubernetes that will take a folder, a program, an agent or a workflow, run it, and give back the changes.

**This is the beginning. Nothing here closes a program in yet, and there is no release.** The program has its API and drives a run from the queue to its end, but only in a stand-in place for tests.

| Works | Not built |
|---|---|
| Create, list, read and stop a run of one command; a folder in, the changes out as a patch, and named outputs; its events with the output, up to 64 MiB; a time limit; a cause for every end; a set of runs for a folder with a workflow, with one report | The closed box on Kubernetes, keys, agents, images of adapters, the chart |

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

Each command needs `ODIN_NAME`, `ODIN_BASE_URL`, `ODIN_TENANT_ID`, `ODIN_GLEIPNIR_DB_URL` and `ODIN_CACHE_URL`. `follow` also needs `GLEIPNIR_PLACE`, the kind of the place where runs happen. The only kind today is `fake`: it runs a command as an ordinary process of the machine and **closes nothing in**. It is only in a program built with `-tags fakeplace`; every other program refuses to start with it. For `fake`, `GLEIPNIR_ADAPTERS` can name a folder that holds a folder of programs for each adapter, like [`test/proof/adapter`](test/proof/adapter).

`api` and `follow` also need `ODIN_QUEUE_URL`, `ODIN_KEYSERVICE_URL`, and `ODIN_KEYSERVICE_ROLE` or `ODIN_KEYSERVICE_TOKEN_FILE`. With them they read the settings of the installation, which name the object store, and are not ready before.

Optional: `ODIN_HTTP_ADDR` (`:8080`), `ODIN_INTERNAL_ADDR` (`:8081`: `/healthz`, `/readyz`, `/metrics`), `ODIN_TRUSTED_PROXIES` (1), `ODIN_LOG_LEVEL=debug`.

The routes are in [`openapi.yaml`](openapi.yaml). A user with the role `admin` or `owner` may call them, and so may a key with the scopes `gleipnir.run.create`, `.read` and `.control`; a key that acts for a user needs that role of the user too. Each reaches only their own runs. The runs of a key that acts for nobody belong to the key.

## A folder in, the changes out

```sh
tar -cf folder.tar -C my-folder .
# POST /gleipnir/v1/runs with "inputs":{"workspace":{"bytes":<size>,"sha256":"<digest>"}} and "outputs":["report.json"]
# PUT  /gleipnir/v1/runs/<id>/inputs/workspace?position=0    parts of at most 16 MiB, each with its position
# GET  /gleipnir/v1/runs/<id>/result                         what came out, once the run has ended
# GET  /gleipnir/v1/runs/<id>/result/patch                   apply it with `git apply`
```

- The run starts by itself with the last byte. It fails when no part comes for 5 minutes, or when the folder is not whole after an hour.
- An archive that leads out of its folder, or is larger than 2 GiB unpacked, fails the run. The cause names the rule.
- The patch leaves out what is named `.git`, and empty folders.
- A binary file is in the patch with its new content only, so the patch cannot be applied in reverse.
- Files and results are removed 30 days after the end.
- Output waits in the memory of `follow` until it is stored: at most 64 MiB for each of the 8 runs that one copy drives.

## A folder with a workflow

```sh
# POST /gleipnir/v1/sets with "kind":"flow", "adapter":"<name>", "scenario":"<name>" or "all", and "inputs" as above
# PUT  /gleipnir/v1/sets/<id>/inputs/workspace?position=0    the folder, once for all runs of the set
# GET  /gleipnir/v1/sets/<id>                                the state of the set and of each line, with its run
# GET  /gleipnir/v1/sets/<id>/report                         one report over all lines
# POST /gleipnir/v1/sets/<id>/stop                           stops every run of it
```

Gleipnir does not know the workflow tool. An **adapter** does, an image that the place offers. Its command `plan --scenario <name or all>` leaves a `plan.json`:

```json
{"lines":[{"name":"checkout","command":["line","checkout"],"outputs":["result.json"]}]}
```

- Each line becomes a run of the adapter with that command, on a fresh copy of the folder. At most two lines of a set run at once, in no promised order.
- A plan has 1 to 1,000 lines and at most 1 MiB. The names are unique, 1 to 64 characters of `a-z`, `0-9`, `-` and `_`. A plan that breaks a rule fails the set, and the cause names the rule.
- A line that fails does not stop the others. With the exit status 75 a line says that it waits for a person; this version cannot do that, so the line fails.
- A line that was interrupted is not run again.
- A line may name at most 20 outputs, of at most 64 MiB each.
- When every line has ended, also when some failed, the adapter's command `report` runs on the folder. For each line it finds `lines/<name>/end.json` (`name`, `end`, `cause`, `exit_status`) and the named outputs beside it, and it leaves a `report.json`. Folder and outputs together are at most 2 GiB.
- The folder you send may have nothing named `lines` at its top, since the report needs that name. Otherwise the set fails with the rule `name_taken` before any line runs: give it another name and send the folder in a new set.
- A report counts only when its run completed. One that failed or was stopped may have left half a file, so the set has no report then, and a set that was stopped earlier has none either.
- The files of a set and of all its runs stay until 30 days after the end of the set, however long ago a single run ended.

## Part of Odin

Odin is a back end for AI agents that you run yourself: sign-in, a gateway to models, traces, and encrypted data for each person. Those parts work today. See [odin.iraven.io](https://odin.iraven.io). The charts are in [`asgard`](https://github.com/iRavenIO/asgard).

The parts of Odin have names from the old stories of the North. Gleipnir is the fetter that holds the wolf Fenrir, thin as a ribbon and stronger than chains of iron.

## Licence

Apache License 2.0. See [LICENSE](LICENSE).

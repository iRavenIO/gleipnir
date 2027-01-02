# Gleipnir

The runner of Odin: a closed box on Kubernetes that will take a folder, a program, an agent or a workflow, run it, and give back the changes.

**This is the beginning. Nothing here closes a program in yet.** A release 0.x is for trying the API, not for running work of others. The program has its API and drives a run from the queue to its end, but only in a stand-in place for tests.

| Works | Not built |
|---|---|
| Create, list, read and stop a run of one command; a folder in, the changes out as a patch, and named outputs; its events with the output, up to 64 MiB; a time limit; a cause for every end; a cluster joins and is confirmed by a signed change; the routes by which a controller takes runs in | The closed box on Kubernetes, keys, agents, the chart |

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
make proof    # a kind cluster with the programs of Aviary: test/proof
```

## Run

```sh
gleipnir migrate    # makes the tables, then ends
gleipnir api        # answers the routes
gleipnir follow     # takes runs from the queue and drives them to their end
gleipnir controller # runs in a cluster and speaks for it
```

Each of the first three needs `ODIN_NAME`, `ODIN_BASE_URL`, `ODIN_TENANT_ID`, `ODIN_GLEIPNIR_DB_URL` and `ODIN_CACHE_URL`. `follow` also needs `GLEIPNIR_PLACE`, the kind of the place where runs happen. The only kind today is `fake`: it runs a command as an ordinary process of the machine and **closes nothing in**. It is only in a program built with `-tags fakeplace`; every other program refuses to start with it. For `fake`, `GLEIPNIR_ADAPTERS` can name a folder that holds a folder of programs for each adapter, like [`test/proof/adapter`](test/proof/adapter).

One copy of `follow` at a time speaks for `fake`; the others wait until it has not called for 30 seconds. When a copy is killed, nobody knows how its runs ended. They are shown as `cut_off`, stay in the state they had, and no other copy starts them again.

`api` and `follow` also need `ODIN_QUEUE_URL`, `ODIN_KEYSERVICE_URL`, and `ODIN_KEYSERVICE_ROLE` or `ODIN_KEYSERVICE_TOKEN_FILE`. With them they read the settings of the installation, which name the object store, and are not ready before.

`GLEIPNIR_TRUST_FILE` names the file with the keys of the administrators, for both. Without it no cluster can join.

Optional: `ODIN_HTTP_ADDR` (`:8080`), `ODIN_INTERNAL_ADDR` (`:8081`: `/healthz`, `/readyz`, `/metrics`), `ODIN_TRUSTED_PROXIES` (1), `ODIN_LOG_LEVEL=debug`.

The routes are in [`openapi.yaml`](openapi.yaml). A user with the role `admin` or `owner` may call them, and so may a key with the scopes `gleipnir.run.create`, `.read` and `.control`; a key that acts for a user needs that role of the user too. Each reaches only their own runs. The runs of a key that acts for nobody belong to the key.

## A run that starts runs

A program in a run can create runs at the same address, with the credential of its run. Such a run is started with the scope `gleipnir.run.create`; see [below](#a-run-that-reaches-the-installation).

- The new run is a child: it shows `parent`, and it has the owner of its parent. `GET /gleipnir/v1/runs?parent={id}` lists the children of a run.
- A child has never more than its parent. Its level is not lower, its time limit is at most what the parent has left, and its scopes are among those of the parent. Otherwise `403 wider_than_parent` names the field. Without a level it asks for that of its parent.
- A child starts no run: `409 run_depth`.
- When a run ends, for any cause, its children are stopped. A stop of a run stops its children first.
- With its credential a run reaches itself and its children, and no other run of its owner. Its idempotency keys are its own.

## The level of a run

| `level` | The box |
|---|---|
| `normal` | An ordinary pod, which shares the kernel of its node |
| `isolated` | A pod in a small machine of its own |

- A run names its level, or gets that of the setting `gleipnir.level.default`, which begins as `normal`. A change of the setting changes no run that is there.
- A member offers the levels that an administrator signed for it. No level offered: `409 level_unavailable`.
- With `gleipnir members levels <id> --serve-below normal` an administrator lets one member run `isolated` requests in an ordinary pod. The run then shows `level: normal`, `level_asked: isolated` and `level_lowered_by`, also in its first event, and the list of members says it. A run with `level_exact: true` is refused instead.
- The setting `gleipnir.run.levels` says who may ask for which level: the id of a group, or `*` for everybody, and its levels with commas between them. While it is empty everybody may ask for both. Once it names anything, who is in none of its groups may ask for what `*` says, and without `*` for nothing: `403 level_not_allowed`. A key that acts for nobody is in no group.
- The level `isolated` was not tried on a cluster yet, so no member should offer it.

## The image of a run

A run names its image. It is a name, never an address: the administrator of a cluster says what stands behind it.

- The names are those in `images` of the cluster's policy that are `for: ["command"]`. Every cluster should have `standard`. A name has at most 63 small letters, digits, `.`, `_` and `-`; a longer one cannot be used.
- The controller tells the installation its names, and a change within half a minute. `GET /gleipnir/v1/members` shows them.
- A run goes only to a member that offers its image. No such member, or a `place` without it: `409 image_unavailable`, and no run is made.
- When a name goes from the policy before the run has started, the run ends as `failed`, and the cause names the image.

To offer an image of your own, build it, push it where the cluster can pull it, and add it to the policy by its digest:

```yaml
images:
  - {name: standard, reference: "ghcr.io/example/standard@sha256:...", for: ["command"]}
  - {name: skein, reference: "ghcr.io/example/skein@sha256:...", for: ["command"]}
```

## A program that starts a run once

A program that starts runs by itself, such as a scheduler, can give a create an `origin` in place of an `Idempotency-Key`. One origin gives one run: the same origin again answers `200` with the run that is there. The setting `gleipnir.origin.clients` names the programs, by the clients of their keys.

`PUT /gleipnir/v1/origins/<id>/close` makes sure that no create that is still on its way begins a run. It answers the run if there is one. `GET /gleipnir/v1/runs?origin=<id>` finds the run. The id of an origin is a prefix and a ULID, and its time may not be older than eight days.

## A run that reaches the installation

A program in a closed box can use the models, the files and the other products of the installation it runs for. It never holds the credential for that: the gateway of its run adds it on the way.

- The create names what the program may do: `"scopes": ["huginn.call", "muninn.user"]`. The run acts for the user who starts it, and gets no scope that this user does not have. Without `scopes` a run has no credential.
- It needs a cluster and the token of a user. A key gets `403 scopes_refused`.
- The time limit is at most 3,300 seconds, and that is the default of such a run. A credential holds for an hour, and is not renewed while the program runs.
- A run that gives scopes to the runs it starts has the scope `heimdall.run.issue` itself, beside `gleipnir.run.create`. The credential of such a child ends with that of its parent and is never renewed.
- Gleipnir keeps the credential sealed, renews it while the run waits, gives it only to the cluster that has the run, and only until the program runs. When the run has ended, it ends the credential within a minute.

An administrator sets two settings:

| Setting | What it is |
|---|---|
| `gleipnir.installation.key` | a key of the installation at Heimdall that belongs to a key client. It has the scope `heimdall.run.issue`, and `run:<scope>` for each scope that a run may have. While it is not set, a create with `scopes` is refused |
| `gleipnir.installation.address` | the address at which a program in a cluster finds the installation. Empty: the base address |

How a program calls the installation:

- It sends `Authorization: Bearer $ODIN_TOKEN` to the address of the installation. The variable holds a placeholder, and the gateway puts the credential in its place. A call with another `Authorization` is refused, and one without any goes on without a credential.
- This address is all that the run reaches, beside the hosts of its [keys](#a-key-for-one-run). One request has at most 1 GiB.
- The address has a name, `https` on port 443, and a certificate of a public authority: the gateway trusts no other.
- The S3 door of Muninn takes the same header in place of a signature, from the version after 0.8.0. The gateway refuses a client that signs its requests, as S3 clients do by themselves.
- An administrator of the cluster writes `secrets: sealed` in the policy of Aviary. Its default refuses every key, and such a run then ends as `failed` with `not_offered`.
- If the name leads to a private address, an administrator of the cluster opens this one name and port in the policy of Aviary, as `guardExceptions`. Every other private address stays closed.

The controller gets the credential when the gateway of the run is there, seals it to this gateway, and writes it nowhere.

The key service needs the key `odin-gleipnir-credentials`, with which the service `api` may seal and open. The service `follow` has an account of its own, `gleipnir-follow`. It alone may use the key `odin-gleipnir-signing`, with which the list of the members is signed.

## A key for one run

A program in a closed box can also call one host of the internet with a key, and never have the key. The create gives it, and it holds for this run alone:

```json
"keys": [{"name": "model", "variable": "MODEL_KEY", "host": "api.example.com", "header": "x-api-key",
          "methods": ["POST"], "paths": ["/v1/messages"], "value": "..."}]
```

- The variable holds a placeholder. The program sends it in the header, and the gateway of the run puts the value in its place: in this header, for this host, for these methods and paths. The run reaches no other host by it.
- Without `header` it is `authorization` with `Bearer ` before the value. Without `methods` it is all but `OPTIONS`. `paths` are needed: `*` stands for one part, and `**` at the end for the rest.
- A run has at most eight keys, one for a host. A value has 8 to 16,384 characters of ASCII, without spaces and line ends.
- It needs a cluster: without one the create gets `403 keys_refused`. An administrator of the cluster writes `secrets: sealed` in the policy of Aviary, as above. The host has a certificate of a public authority and answers on port 443.
- The caller is an administrator or an owner, or a key with the scope `gleipnir.key.give` beside `gleipnir.run.create`.
- Gleipnir keeps the value sealed, gives it only to the cluster that has the run, and only until the program runs. No answer, event, log line or error holds it. It goes from the database in the same write that ends the run.
- A run that starts a run passes a key on by its name: `"keys": [{"name": "model"}]`. The child has the same host, methods and paths, and never more. Without that it has no key.

A key for a database, for SSH or for a protocol that signs its requests cannot be hidden in this way.

## The events of a run

The start and the end of every run are events on the queue. [docs/events.md](docs/events.md) lists their fields.

## What the ledger gets

Where the installation has Vör, the ledger of Odin, the service `api` tells it of runs:

| Record | When | What is in it |
|---|---|---|
| `call` | after, one for each run, host and minute | how many calls left the run, how many failed, bytes up and down, the rule that let them out, the member that counted them |
| `call.refused` | after, one for each run, rule and minute | how many calls the gateway refused |
| `run.started` | after, together with the end | who or what the run was for, its level, the time of its start |
| `run.ended` | after | how it ended, the exit status, the times, the level, how many calls were sent and refused, a hash of the cause, and `log_seal_sha256` |
| `level.lowered` | before and after | the run, the level that it asked for and got, the administrator who allowed it |

- No record holds a command, output, a path of a call or an address that was refused.
- The cluster's gateway writes each call into a sealed log that the program cannot reach, and the controller counts from there. `log_seal_sha256` is the hash of the last seal under that log. Without it the log did not come to its end, and there can have been more calls.
- At most 200 hosts and rules are told apart in a minute. What is more is counted together, without a name.
- `run.started` and `run.ended` have the form that Vör gives them. The start is told with the end, so Vör shows a run only once it is over.
- A run at a lower level than it asked for is not made when that cannot be recorded: `503 act_not_recorded`. Everything else waits in the database while Vör cannot take it.
- A copy that dies between a record and its note leaves that record to another copy, which sends it again with the same `source_id`.

Each copy of `api` is a sender of its own and needs:

1. a folder of its own that outlives it and that the user of the program can write: `ODIN_VOR_DIR`, or `/var/lib/odin/vor`;
2. a key with the scope `vor.send` in a file: `ODIN_VOR_TOKEN_FILE`, or `/var/run/odin/vor.token`;
3. `ODIN_VOR_URL`, when Vör is not reached at `ODIN_BASE_URL`;
4. somebody who approves the sender `gleipnir` in Vör.

Up to `gleipnir.ledger.waiting` (100,000) records wait in the folder.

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
- Files and results are removed 30 days after the end. The first MiB of the output stays.
- Output lies in the object store in pieces, not in the database. After an upgrade `follow` moves what an older release kept in rows; until then the events of such a run answer 503.
- Output waits in the memory of `follow` until it is stored: at most 64 MiB for each of the 8 runs that one copy drives.

## Members

A member is a cluster whose controller joined. A run for a confirmed cluster waits in the queue until a controller takes it. This version works with one cluster at a time.

**The keys.** `gleipnir members key <file>` makes the key of an administrator, on a machine of their own. Its public half goes into a file that is made when Odin is installed. `api` and `follow` can read that file, and must not be able to write it:

```json
{"installation":"<id>","list_key":"<as `gleipnir members list-key` prints it>","administrators":["<public key>"]}
```

`follow` makes the key of the list when it starts for the first time. So start both services once without this file. `gleipnir members list-key` shows the key. Compare it with the line `members.list_key` in the log of `follow`, write the file, and start both again. Without the comparison you believe `api` which key that is.

After `gleipnir members administrators` the command prints a `checkpoint`; `gleipnir members list` prints that of the newest list, also when the answer to a change was lost. Put it into every copy of this file and start `api` and `follow` again. All copies must be the same, or the fingerprints differ.

**Taking a cluster in.**

1. `gleipnir members word` makes a word. It is good once, for an hour.
2. The controller joins with it, `POST /gleipnir/member/v1/join`, and prints its id and a fingerprint. It is `pending` now.
3. `gleipnir members confirm <id> --fingerprint <as printed at the cluster>` compares, signs and sends the change. Take the id from the cluster too. If the member has an address, the command shows it, and you confirm it with `--address`. With `--replaces <id>` the member takes the place of another.

`gleipnir members` without more shows the other commands and what they need.

**Who believes whom.**

- Every change of the members is signed on the administrator's machine. It carries the whole entry of each member it touches, the version of the list it makes, and the round. So it is taken once, and an old one is refused.
- `api` keeps the signed changes and has no key to make one. `api`, `follow`, the command and each member check all of them from the first, and believe no row of the database.
- The fingerprint covers the public key of the member, the public keys of its core, and all that the word told the controller to trust: the installation, the key of the list, the keys of the administrators, and the checkpoint.
- A controller signs its join with the private key of its cluster, so nobody joins with the public key of another. That proves the key of the member only. The public keys of its core are what the controller says they are, and the fingerprint covers them.
- No change takes back a member that is `gone`, under its id or its key. A cluster that is installed anew is a new member.
- The **round** rises when another member gets the vote, and with `gleipnir members round`. No change lowers it.
- The command keeps the newest list it saw beside the key of the administrator, and signs nothing when the installation shows an older or another one.
- What this does not stop: whoever controls `api` or the database can hold changes back, or make all members useless. After a restart, `api` and `follow` know only the checkpoint. Changes that were cut off behind it are missing then, so a member that was `gone` can count again, with the old round. A member that ran on still knows better.
- Whoever controls `api` or the database cannot confirm a member alone. Together with a key that you took away they can, against each program and each new cluster whose trust file has no checkpoint behind that change.
- The key by which a member calls is kept as a hash, but whoever can write the database can put another hash in its place and call as that member.
- A change that the command reports as failed was signed all the same. Whoever has it can bring it in later, as long as no other change was taken in its place. Look at `gleipnir members list` before you sign anything else.
- With `--old-is-destroyed` you state that nothing of the old cluster can run any more. The command asks you to type it in full.

**The signed list.** `follow` signs which changes are the newest, and until when that holds: 24 hours, anew every hour. A member fetches it with `GET /gleipnir/member/v1/list`.

- A member takes a list only if it is signed with the key that its word named, if it is newer than the one it has, and if the changes that come with it are those that the list names. It refuses each other one and keeps what it has.
- `follow` cannot add a member, a vote or a tag: the members would miss the signature of an administrator. Whoever controls it can hold the list back. Then it gets no newer version, and it ends after 24 hours.
- `api` cannot sign. Its account at the key service may not open the key.
- **Another key for a member.** The cluster asks for it with `POST /gleipnir/member/v1/key`, signed with the key that it has. `gleipnir members rekey <id> --fingerprint <as printed at the cluster>` signs it too. Without both signatures every member refuses the change. For ten minutes after the list came, a member also believes the old key. A key that is lost has one way: `gone`, and a new join.
- No key and no id comes back, also not that of a member that is `gone`.
- **Another key for the list**, after it was stolen or cannot be opened: run `gleipnir new-list-key` with the settings of `follow`, and then `gleipnir members list-key <as printed>`. Until then nothing is signed, and the members keep the list that they have. Put the new checkpoint into the trust file: without it, whoever stole the old key and controls `api` can hide the change from a cluster that joins.
- The **token** of a member says that it may speak to other controllers. It is signed the same way, is good for 24 hours, and comes anew every hour. A member that is `gone` gets none, and its last one runs out at its time.
- `gleipnir members patience 90m` sets how long a cluster goes on without a leader. It counts before `GLEIPNIR_PATIENCE`.

The controller of this version does not use the signed list and the token yet: one cluster has nobody to speak to. It checks the signed changes, as before.

**How a run reaches a cluster.** The controllers call, and nothing here ever calls a cluster. The routes are under `/gleipnir/member/v1/` in [`openapi.yaml`](openapi.yaml).

1. The leader takes runs in (`take`) and writes them into the log of the clusters. Owners take turns. A run whose folder has not come waits, and so does one that names a place that is `gone`.
2. The leader tells which member has a run (`placed`). The round and the position of that entry in the log are the number of the placement, for example `2.17`.
3. That member fetches what the run needs, makes the run within ten minutes, and says so (`started`). Until then it can fetch again.
4. It tells each state of the run and its end (`state`). The answer says when to stop the run, and why. A stop is done only when the member has told the end.
5. Before the end it brings the result: each part in pieces of at most 16 MiB with a hash, and then the size and the hash of the whole part (`result`). A part that is not whole does not count.

- Only a member with a vote leads. A round that is not the newest, or a term lower than the highest one seen, is refused. A term may be at most 10 above the last one, and one more for every 5 seconds since the last leader called.
- When a number comes for a second run, the log has lost entries. Then nothing is placed until an administrator runs `gleipnir members round`.
- `GET /gleipnir/v1/members/{id}/runs` lists what a member had, and when it fetched it. When a member has stopped calling for 90 seconds, its open runs show as `cut_off`. They show as `lost` after the moment at which the run cannot live any more: the last call, plus the run's own time limit, plus 81.5 minutes for a late begin, the steps before the command, and wrong clocks.
- A run is `lost` when the leader has not heard from its member for the patience and ten minutes more. That is an end: nothing starts the run again or gives it to another cluster. The run shows a `surely_ended_at`, counted from the last contact in the same way. When its cluster comes back, it is told to stop the run. What it then tells, and the result it brings, is shown beside the `lost`.
- `alarm` in `GET /gleipnir/v1/members` shows the last thing a member did that no honest controller does. The program also writes it to its own log.

**What `lost` does not prove.** The run may still live before `surely_ended_at`:

- if the controllers of its cluster were dead for the whole patience;
- if the controller could not end a run that had begun, because the relay, the core or the API server of its cluster was down;
- if a clock is wrong by more than ten minutes.

After that moment the gateway of the base has ended the run at the run's own time limit. The hour for the steps before the command, which is part of the sum, is assumed and not measured. Before that moment, whoever starts the same work again may do it twice.

**What these rules do not stop.** Whoever steals the key of a member with a vote can:

- name a term inside the bound, and so keep the real leader out while they call;
- take runs that name no place, name themselves for them, and fetch what those runs need;
- say that the database was put back, and so end runs that wait and runs that are placed;
- say that the log went back, and so stop all placing until the next round;
- say that runs of the real leader ended or were lost.

The answer is an administrator's: set the member to `gone`, take a cluster in anew, and change the keys that the runs in its list could use.

**The controller.** `gleipnir controller` runs in the cluster, best in two copies. A Lease lets one of them work. It calls the installation, and nobody calls it. It needs these things in its own namespace:

- the kinds of [`chart/crds`](chart/crds), an empty Secret `gleipnir-member`, and a `Member` with the name `gleipnir`
- the rights and the rule of [`chart`](chart). Its README says what each owner of runs gets in a cluster, and what that does not protect from

| Variable | What it is |
|---|---|
| `GLEIPNIR_URL` | the address of the installation, with `https://` |
| `GLEIPNIR_JOIN_WORD_FILE` | the file with the word; needed until the cluster has joined |
| `GLEIPNIR_CORE_IDENTITY_FILE` | the file that `aviary-core identity` wrote about the core of this cluster; the controller talks to no other core |
| `GLEIPNIR_FILES_DIR` | an empty folder for folders and results on their way, best an `emptyDir`; up to 2 GiB for each run that waits for its folder, and 4 GiB for each of four results |
| `GLEIPNIR_ROOM` | how many runs may live here at once, 10 if it is not set; never more than `maxRuns` of the base |
| `GLEIPNIR_PATIENCE` | how long a cluster goes on without a leader before it ends its runs itself, such as `2h`, which it is if nothing is set and no administrator signed another; from `10m` to `24h`, and the same in every cluster |
| `GLEIPNIR_ACCOUNT` | the account of its pod, `gleipnir-controller` if it is not set |

`kubectl get members.gleipnir.iraven.io` shows the id, the fingerprint to compare, the round, whether the log went back, and an alarm.

- An alarm says that the installation named a round or a change that does not count. The log stays as it was. The alarm ends with the next answer that is right.
- The only member with a vote is its own leader and keeps no patience. While the installation is away, its runs go on, also after a new start of the controller, and results wait in the cluster.
- A run is made only when the leader counted on it less than 90 seconds before.
- With `drain: true` in the `Member` nothing new comes here. What runs goes on.
- The Secret holds the key of the cluster. If the controller dies between the join and the writing of the Secret, the word is used up: make a new one.
- The base refuses a run when `maxRuns` of them live, and the refused run has then failed. So let nobody else make runs in this cluster.
- One write of the log takes about 7 ms on the cluster of [`test/proof`](test/proof), and 95 of 100 take less than 8 ms.
- The controller makes a namespace and an account for each owner of runs, and does all that belongs to a run as this account. Its own account reaches no run.
- It reaches the core of the base through the API server, in one session for each owner, with a key that is new at each start. An object `RunAccess` opens one run to that key for 15 minutes. If its pod has a proxy for the way out, name the API server in `NO_PROXY`.
- The result is brought before the end is told. While the installation does not answer, the run waits for that. When the base does not give the result for ten minutes, the run fails and its cause says so.
- A stop or the time limit ends the program and keeps what it did. If the base does not take the stop for a minute, the run is deleted there, and its result with it.
- An ended run stays in the cluster for one hour. So a create that was held up finds the name taken and starts nothing. A run that was deleted for the reason above has no such guard.
- A folder has to reach the cluster within the ten minutes in which the run must be made.
- The output comes to the installation once a second, for all runs of the cluster in one call, and all of it before the end is told. It can be read while the run goes on and afterwards, under the same numbers.
- While the installation does not answer, output waits in the memory of the controller: at most 8 MiB for a run and about 64 MiB for all. What is more waits in the base, which keeps the last 256 KiB of each stream while the program runs and not after its end. Output that nobody has any more is a gap with its size. So nothing is lost when the controller starts again while a program runs, unless the program wrote more than that meanwhile.
- A run whose program never started, such as with an image that the cluster cannot pull, ends as `failed`, and the cause says so. The base waits five minutes for the start.

**The check of a place.** `gleipnir check-place` tells the administrator of a cluster all that is missing there, in one run. It uses the kubeconfig at hand and needs the rights of an administrator.

```sh
gleipnir check-place --before-install --image <the image of Aviary's system>   # what the cluster itself must bring
gleipnir check-place                                                           # also what the two charts brought
```

- Each line is `ok`, `missing` or `not checked`, with one sentence that says what to do. The command fails when something is missing without which no run is sent there.
- It looks at the nodes, the database of the cluster, a service mesh, the network rules, the kinds and the policy of Aviary, the admission rules of both charts, and the rights of the controller and of an owner.
- The admission rules are tried: the check asks for things that they must refuse, and nothing of that is made.
- It makes two namespaces, `gl-thecheckofthecommand` and `gleipnir-network-check`, and removes them. After a check that was killed, the next one removes them. Run one at a time.
- The controller looks at its own cluster when it starts, every hour, and every five minutes while something is missing. It may make no pod, so it does not try the network rules. It also cannot list the namespaces, so only the command sees the mark of a mesh on the namespace of a run.
- While the last check refuses the place, the controller takes no run in, and a new run gets `409 place_not_ready`. Runs that were placed go on. `kubectl get members.gleipnir.iraven.io` names what is missing, and `GET /gleipnir/v1/members` shows the whole check.
- The check becomes the tag `gleipnir.iraven.io/store`: `etcd`, `kine-sqlite`, `kine-other` or `unknown`.
- It does not see the version of Kata Containers or of runc, whether Secrets are encrypted at rest, or what the audit log writes.

**After a restore.** Write down the checkpoint that `gleipnir members list` prints, with every backup of the database. After an older database was put back:

1. Start `api` again, and leave `follow` stopped. An `api` that ran on remembers the longer list and refuses the shorter one, so until then the command shows only an error 500.
2. Run `gleipnir members list`. It refuses, and prints two checkpoints: the one seen on this machine and the one shown now.
3. Compare the one shown now with the one you wrote down for this backup. If they differ, or if nobody restored anything, stop `api` again: somebody wrote into the database.
4. If they are the same, start `follow` again, and rename the file `<key file>.seen` on the machine of each administrator. Do not delete it.
5. Run `gleipnir members list`, and make the changes again that came after the backup. Begin with `gone`: until then a member that you had set to `gone` counts again. A cluster that joined after the backup must join again, with a new word.
6. `follow` signs no list while a member had a newer one, or knows changes that are not here. Its log says `members.list_went_back`. When all changes are made again, run `gleipnir members looked`. The next list gets a version above all that the members had. A member that still knows changes that are not here stops the list until it is `gone`.

Every answer to `take` counts one up, also an answer without runs, and the leader names the last count (`seen`) in every call. A database that counts fewer was put back. It gives out nothing until the leader has sent what its log holds. Then it goes on by itself. A run that may have run already ends as `interrupted` with the cause "Restored from a backup; not known whether it ran." A leader that names no count, or an old one, leaves the restore unnoticed, and a run can start a second time.

The controller keeps the newest list that it saw too, in its Secret, and shows an alarm when the installation has fewer changes. When you have compared the list as above, take that checkpoint out and start the controller again:

```sh
kubectl -n <namespace> patch secret gleipnir-member --type=json -p '[{"op":"remove","path":"/data/checkpoint"}]'
```

If the checkpoint in the trust file is newer than the backup, `api` refuses this database. Put back a newer one.

## Part of Odin

Odin is a back end for AI agents that you run yourself: sign-in, a gateway to models, traces, and encrypted data for each person. Those parts work today. See [odin.iraven.io](https://odin.iraven.io). The charts are in [`asgard`](https://github.com/iRavenIO/asgard).

The parts of Odin have names from the old stories of the North. Gleipnir is the fetter that holds the wolf Fenrir, thin as a ribbon and stronger than chains of iron.

## Licence

Apache License 2.0. See [LICENSE](LICENSE).

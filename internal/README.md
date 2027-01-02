# internal

All Go code of Gleipnir except the program and the migrations. Go lets no other module import it.

| Directory | What it is for |
|---|---|
| `app` | starts the services and joins the parts |
| `domain` | the types and rules of a run, with no store and no HTTP |
| `api` | the routes |
| `follow` | the member that lives inside the program: places runs from the queue under numbers of its own and drives them to their end |
| `members` | the signed changes of the members: their rules, the trust, the word, the fingerprint; no store and no HTTP |
| `place` | what a place must be able to do; `place/fake` is the one for tests |
| `store` | every SQL statement |
| `placement` | which member has which run: the entries of the log, the state that they lead to, and who may write them |
| `raftstore` | keeps the entries of the log, the term, the vote and the snapshots, as objects in the database of the cluster; it knows nothing of runs |
| `ledger` | tells Vör of the calls and ends of runs and of lowered levels; `Recorder` brings what waits in the tables |
| `kube` | reads and writes ConfigMaps, and objects of other kinds, through the API server of a cluster |
| `output` | holds what a command wrote until it is kept, and cuts it into events; `follow` and `controller` use it |
| `controller` | the part that runs in a cluster: makes the run of the base from an assignment, and follows it to its end |
| `files` | where the files of a run lie in the object store, and the pieces that hold its output |
| `archive` | unpacks a folder that a caller sent, by its rules |
| `result` | the state before the run, the patch, the named outputs |
| `apitest`, `rqtest`, `filestest`, `storetest`, `kubetest` | for tests only: holds answers against `openapi.yaml`; stands for rqlite; stands for the object store; places runs; stands for the API server of a cluster, with pods that die |

## Rules

- SQL is only in `store`, and every write can be sent twice.
- A state changes only by `store.Move`, which writes the state and its event together, in the row of the run.
- Every write for a run on its way says under which number the run is placed on which member, and changes nothing if another number stands. A run that is silent is never given to another.
- Output is no row: `files.PutPiece` keeps it under the number of the placement, and `files.Events` reads only that number.
- Whether a cluster is confirmed says only `members.Directory`, never a row of `gleipnir_members`.
- What a leader does goes through `Store.fence` and `Store.led`: the statements that accept its term come first in the same write, and every other statement of that write asks whether they did.
- The number of a placement is the round and the position of its entry in the log. The first placement of a run stands, and so does the first word about its end. The log holds no command, no folder and no key.
- What is in the database of a cluster counts only when the head of `raftstore` names it, and every write of the head names the version that it replaces. After a write that nobody knows the end of, the process ends.
- `controller.Work` keeps nothing in memory. Both objects of a run have a name that follows from its id, and a run whose object is gone is never made again.
- Bytes go to the object store first and are noted in the tables after that.
- An archive is hostile, and so is everything that a program leaves in its folder.
- No command and no output goes into a log.
- `make itest` runs the tests that keep a run from starting twice a second time, on the real rqlite of the stack: `rqtest` then passes every statement on. A new test of that kind gets a name that `PLACEMENTS` in the Makefile finds, and opens one database.

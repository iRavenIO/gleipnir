# internal

All Go code of Gleipnir except the program and the migrations. Go lets no other module import it.

| Directory | What it is for |
|---|---|
| `app` | starts the services and joins the parts |
| `domain` | the types and rules of a run and a set, with no store and no HTTP |
| `api` | the routes |
| `follow` | drives runs from the queue to their end |
| `sets` | drives sets: the plan, its lines, then the report. It makes ordinary runs and knows nothing of places |
| `members` | the signed changes of the members: their rules, the trust, the word, the fingerprint; no store and no HTTP |
| `place` | what a place must be able to do; `place/fake` is the one for tests |
| `store` | every SQL statement |
| `files` | where the files of a run or a set lie in the object store |
| `archive` | unpacks a folder that a caller sent, by its rules |
| `result` | the state before the run, the patch, the named outputs |
| `apitest`, `rqtest`, `filestest` | for tests only: holds answers against `openapi.yaml`; stands for rqlite; stands for the object store |

## Rules

- SQL is only in `store`, and every write can be sent twice.
- A state changes only by `store.Move`, which writes the state and its event together.
- A line of a set starts only by `store.Admit`, and its run is made only by `store.LineRun`, so there is one.
- Whether a cluster is confirmed says only `members.Directory`, never a row of `gleipnir_members`.
- What a leader does goes through `Store.fence` and `Store.led`: the statements that accept its term come first in the same write, and every other statement of that write asks whether they did.
- Bytes go to the object store first and are noted in the tables after that.
- An archive is hostile, and so is everything that a program leaves in its folder.
- No command and no output goes into a log.

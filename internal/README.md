# internal

All Go code of Gleipnir except the program and the migrations. Go lets no other module import it.

| Directory | What it is for |
|---|---|
| `app` | starts the services and joins the parts |
| `domain` | the types and rules of a run, with no store and no HTTP |
| `api` | the routes |
| `follow` | drives runs from the queue to their end |
| `place` | what a place must be able to do; `place/fake` is the one for tests |
| `store` | every SQL statement |
| `apitest`, `rqtest` | for tests only: holds answers against `openapi.yaml`; stands for rqlite |

## Rules

- SQL is only in `store`, and every write can be sent twice.
- A state changes only by `store.Move`, which writes the state and its event together.
- No command and no output goes into a log.

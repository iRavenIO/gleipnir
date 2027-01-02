# The events of a run

Gleipnir tells of every run on Odin's queue, so that nobody has to ask for its state again and again.

| Subject | When | Id of the message |
|---|---|---|
| `odin.gleipnir.run.started` | the command of the run began | `<run>.started` |
| `odin.gleipnir.run.ended` | the run ended, however it did | the id of the run |

- The same event can come twice, and then it has the same id. Keep the ids that you have handled.
- No end is left out. A run that was stopped in the queue, or that was lost, has an end and no start.
- The start of a run is sent before its end.
- Runs that ended before this release have no event.

## Fields

Both events have these:

| Field | What it is |
|---|---|
| `run`, `owner` | the ids of the run and of whom it belongs to |
| `parent` | the run that started this one, if one did |
| `origin` | `product` and `id` of the origin, if a program gave one |
| `level`, `level_asked` | the level that the run was given, and the one that it asked for |
| `level_lowered_by` | who allowed the lower level, if it is lower |
| `place` | the id of the member that had the run, or that was chosen for it |
| `started_at` | when the command began. It is null in an end if it never did |

An end has four more: `state` (`completed`, `failed` or `interrupted`), `cause` (a sentence, or null), `ended_at`, and `exit_status` (null if the command did not end by itself).

There is no output, no patch and no name of a file in an event. Read those with `GET /gleipnir/v1/runs/<id>/events` and `.../result`.

The envelope of an end says what it is about: `source` is `gleipnir`, `kind` is `finished`, `subject` is the run, and `place` is the member.

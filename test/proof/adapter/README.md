# adapter

A stand-in for an adapter: it knows a workflow tool that does not exist. A folder for it holds `scenarios.txt`, with one scenario in each line: its name, its exit status and how many seconds it takes.

| Program | Does |
|---|---|
| `bin/plan --scenario <name or all>` | writes `plan.json`, one line for each scenario |
| `bin/line <name> <exit status> <seconds>` | runs one scenario: writes `<name>.txt` and `result.json`, and ends with the status |
| `bin/report` | writes `report.json` from the files in `lines` |

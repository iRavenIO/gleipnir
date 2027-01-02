# The test bed

`make proof` makes a cluster of [kind](https://kind.sigs.k8s.io) with three nodes, puts the programs of
[Aviary](https://github.com/iRavenIO/aviary) on it, and runs work there. Aviary is the base of Gleipnir: its operator turns an
object of the kind `Run` into pods. Of Gleipnir, the work of the controller runs here, as a test with the rights of a controller.

| File | What it is |
|---|---|
| `base.commit` | The commit of Aviary that everything is built from. Another base is a change of this one line |
| `kind.yaml` | The three nodes |
| `controller/` | The tests of the controller's work, of the walls between owners, and of each refusal of the rule in [`chart`](../../chart) |
| `small.yaml`, `plain.conflist` | A cluster with one node, and a network plugin for it that keeps no rules. The check of a place must refuse it |
| `proof.sh` | Builds the images, installs the chart of Aviary and runs the tests |

It needs an arm64 machine with Docker, Go, git, kubectl, helm, jq, python3 and kind 0.24 or newer. It takes about twelve minutes on the
standard arm64 runner of GitHub, where the workflow "Proof" runs it for a change of this folder or by hand. `KEEP=yes` leaves the
cluster, and `ONLY` names the tests to run, as `go test -run` takes them. It opens connections to one public address, `1.1.1.1:443`, because Aviary proves before each run that a box does not reach the
internet. `OUTSIDE` names another.

## What it shows

1. The cluster enforces network policies. The chart of Aviary checks that before it installs anything, and stops when it is not so.
2. A `Run` for `sh -c 'true'` ends as `completed`, had one box, and leaves no pod and no namespace.
3. What happens when the state of a `Run` goes back.
4. An `Assignment` ([`chart/crds`](../../chart/crds)) becomes a `Run` and gets its end: well, with a status, stopped, at its limit of time, and refused by name. Two copies that work by turns make one `Run`. Nothing of them is left.
5. The gateway of a run takes the credential that the controller sealed to it, and the program starts. Its variables, its files and the objects of the cluster do not hold it. No call to an installation is made: the gateway trusts public authorities only, and the test has none.
6. The gateway of a run puts the value of a key into a call to its host and path, and a public host that repeats its headers got it. The box has only a placeholder. With another path, another header or another host the value does not come. This needs the public host to answer.

The check of a place runs on both clusters. On the one with three nodes it finds nothing missing, and names the rule, the binding and the right that are then taken away. On the small one it names every thing that is missing, in one run.

## When the state of a run goes back

The database of a cluster can lose its last writes, or be put back from a backup. The test reads the `Run` from etcd, lets the work
end, and writes the old object into etcd again. Seen on 2 January 2027 with Aviary `080b887` and Kubernetes 1.37.0:

| The state that came back | Does the work start again? | How the run ends |
|---|---|---|
| `running`, in the middle of the work | **No.** One box in all | `failed`, `machine_lost`: "The namespace of the run is gone." |
| None: the moment after the create | **Yes.** A second box, with a new id of the run | `completed` |

```
put back: {"state":"running","id":"run_01MBAGV6GGK6T5KS8DMP7VK4SJ"}
ANSWER running: 1 boxes in all; the id was run_01MBAGV6GGK6T5KS8DMP7VK4SJ and is run_01MBAGV6GGK6T5KS8DMP7VK4SJ
put back: {"state":null,"id":null}
ANSWER created: 2 boxes in all; the id was run_01MBAGWXTS7CN57MBWHC570BRY and is run_01MBAGYBMC0VYSWYDW0XH4106M
```

So for whoever makes a `Run`:

- The object alone does not keep work from starting twice. What must not start twice needs a record outside the database of the cluster.
- A run that ended well can later read as `failed`. The first end that was heard is the one that counts.
- A change of the id in the state of a `Run` is the sign that its work began again.

The states between the two, such as `preparing`, were not tried. The test fails when one of these two answers changes.

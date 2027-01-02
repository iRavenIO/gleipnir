# The chart of Gleipnir for a cluster

It holds the rights of the controller, the roles of the owners of runs, and the rule that keeps the controller inside them. It does not start
the controller yet: [the README of Gleipnir](../README.md) says what the controller needs.

```bash
helm install gleipnir ./chart --namespace gleipnir --create-namespace
```

Install [Aviary](https://github.com/iRavenIO/aviary) first. The rights name its namespace and one of its roles. `values.yaml` has these names.

## What each owner gets

An owner is a user, or the client of a key that acts for nobody. At the first run of an owner in a cluster the controller makes:

- a namespace `gl-` with 20 random characters. Nothing in the cluster says who the owner is
- the account `owner` in it. Its rights hold in this namespace only, and it may reach the core of Aviary
- a quota of 100 Secrets and 5,000 runs
- an object `Owner`, which `kubectl get owners.gleipnir.iraven.io` lists

The controller then acts as this account, with a token that holds for ten minutes and stays in memory. An ended run stays in the cluster for
one hour.

## What the rule refuses

`gleipnir-namespaces` is a `ValidatingAdmissionPolicy`. The controller may write role bindings, and with its rights alone it could give itself
more. The rule lets it write only the four bindings that an owner needs, only in the namespaces of owners, and in its own namespace only its
few own objects. For everybody the rule refuses:

- to set, change or remove the label `gleipnir.iraven.io/managed`
- a token of an owner that holds longer than 600 seconds
- a Secret in an owner's namespace that is not of the type `Opaque`

## What the controller reads beside its work

For the check of the place the controller may list the nodes and the mutating webhooks, read the three admission rules of Aviary by name, and read a pod in
`kube-system` by its name. The last one shows whether the cluster runs etcd. `gleipnir check-place` tells whether all rights are there, and names those beyond.

## What this does not do

- An administrator of the cluster reads everything there, and so does every account with rights on Secrets, tokens or role bindings for the
  whole cluster. An administrator can also remove the rule.
- Two owners at the level `normal` on one node share its kernel. A namespace is no wall between their boxes.
- Who steals the controller's credential can ask for a token of any owner, one at a time, start runs as that owner, reach that owner's runs and
  read the Secret of a key of a live run. The audit log shows the request for each token under the controller's account, and its use under that
  owner's account. It reaches this one cluster and no other.
- The operator of Aviary can read every key of a live run.
- Results in the object store are guarded by Gleipnir's own check alone.

# Gleipnir

The runner of Odin: a closed box on Kubernetes that will take a folder, a program, an agent or a workflow, run it, and give back the changes.

**Coming soon. There is no code here yet.** This page says what Gleipnir is going to do. It can still change while it is designed.

## What it will do

- Run the work on a copy of the folder.
- Send all traffic through a gateway that knows the rules and keeps the keys out of the box.
- Show the changes, so that a person decides what is taken over.
- Offer two levels: an ordinary pod, which shares the kernel of the node, and a small virtual machine of its own where the cluster supports it.

The pattern comes from [Aviary](https://github.com/iRavenIO/aviary), which does this on a Mac.

## Part of Odin

Odin is a back end for AI agents that you run yourself: sign-in, a gateway to models, traces, and encrypted data for each person. Those parts work today. See [odin.iraven.io](https://odin.iraven.io). The charts are in [`asgard`](https://github.com/iRavenIO/asgard).

The parts of Odin have names from the old stories of the North. Gleipnir is the fetter that holds the wolf Fenrir, thin as a ribbon and stronger than chains of iron.

## Licence

Apache License 2.0. See [LICENSE](LICENSE).

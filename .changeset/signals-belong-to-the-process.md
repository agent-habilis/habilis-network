---
default: major
---

# An in-process node registers no signal handler

`Node::spawn` takes no `SignalHandling` any more, and the type is gone. A node that ran in-process with `SignalHandling::Handle` registered handlers for ctrl-c, SIGTERM, SIGHUP and SIGQUIT, and a handler stays for the rest of the process. The process then caught those signals while the node ran and after it ended, in any way: a leave, a failed start, a refused claim. A program that embeds a node now owns its signals: to leave the mesh on ctrl-c or SIGTERM, it listens for them itself and calls `Node::leave`. A caller that passed `SignalHandling::Leave` drops the argument.

A CLI run (`DriverMode::Cli`) still takes the graceful shutdown on these signals. Once every CLI run of the process is over, a signal takes its default action again, so a process whose run failed to start, or was refused its claim, still ends on SIGTERM.

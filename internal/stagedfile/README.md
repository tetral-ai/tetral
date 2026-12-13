# internal/stagedfile

Files a process writes beside their final place before it links or reads them:
the folder object store's `.put-*` and the drive's `upload-*` and `skill-*`
under `drive-upload-stage/`.

`Folder.Create` makes the file and takes an exclusive advisory lock on it,
which the writer keeps until it removes the file; the lock ends with the file
handle, so also when the process dies. `Folder.RemoveAbandoned` removes a file
only when all three hold:

| Rule | What it protects |
| --- | --- |
| its name starts with one of the folder's staging prefixes | every stored object and every file of another owner |
| its last write is at least `Grace` (one hour) old | a file between its creation and its lock |
| the lock can be taken | a transfer still in flight, however long it runs or pauses |

`Create` runs the removal first when the last one of this process was fifteen
minutes ago or more, so a folder is swept by the processes that write to it and
a removal that stopped part-way is finished by the next. Nothing else on disk
is removed by age.

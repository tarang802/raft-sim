# 9. Replace the Python prototype with Go

Status: accepted

The first version of this repository was a small Python simulator. The project spec calls for Go 1.22+, a pure Step interface, a virtual disk, a KV store with sessions, a linearizability checker and four switchable bugs. The project was rewritten from scratch in Go using only the standard library. The Python code remains in the git history.

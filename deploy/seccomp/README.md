# Seccomp profile for running Rudis on `io_uring` in containers

`rudis-io-uring.json` is Docker's default seccomp profile
([moby/profiles `seccomp/default.json`](https://github.com/moby/profiles/blob/a0fa70805f742f7da15b367770d802ea2a86c68b/seccomp/default.json),
commit `a0fa708`, Apache-2.0) with three syscalls added to its allow list:
`io_uring_setup`, `io_uring_enter` and `io_uring_register`. Nothing else differs, so the
container keeps the rest of the default sandbox.

Docker and containerd block these syscalls by default because `io_uring` operations are not
filtered by seccomp. Allowing them is a trade-off between that sandbox and Rudis's faster
`io_uring` driver; without them Rudis runs on `epoll`.

```bash
docker run --security-opt seccomp=deploy/seccomp/rudis-io-uring.json --ulimit memlock=-1 ...
```

For Kubernetes, see
[`docs/reference.md`](../../docs/reference.md#io_uring-in-containers-and-kubernetes).

To regenerate from a newer upstream profile, take `seccomp/default.json` from moby/profiles and
insert the three names after `io_submit` in the first `SCMP_ACT_ALLOW` entry.

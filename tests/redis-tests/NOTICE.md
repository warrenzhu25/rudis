# Third-party test suite: licensing notice

The files in this directory (`tests/redis-tests/`) are copied, with small
modifications, from the test suites of [Redis](https://github.com/redis/redis)
and [Valkey](https://github.com/valkey-io/valkey). Rudis uses them only to
check compatibility with Redis and Valkey; they are not compiled into, linked
with, or shipped in the `rudis` binary, Docker image, or release archives.

**These files are not covered by Rudis's MIT license.** Each file keeps the
license of the project it came from:

- Files whose header names the *Redis Source Available License 2.0 (RSALv2)*,
  the *Server Side Public License v1 (SSPLv1)* or the *GNU Affero General
  Public License v3 (AGPLv3)* are under those terms, at your choice, as stated
  in the header (Redis 7.4 and later).
- Files and portions contributed under BSD terms (Redis before 7.4, and
  Valkey) are under the BSD 3-Clause license; see the `REDISCONTRIBUTIONS`
  note referenced in those headers.
- Files without a license header follow the license of the upstream file they
  were copied from.

Copyright in these files remains with Redis Ltd., the Valkey contributors and
the other upstream authors. If you redistribute this directory, keep the
original headers and follow the terms of the license that applies to each
file.

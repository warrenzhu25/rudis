# Applied by scripts/run_redis_integration_suite.sh to its copy of
# integration/rdb.tcl.
#
# "lazy field expiry after load" gives fields c and d a 200 ms TTL, then
# SAVEs and reloads, and expects them still there (expired_subkeys 0) until
# HGETALL expires them lazily. Rudis saves and reloads this one key in about
# 4 ms, but with the CI lanes running at once the TCL client and server were
# delayed past 200 ms: the fields had expired before the reload, which drops
# and counts them (expired_subkeys 2). The same test with a 2 s TTL, and a
# 2.5 s wait for it.
/test "lazy field expiry after load/,/^        }/{
s/HPEXPIRE key 200 FIELDS 2 c d/HPEXPIRE key 2000 FIELDS 2 c d/
s/^\(\s*\)after 500$/\1after 2500/
}

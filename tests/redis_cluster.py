# /// script
# requires-python = ">=3.12,<3.13"
# dependencies = ["redis==8.2.0"]
# ///
"""Run with cargo test --test cluster_routing_test redis_py -- --ignored."""

import sys

from redis import RedisCluster
from redis.exceptions import ResponseError

with RedisCluster(
    host="127.0.0.1", port=int(sys.argv[1]), protocol=2, decode_responses=True
) as rc:
    # One key per primary. Only the first node was supplied at startup.
    keys = ("bar", "c", "foo")
    assert len({rc.get_node_from_key(key).port for key in keys}) == 3
    for key in keys:
        assert rc.set(key, "value")
        assert rc.get(key) == "value"
        assert rc.hset("users", key, "first") == 1
        assert rc.hget("users", key) == "first"
        assert rc.hsetex("users", key, "second") == 1
        assert rc.hget("users", key) == "second"
        assert rc.hexpire("users", 60, key) == [1]

    # GETKEYS must locate the field so the owner can report the real error.
    for args in (
        ("HEXPIRE", "users", -5, "FIELDS", 1, "foo"),
        ("HEXPIREAT", "users", -1, "FIELDS", 1, "foo"),
        ("HSETEX", "users", "FIELDS", 1, "foo", "value", "EX", -1),
    ):
        try:
            rc.execute_command(*args)
        except ResponseError as error:
            assert "invalid expire time" in str(error), error
        else:
            raise AssertionError(f"expected invalid expiry for {args}")

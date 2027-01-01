"""End-to-end tests: real TCP connections against a running server."""

import time

import pytest

from redish.client import RedishClient, RedishError


def client_for(server) -> RedishClient:
    return RedishClient("127.0.0.1", server.port, timeout=5).connect()


def test_ping_set_get_over_tcp(server_factory):
    server = server_factory()
    with client_for(server) as client:
        assert client.ping() == "PONG"
        assert client.set("greeting", "hello") == "OK"
        assert client.get("greeting") == b"hello"
        assert client.exists("greeting") == 1
        assert client.execute("TYPE", "greeting") == "string"
        assert client.delete("greeting") == 1
        assert client.get("greeting") is None


def test_errors_come_back_as_redish_error(server_factory):
    server = server_factory()
    with client_for(server) as client:
        client.set("s", "text")
        with pytest.raises(RedishError, match="WRONGTYPE"):
            client.execute("LPUSH", "s", "x")
        with pytest.raises(RedishError, match="wrong number of arguments"):
            client.execute("GET")
        with pytest.raises(RedishError, match="unknown command"):
            client.execute("DEFINITELYNOTACOMMAND")


def test_expiry_over_tcp(server_factory):
    server = server_factory()
    with client_for(server) as client:
        client.set("temp", "v", "PX", "80")
        assert client.get("temp") == b"v"
        assert 0 < client.execute("PTTL", "temp") <= 80
        time.sleep(0.2)
        assert client.get("temp") is None
        assert client.execute("TTL", "temp") == -2


def test_inline_protocol_commands(server_factory):
    import socket

    server = server_factory()
    with socket.create_connection(("127.0.0.1", server.port), timeout=5) as sock:
        sock.sendall(b"PING\r\n")
        assert sock.recv(64) == b"+PONG\r\n"


def test_large_pipeline_in_one_connection(server_factory):
    server = server_factory()
    with client_for(server) as client:
        for index in range(300):
            assert client.execute("SET", f"key:{index}", f"value:{index}") == "OK"
        for index in range(300):
            assert client.get(f"key:{index}") == f"value:{index}".encode()


def test_pubsub_delivery(server_factory):
    server = server_factory()
    subscriber = client_for(server)
    publisher = client_for(server)
    try:
        assert subscriber.execute("SUBSCRIBE", "news") == [b"subscribe", b"news", 1]
        assert publisher.publish("news", "hello") == 1
        assert subscriber.read_message() == [b"message", b"news", b"hello"]
        assert publisher.publish("nobody-listens", "x") == 0
    finally:
        subscriber.close()
        publisher.close()


def test_pubsub_multiple_channels_and_unsubscribe(server_factory):
    server = server_factory()
    subscriber = client_for(server)
    publisher = client_for(server)
    try:
        assert subscriber.execute("SUBSCRIBE", "a", "b") == [b"subscribe", b"a", 1]
        assert subscriber.read_message() == [b"subscribe", b"b", 2]
        assert publisher.execute("PUBLISH", "b", "msg-b") == 1
        assert subscriber.read_message() == [b"message", b"b", b"msg-b"]
        assert subscriber.execute("UNSUBSCRIBE", "a") == [b"unsubscribe", b"a", 1]
        assert subscriber.execute("UNSUBSCRIBE") == [b"unsubscribe", b"b", 0]
        assert publisher.execute("PUBLISH", "b", "after") == 0
        assert subscriber.execute("UNSUBSCRIBE") == [b"unsubscribe", None, 0]
    finally:
        subscriber.close()
        publisher.close()


def test_subscribe_mode_blocks_other_commands(server_factory):
    server = server_factory()
    subscriber = client_for(server)
    try:
        subscriber.execute("SUBSCRIBE", "news")
        with pytest.raises(RedishError, match="only"):
            subscriber.execute("GET", "x")
        assert subscriber.execute("PING") == "PONG"
    finally:
        subscriber.close()


def test_info_reports_clients_and_keyspace(server_factory):
    server = server_factory()
    with client_for(server) as client:
        client.set("a", "1", "EX", "60")
        client.set("b", "2")
        info = client.info()
        assert "connected_clients:1" in info
        assert "db0:keys=2,expires=1" in info
        assert "aof_enabled:0" in info


def test_aof_persists_data_across_server_restart(tmp_path, server_factory):
    path = tmp_path / "redish.aof"
    first = server_factory(aof_path=str(path))
    client = client_for(first)
    client.execute("SET", "city", "Pune")
    client.execute("EXPIRE", "city", "600")
    client.execute("RPUSH", "tasks", "a", "b")
    client.execute("HSET", "user:1", "name", "Adarsh")
    client.close()
    first.stop()

    second = server_factory(aof_path=str(path))
    with client_for(second) as client:
        assert client.get("city") == b"Pune"
        ttl = client.execute("TTL", "city")
        assert 540 < ttl <= 600
        assert client.execute("LRANGE", "tasks", "0", "-1") == [b"a", b"b"]
        assert client.execute("HGET", "user:1", "name") == b"Adarsh"
        info = client.info()
        assert "aof_enabled:1" in info


def test_quit_closes_connection(server_factory):
    server = server_factory()
    client = client_for(server)
    assert client.execute("QUIT") == "OK"
    with pytest.raises(ConnectionError):
        client.execute("PING")
    client.close()


def test_client_handles_disconnect_cleanly(server_factory):
    server = server_factory()
    client = client_for(server)
    assert client.ping() == "PONG"
    server.stop()
    with pytest.raises(ConnectionError):
        client.ping()
    client.close()

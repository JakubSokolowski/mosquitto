#!/usr/bin/env python3

# Regression test: an ended persistent session must never be resurrected from
# built-in file persistence after an abrupt crash (SIGKILL / OOM / power loss).

from mosq_test_helper import *
import signal

mosq_test.require_features(["WITH_PERSISTENCE"])


def write_config(filename, port, dbfile, autosave_interval=2, autosave_on_changes=True):
    with open(filename, "w") as f:
        f.write(f"listener {port}\n")
        f.write("allow_anonymous true\n")
        f.write("persistence true\n")
        f.write(f"persistence_file {dbfile}\n")
        f.write(f"autosave_interval {autosave_interval}\n")
        f.write(f"autosave_on_changes {'true' if autosave_on_changes else 'false'}\n")


def wait_for_eof(sock, timeout=2.0):
    sock.settimeout(timeout)
    try:
        data = sock.recv(16)
        if data:
            raise RuntimeError(f"Expected EOF after disconnect, got {data!r}")
    except socket.timeout:
        raise RuntimeError("Timed out waiting for broker to close socket after DISCONNECT")


def kill_broker(broker):
    broker.send_signal(signal.SIGKILL)
    broker.wait(timeout=5)


def test_clean_start_end_then_sigkill(proto_ver, autosave_interval, autosave_on_changes):
    port = mosq_test.get_port()
    dbfile = f"mosquitto-session-end-{port}.db"
    conf_file = f"11-persistence-session-end-crash-{port}.conf"
    write_config(conf_file, port, dbfile, autosave_interval, autosave_on_changes)

    client_id = f"resurrect-clean-v{proto_ver}-{autosave_interval}"
    topic = f"sess/probe/v{proto_ver}/{autosave_interval}"

    connect_persist = mqtt_packets.gen_connect(
        client_id, clean_session=False, proto_ver=proto_ver, session_expiry=180
    )
    connect_end = mqtt_packets.gen_connect(
        client_id, clean_session=True, proto_ver=proto_ver, session_expiry=0
    )
    connect_check = mqtt_packets.gen_connect(
        client_id, clean_session=False, proto_ver=proto_ver, session_expiry=60
    )
    connack_no_session = mqtt_packets.gen_connack(flags=0, rc=0, proto_ver=proto_ver)
    subscribe_pkt = mqtt_packets.gen_subscribe(1, topic, 1, proto_ver=proto_ver)
    suback_pkt = mqtt_packets.gen_suback(1, 1, proto_ver=proto_ver)
    disconnect_pkt = mqtt_packets.gen_disconnect(proto_ver=proto_ver)

    pub_connect = mqtt_packets.gen_connect("sentinel-pub", clean_session=True, proto_ver=proto_ver)
    pub_pkt = mqtt_packets.gen_publish(topic, qos=1, mid=1, payload=b"sentinel", proto_ver=proto_ver)
    if proto_ver == 5:
        puback_pkt = mqtt_packets.gen_puback(1, proto_ver=proto_ver, reason_code=mqtt5_rc.NO_MATCHING_SUBSCRIBERS)
    else:
        puback_pkt = mqtt_packets.gen_puback(1, proto_ver=proto_ver)

    for p in (dbfile, dbfile + ".new"):
        if os.path.exists(p):
            os.unlink(p)

    broker = None
    try:
        broker = mosq_test.start_broker(filename=conf_file, use_conf=True, port=port)

        # Phase 0: create persistent session and subscribe.
        sock = mosq_test.do_client_connect(connect_persist, connack_no_session, timeout=10, port=port)
        mosq_test.do_send_receive(sock, subscribe_pkt, suback_pkt, "suback")
        sock.send(disconnect_pkt)
        wait_for_eof(sock)
        sock.close()

        # Ensure the session is written to mosquitto.db (e.g. via SIGUSR1 if autosave_interval is large).
        if not autosave_on_changes:
            broker.send_signal(signal.SIGUSR1)
        deadline = time.time() + 3.0
        while not os.path.exists(dbfile) and time.time() < deadline:
            time.sleep(0.05)
        assert os.path.exists(dbfile), f"{dbfile} was not created"

        # Phase 1: explicitly end the session with clean_start=True.
        sock = mosq_test.do_client_connect(connect_end, connack_no_session, timeout=10, port=port)
        sock.send(disconnect_pkt)
        wait_for_eof(sock)
        sock.close()

        # Immediately SIGKILL broker (no graceful shutdown backup).
        kill_broker(broker)
        broker = None

        # Restart broker from persisted mosquitto.db.
        broker = mosq_test.start_broker(filename=conf_file, use_conf=True, port=port)

        # Phase 2: publish sentinel message to the previously subscribed topic.
        psock = mosq_test.do_client_connect(pub_connect, connack_no_session, timeout=10, port=port)
        mosq_test.do_send_receive(psock, pub_pkt, puback_pkt, "puback")
        psock.send(disconnect_pkt)
        psock.close()

        # Phase 3: reconnect with clean_start=False; session MUST NOT be present
        # and sentinel message MUST NOT be delivered.
        sock = mosq_test.do_client_connect(
            connect_check, connack_no_session, timeout=10, port=port, connack_error="session resurrected"
        )
        mosq_test.do_ping(sock)
        sock.send(disconnect_pkt)
        sock.close()
    finally:
        if broker is not None:
            mosq_test.terminate_broker(broker)
        for p in (conf_file, dbfile, dbfile + ".new"):
            if os.path.exists(p):
                os.unlink(p)


def test_v5_disconnect_zero_expiry_then_sigkill():
    port = mosq_test.get_port()
    dbfile = f"mosquitto-disc-end-{port}.db"
    conf_file = f"11-persistence-session-end-disc-{port}.conf"
    write_config(conf_file, port, dbfile, autosave_interval=2, autosave_on_changes=True)

    client_id = "resurrect-disc-v5"
    topic = "sess/probe/disc"

    connect_persist = mqtt_packets.gen_connect(
        client_id, clean_session=False, proto_ver=5, session_expiry=180
    )
    connack_no_session = mqtt_packets.gen_connack(flags=0, rc=0, proto_ver=5)
    connack_has_session = mqtt_packets.gen_connack(flags=1, rc=0, proto_ver=5)
    subscribe_pkt = mqtt_packets.gen_subscribe(1, topic, 1, proto_ver=5)
    suback_pkt = mqtt_packets.gen_suback(1, 1, proto_ver=5)
    disconnect_keep = mqtt_packets.gen_disconnect(proto_ver=5)
    disc_props = mqtt5_props.gen_uint32_prop(mqtt5_props.SESSION_EXPIRY_INTERVAL, 0)
    disconnect_end = mqtt_packets.gen_disconnect(reason_code=0, proto_ver=5, properties=disc_props)

    for p in (dbfile, dbfile + ".new"):
        if os.path.exists(p):
            os.unlink(p)

    broker = None
    try:
        broker = mosq_test.start_broker(filename=conf_file, use_conf=True, port=port)

        sock = mosq_test.do_client_connect(connect_persist, connack_no_session, timeout=10, port=port)
        mosq_test.do_send_receive(sock, subscribe_pkt, suback_pkt, "suback")
        sock.send(disconnect_keep)
        wait_for_eof(sock)
        sock.close()

        deadline = time.time() + 3.0
        while not os.path.exists(dbfile) and time.time() < deadline:
            time.sleep(0.05)
        assert os.path.exists(dbfile), f"{dbfile} was not created"

        # Reconnect to existing session, then end it via DISCONNECT(session_expiry_interval=0).
        sock = mosq_test.do_client_connect(connect_persist, connack_has_session, timeout=10, port=port)
        sock.send(disconnect_end)
        wait_for_eof(sock)
        sock.close()

        # Immediately SIGKILL broker.
        kill_broker(broker)
        broker = None

        broker = mosq_test.start_broker(filename=conf_file, use_conf=True, port=port)
        sock = mosq_test.do_client_connect(
            connect_persist, connack_no_session, timeout=10, port=port, connack_error="session resurrected after DISCONNECT(0)"
        )
        mosq_test.do_ping(sock)
        sock.send(disconnect_end)
        sock.close()
    finally:
        if broker is not None:
            mosq_test.terminate_broker(broker)
        for p in (conf_file, dbfile, dbfile + ".new"):
            if os.path.exists(p):
                os.unlink(p)


def test_v5_session_expiry_timeout_then_sigkill():
    port = mosq_test.get_port()
    dbfile = f"mosquitto-exp-end-{port}.db"
    conf_file = f"11-persistence-session-end-exp-{port}.conf"
    write_config(conf_file, port, dbfile, autosave_interval=2, autosave_on_changes=True)

    client_id = "resurrect-exp-v5"
    topic = "sess/probe/exp"

    connect_short = mqtt_packets.gen_connect(
        client_id, clean_session=False, proto_ver=5, session_expiry=1
    )
    connect_check = mqtt_packets.gen_connect(
        client_id, clean_session=False, proto_ver=5, session_expiry=60
    )
    connack_no_session = mqtt_packets.gen_connack(flags=0, rc=0, proto_ver=5)
    subscribe_pkt = mqtt_packets.gen_subscribe(1, topic, 1, proto_ver=5)
    suback_pkt = mqtt_packets.gen_suback(1, 1, proto_ver=5)
    disconnect_pkt = mqtt_packets.gen_disconnect(proto_ver=5)

    for p in (dbfile, dbfile + ".new"):
        if os.path.exists(p):
            os.unlink(p)

    broker = None
    try:
        broker = mosq_test.start_broker(filename=conf_file, use_conf=True, port=port)

        sock = mosq_test.do_client_connect(connect_short, connack_no_session, timeout=10, port=port)
        mosq_test.do_send_receive(sock, subscribe_pkt, suback_pkt, "suback")
        sock.send(disconnect_pkt)
        wait_for_eof(sock)
        sock.close()

        deadline = time.time() + 3.0
        while not os.path.exists(dbfile) and time.time() < deadline:
            time.sleep(0.05)
        assert os.path.exists(dbfile), f"{dbfile} was not created"

        # Wait for the 1-second session to expire and be removed from mosquitto.db.
        time.sleep(2.3)

        kill_broker(broker)
        broker = None

        broker = mosq_test.start_broker(filename=conf_file, use_conf=True, port=port)
        sock = mosq_test.do_client_connect(
            connect_check, connack_no_session, timeout=10, port=port, connack_error="expired session resurrected"
        )
        mosq_test.do_ping(sock)
        sock.send(disconnect_pkt)
        sock.close()
    finally:
        if broker is not None:
            mosq_test.terminate_broker(broker)
        for p in (conf_file, dbfile, dbfile + ".new"):
            if os.path.exists(p):
                os.unlink(p)


test_clean_start_end_then_sigkill(proto_ver=5, autosave_interval=2, autosave_on_changes=True)
test_clean_start_end_then_sigkill(proto_ver=4, autosave_interval=2, autosave_on_changes=True)
test_clean_start_end_then_sigkill(proto_ver=5, autosave_interval=1800, autosave_on_changes=False)
test_v5_disconnect_zero_expiry_then_sigkill()
test_v5_session_expiry_timeout_then_sigkill()
exit(0)

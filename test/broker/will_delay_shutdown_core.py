# Check that a clean broker shutdown honours the will delay interval of sessions
# that will be restored when the broker starts again.
#
# MQTT v5 3.1.3.2.2: "The Server delays publishing the Client's Will Message
# until the Will Delay Interval has passed or the Session ends, whichever
# happens first."

from mosq_test_helper import *

will_delay = 4
never_expires = 0xFFFFFFFF

publish_props = mqtt5_props.gen_string_prop(mqtt5_props.CONTENT_TYPE, "text")
will_props = mqtt5_props.gen_uint32_prop(mqtt5_props.WILL_DELAY_INTERVAL, will_delay) + publish_props


def will_packet(client_id):
    return mqtt_packets.gen_publish(f"will/{client_id}", qos=0, payload=b"delayed", proto_ver=5, properties=publish_props)


def connect_subscriber(port):
    connect_packet = mqtt_packets.gen_connect("will-subscriber", proto_ver=5)
    connack_packet = mqtt_packets.gen_connack(rc=0, proto_ver=5)
    sock = mosq_test.do_client_connect(connect_packet, connack_packet, port=port)
    subscribe_packet = mqtt_packets.gen_subscribe(1, "will/#", 0, proto_ver=5)
    suback_packet = mqtt_packets.gen_suback(1, 0, proto_ver=5)
    mosq_test.do_send_receive(sock, subscribe_packet, suback_packet, "suback")
    return sock


def connect_client(port, client_id, session_expiry=60, session_present=False, with_will=True):
    will = {}
    if with_will:
        will = {"will_topic": f"will/{client_id}", "will_payload": b"delayed", "will_properties": will_props}
    connect_packet = mqtt_packets.gen_connect(client_id, proto_ver=5, clean_session=False,
        session_expiry=session_expiry, **will)
    connack_packet = mqtt_packets.gen_connack(rc=0, proto_ver=5, flags=1 if session_present else 0)
    return mosq_test.do_client_connect(connect_packet, connack_packet, port=port)


def check_wills(sock, until, client_ids):
    """Check that exactly one will per client in client_ids arrives by `until`,
    or by the broker closing the connection if `until` is None"""
    data = b""
    sock.settimeout(10)
    while until is None or time.time() < until:
        if until is not None:
            sock.settimeout(max(until - time.time(), 0.01))
        try:
            recv_data = sock.recv(4096)
        except socket.timeout:
            break
        except ConnectionResetError:
            break
        if len(recv_data) == 0:
            break
        data += recv_data

    for client_id in client_ids:
        if data.count(will_packet(client_id)) != 1:
            raise mosq_test.TestError(f"expected one will from {client_id}, received {data}")
        data = data.replace(will_packet(client_id), b"")
    if b"will/" in data:
        raise mosq_test.TestError(f"unexpected will: {data}")


class Broker:
    def __init__(self, port, conf_file):
        self.port = port
        self.conf_file = conf_file
        self.proc = None

    def start(self):
        self.proc = mosq_test.start_broker(filename=self.conf_file, use_conf=True, port=self.port)

    def stop(self):
        proc = self.proc
        self.proc = None
        (rc, _) = mosq_test.terminate_broker(proc)
        # A non-zero return code includes errors found by sanitizers
        if rc or proc.returncode:
            print(mosq_test.broker_log(proc))
            raise mosq_test.TestError(f"broker exited with {rc} {proc.returncode}")

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        if self.proc is not None:
            mosq_test.terminate_broker(self.proc)
            print(mosq_test.broker_log(self.proc))


def test_not_persisted(port, conf_file):
    # The session ends at shutdown, so that is when the will must be sent.
    with Broker(port, conf_file) as broker:
        sub_sock = connect_subscriber(port)
        sock = connect_client(port, "connected")
        broker.stop()
        check_wills(sub_sock, None, ["connected"])
        sock.close()


def test_persisted(port, conf_file):
    with Broker(port, conf_file) as broker:
        sub_sock = connect_subscriber(port)
        socks = [
            connect_client(port, "connected"),
            connect_client(port, "connected-never-expires", session_expiry=never_expires),
            connect_client(port, "reconnects"),
        ]
        connect_client(port, "lost").close()
        # A normal disconnect discards the will
        for (client_id, session_expiry) in [("clean", 60), ("clean-never-expires", never_expires)]:
            sock = connect_client(port, client_id, session_expiry)
            mosq_test.do_send(sock, mqtt_packets.gen_disconnect(proto_ver=5))
            socks.append(sock)
        # Resuming a session replaces the will, here with no will
        socks.append(connect_client(port, "replaced", never_expires))
        socks.append(connect_client(port, "replaced", never_expires, session_present=True, with_will=False))
        # Make sure the broker has processed the disconnects
        time.sleep(0.5)

        expected = ["connected", "connected-never-expires", "lost"]
        stop_time = time.time()
        broker.stop()
        check_wills(sub_sock, None, [])
        for sock in socks:
            sock.close()

        broker.start()
        sub_sock = connect_subscriber(port)
        reconnect_sock = connect_client(port, "reconnects", session_present=True)
        # The delay has a resolution of one second, and "lost" started first.
        check_wills(sub_sock, stop_time + will_delay - 2, [])
        check_wills(sub_sock, time.time() + 4, expected)

        # They must not be sent again
        broker.stop()
        broker.start()
        sub_sock = connect_subscriber(port)
        check_wills(sub_sock, time.time() + 1.5, [])
        broker.stop()
        reconnect_sock.close()

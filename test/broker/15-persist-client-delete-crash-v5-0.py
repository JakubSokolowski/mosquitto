#!/usr/bin/env python3

# Verify that once an MQTT 5.0 persistent session is explicitly ended via
# Clean Start (clean_session=True, session_expiry_interval=0), an immediate
# ungraceful crash (SIGKILL) before flush_period elapses does NOT resurrect
# the ended session or its subscriptions on restart.

from mosq_test_helper import *
persist_help = persist_module()

port, _ = mosq_test.get_port(2)
conf_file = os.path.basename(__file__).replace('.py', '.conf')
persist_help.write_config(
    conf_file,
    port,
    {
        "plugin_opt_flush_period": 60,
        "plugin_opt_sync": "full",
    },
)

rc = 1

persist_help.init(port)

keepalive = 10
client_id = "persist-client-delete-crash-v5-0"
pub_id = "persist-client-delete-crash-pub"
topic = "sess/delete/crash/probe"
proto_ver = 5

connect_persist_props = mqtt5_props.gen_uint32_prop(mqtt5_props.SESSION_EXPIRY_INTERVAL, 180)
connect_persist = mqtt_packets.gen_connect(
    client_id, keepalive=keepalive, proto_ver=proto_ver, clean_session=False, properties=connect_persist_props
)
connect_clean_props = mqtt5_props.gen_uint32_prop(mqtt5_props.SESSION_EXPIRY_INTERVAL, 0)
connect_clean = mqtt_packets.gen_connect(
    client_id, keepalive=keepalive, proto_ver=proto_ver, clean_session=True, properties=connect_clean_props
)
connect_probe = mqtt_packets.gen_connect(
    client_id, keepalive=keepalive, proto_ver=proto_ver, clean_session=False, properties=connect_clean_props
)
connect_pub = mqtt_packets.gen_connect(
    pub_id, keepalive=keepalive, proto_ver=proto_ver, clean_session=True, properties=connect_clean_props
)

connack_no_session = mqtt_packets.gen_connack(rc=0, flags=0, proto_ver=proto_ver)
connack_has_session = mqtt_packets.gen_connack(rc=0, flags=1, proto_ver=proto_ver)
disconnect_packet = mqtt_packets.gen_disconnect(proto_ver=proto_ver)

mid = 1
subscribe_packet = mqtt_packets.gen_subscribe(mid, topic, 1, proto_ver=proto_ver)
suback_packet = mqtt_packets.gen_suback(mid, 1, proto_ver=proto_ver)

publish_packet = mqtt_packets.gen_publish(topic, qos=1, mid=2, payload="sentinel", proto_ver=proto_ver)
puback_packet = mqtt_packets.gen_puback(mid=2, proto_ver=proto_ver, reason_code=mqtt5_rc.NO_MATCHING_SUBSCRIBERS)

broker = mosq_test.start_broker(filename=os.path.basename(__file__), use_conf=True, port=port)

try:
    # Phase 0: Create persistent session + QoS 1 subscription and disconnect cleanly.
    sock = mosq_test.do_client_connect(connect_persist, connack_no_session, timeout=5, port=port, connack_error="connack phase 0")
    mosq_test.do_send_receive(sock, subscribe_packet, suback_packet, "suback phase 0")
    sock.send(disconnect_packet)
    sock.close()

    # Graceful restart to guarantee the persistent session is committed on disk.
    (broker_terminate_rc, _) = mosq_test.terminate_broker(broker)
    broker = None
    assert broker_terminate_rc == 0
    persist_help.check_counts(port, clients=1, subscriptions=1)

    broker = mosq_test.start_broker(filename=os.path.basename(__file__), use_conf=True, port=port)

    # Phase 1: Explicitly end the session with cleanStart=True, sessionExpiryInterval=0.
    sock = mosq_test.do_client_connect(connect_clean, connack_no_session, timeout=5, port=port, connack_error="connack phase 1")
    sock.send(disconnect_packet)
    sock.close()

    # Immediately SIGKILL the broker well before flush_period (60s) expires!
    broker.kill()
    broker.wait(timeout=5)
    broker = None

    # Restart broker after abrupt crash.
    broker = mosq_test.start_broker(filename=os.path.basename(__file__), use_conf=True, port=port)

    # Phase 2: Publish sentinel QoS 1 message to the old topic.
    pub_sock = mosq_test.do_client_connect(connect_pub, connack_no_session, timeout=5, port=port, connack_error="connack pub")
    mosq_test.do_send_receive(pub_sock, publish_packet, puback_packet, "puback sentinel")
    pub_sock.send(disconnect_packet)
    pub_sock.close()

    # Phase 3: Reconnect with cleanStart=False, sessionExpiryInterval=0.
    # The ended session MUST NOT be resurrected (sessionPresent MUST be 0),
    # and the sentinel message MUST NOT be delivered before PINGRESP.
    sock = mosq_test.do_client_connect(connect_probe, connack_no_session, timeout=5, port=port, connack_error="connack phase 3 (session resurrected!)")
    mosq_test.do_ping(sock)
    sock.send(disconnect_packet)
    sock.close()

    (broker_terminate_rc, _) = mosq_test.terminate_broker(broker)
    broker = None
    persist_help.check_counts(port, clients=0, subscriptions=0)

    rc = broker_terminate_rc
finally:
    if broker is not None:
        mosq_test.terminate_broker(broker)
        if mosq_test.wait_for_subprocess(broker):
            print("broker not terminated")
            if rc == 0:
                rc = 1
    os.remove(conf_file)
    rc += persist_help.cleanup(port)

    if rc:
        print(mosq_test.broker_log(broker))

exit(rc)

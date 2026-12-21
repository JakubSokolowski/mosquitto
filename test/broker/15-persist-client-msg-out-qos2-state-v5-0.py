#!/usr/bin/env python3

# Check that the delivery state of an outgoing QoS 2 message is kept when the
# broker restarts, both cleanly and after a crash.
#
# Once the client has sent a PUBREC, the broker must only ever send a PUBREL. If
# it sent the PUBLISH again the client would deliver the message twice.
# If the client has not sent a PUBREC, the PUBLISH must be sent again with the
# dup flag set.

from mosq_test_helper import *
persist_help = persist_module()

port, _ = mosq_test.get_port(2)
conf_file = os.path.basename(__file__).replace('.py', '.conf')

client_id = "persist-cmsg-qos2-state-v5-0"
helper_id = "persist-cmsg-qos2-state-v5-0-helper"
topic = "client-msg/2"
proto_ver = 5

connect_props = mqtt5_props.gen_uint32_prop(mqtt5_props.SESSION_EXPIRY_INTERVAL, 60)
connect_packet = mqtt_packets.gen_connect(client_id, proto_ver=proto_ver, clean_session=False, properties=connect_props)
connack_packet1 = mqtt_packets.gen_connack(rc=0, proto_ver=proto_ver)
connack_packet2 = mqtt_packets.gen_connack(rc=0, flags=1, proto_ver=proto_ver)

mid = 1
subscribe_packet = mqtt_packets.gen_subscribe(mid, topic, qos=2, proto_ver=proto_ver)
suback_packet = mqtt_packets.gen_suback(mid=mid, qos=2, proto_ver=proto_ver)

connect_packet_helper = mqtt_packets.gen_connect(helper_id, proto_ver=proto_ver, clean_session=True)

publish_packet = mqtt_packets.gen_publish(topic=topic, qos=2, payload="message", mid=mid, proto_ver=proto_ver)
publish_packet_dup = mqtt_packets.gen_publish(topic=topic, qos=2, payload="message", mid=mid, proto_ver=proto_ver, dup=1)
pubrec_packet = mqtt_packets.gen_pubrec(mid=mid, proto_ver=proto_ver)
pubrel_packet = mqtt_packets.gen_pubrel(mid=mid, proto_ver=proto_ver)
pubcomp_packet = mqtt_packets.gen_pubcomp(mid=mid, proto_ver=proto_ver)


def do_test(name, kill, send_pubrec, flush_period):
    broker = None
    rc = 1

    # A long flush period means that after a crash we can only rely on what the
    # plugin chose to commit straight away.
    persist_help.write_config(conf_file, port, {"plugin_opt_flush_period": flush_period})
    persist_help.init(port)

    try:
        broker = mosq_test.start_broker(filename=os.path.basename(__file__), use_conf=True, port=port)

        sock = mosq_test.do_client_connect(connect_packet, connack_packet1, timeout=5, port=port, connack_error="connack 1")
        mosq_test.do_send_receive(sock, subscribe_packet, suback_packet, "suback")

        helper = mosq_test.do_client_connect(connect_packet_helper, connack_packet1, timeout=5, port=port, connack_error="helper connack")
        mosq_test.do_send_receive(helper, publish_packet, pubrec_packet, "pubrec helper")
        mosq_test.do_send_receive(helper, pubrel_packet, pubcomp_packet, "pubcomp helper")
        helper.close()

        mosq_test.expect_packet(sock, "publish", publish_packet)
        if send_pubrec:
            mosq_test.do_send_receive(sock, pubrec_packet, pubrel_packet, "pubrel")
            # Do not send the PUBCOMP

        if kill:
            broker.kill()
            broker.wait()
        else:
            (broker_terminate_rc, stde) = mosq_test.terminate_broker(broker)
            if broker_terminate_rc:
                raise mosq_test.TestError(broker_terminate_rc)
        sock.close()

        broker = mosq_test.start_broker(filename=os.path.basename(__file__), use_conf=True, port=port)
        sock = mosq_test.do_client_connect(connect_packet, connack_packet2, timeout=5, port=port, connack_error="connack 2")
        if not send_pubrec:
            mosq_test.expect_packet(sock, "publish dup", publish_packet_dup)
            sock.send(pubrec_packet)
        mosq_test.expect_packet(sock, "pubrel after restart", pubrel_packet)
        sock.send(pubcomp_packet)
        # If there are any more messages, the ping will fail
        mosq_test.do_ping(sock)
        sock.close()

        # Everything is complete, so there must be nothing left to send
        sock = mosq_test.do_client_connect(connect_packet, connack_packet2, timeout=5, port=port, connack_error="connack 3")
        mosq_test.do_ping(sock)
        sock.close()

        (broker_terminate_rc, stde) = mosq_test.terminate_broker(broker)
        persist_help.check_counts(port, clients=1, subscriptions=1)
        rc = broker_terminate_rc
        if rc == 0:
            broker = None
    except Exception as e:
        print(f"{name}: {e!r}")
    finally:
        if broker is not None:
            if broker.poll() is None:
                mosq_test.terminate_broker(broker)
            print(f"{name} failed")
            print(mosq_test.broker_log(broker))
        os.remove(conf_file)
        rc += persist_help.cleanup(port)
    return rc


rc = 0
rc += do_test("clean restart, awaiting pubcomp", kill=False, send_pubrec=True, flush_period=5)
rc += do_test("clean restart, awaiting pubrec", kill=False, send_pubrec=False, flush_period=5)
rc += do_test("crash, awaiting pubcomp", kill=True, send_pubrec=True, flush_period=3600)
exit(rc)

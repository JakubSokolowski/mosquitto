#!/usr/bin/env python3

# Check that a will delay interval is honoured across a clean broker restart
# when using the built in persistence, and that the will is sent at shutdown if
# there is no persistence, because the session ends then.

from mosq_test_helper import *
from will_delay_shutdown_core import test_not_persisted, test_persisted

mosq_test.require_features(["WITH_PERSISTENCE"])

port = mosq_test.get_port()
conf_file = os.path.basename(__file__).replace(".py", f"_{port}.conf")
db_file = f"mosquitto-{port}.db"


def write_config(persistence):
    with open(conf_file, "w") as f:
        f.write(f"listener {port}\n")
        f.write("allow_anonymous true\n")
        if persistence:
            f.write("persistence true\n")
            f.write(f"persistence_file {db_file}\n")


try:
    write_config(persistence=False)
    test_not_persisted(port, conf_file)
    write_config(persistence=True)
    test_persisted(port, conf_file)
finally:
    os.remove(conf_file)
    if os.path.exists(db_file):
        os.unlink(db_file)

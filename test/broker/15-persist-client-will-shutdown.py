#!/usr/bin/env python3

# Check that a will delay interval is honoured across a clean broker restart
# when using a persistence plugin.

from mosq_test_helper import *
from persist_module_helper import *
from will_delay_shutdown_core import test_persisted

persist_help = persist_module()

port = mosq_test.get_port()
conf_file = os.path.basename(__file__).replace(".py", f"_{port}.conf")
persist_help.write_config(conf_file, port)
persist_help.init(port)

try:
    test_persisted(port, conf_file)
finally:
    os.remove(conf_file)
    persist_help.cleanup(port)

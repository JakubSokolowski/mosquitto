/*
Copyright (c) 2021 Roger Light <roger@atchoo.org>

All rights reserved. This program and the accompanying materials
are made available under the terms of the Eclipse Public License 2.0
and Eclipse Distribution License v1.0 which accompany this distribution.

The Eclipse Public License is available at
   https://www.eclipse.org/legal/epl-2.0/
and the Eclipse Distribution License is available at
  http://www.eclipse.org/org/documents/edl-v10.php.

SPDX-License-Identifier: EPL-2.0 OR BSD-3-Clause

Contributors:
   Roger Light - initial implementation and documentation.
*/

#include <string.h>
#include <sqlite3.h>
#include <stdlib.h>

#include "mosquitto/mqtt_protocol.h"
#include "mosquitto.h"
#include "mosquitto/broker.h"
#include "persist_sqlite.h"


/* Commit everything in the current transaction, then start a new one. */
int persist_sqlite__commit(struct mosquitto_sqlite *ms)
{
	int rc;

	/* If an earlier error has caused SQLite to roll back and close the
	 * transaction there is nothing to end. */
	if(!sqlite3_get_autocommit(ms->db)){
		rc = sqlite3_exec(ms->db, "END;", NULL, NULL, NULL);
		if(rc != SQLITE_OK){
			mosquitto_log_printf(MOSQ_LOG_ERR, "Sqlite persistence: Error committing transaction: %s", sqlite3_errstr(rc));
			if(sqlite3_get_autocommit(ms->db)){
				sqlite3_exec(ms->db, "BEGIN;", NULL, NULL, NULL);
			}
			/* event_count is left as is so the commit is retried at the next tick. */
			return MOSQ_ERR_UNKNOWN;
		}
	}
	ms->event_count = 0;
	sqlite3_exec(ms->db, "BEGIN;", NULL, NULL, NULL);

	return MOSQ_ERR_SUCCESS;
}


int persist_sqlite__tick_cb(int event, void *event_data, void *userdata)
{
	struct mosquitto_evt_tick *ed = event_data;
	struct mosquitto_sqlite *ms = userdata;

	UNUSED(event);

	if(ms->event_count > 0){
		persist_sqlite__commit(ms);
	}

	ed->next_s = ms->flush_period;

	return MOSQ_ERR_SUCCESS;
}

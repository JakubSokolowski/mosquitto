/*
Copyright (c) 2019-2021 Roger Light <roger@atchoo.org>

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

#include "config.h"

#include <math.h>
#include <stdio.h>
#include <utlist.h>

#include "mosquitto_broker_internal.h"
#include "will_mosq.h"

static struct will_delay_list *delay_list = NULL;
static time_t last_check = 0;


static int will_delay__cmp(struct will_delay_list *i1, struct will_delay_list *i2)
{
	if(i1->context->will_delay_time == i2->context->will_delay_time){
		return 0;
	}else if(i1->context->will_delay_time > i2->context->will_delay_time){
		return 1;
	}else{
		return -1;
	}
}


static int will_delay__insert(struct mosquitto *context, time_t will_delay_time)
{
	struct will_delay_list *item;

	if(context->will_delay_entry){
		return MOSQ_ERR_SUCCESS;
	}

	item = mosquitto_calloc(1, sizeof(struct will_delay_list));
	if(!item){
		return MOSQ_ERR_NOMEM;
	}

	item->context = context;
	context->will_delay_entry = item;
	context->will_delay_time = will_delay_time;

	DL_INSERT_INORDER(delay_list, item, will_delay__cmp);

	return MOSQ_ERR_SUCCESS;
}


int will_delay__add(struct mosquitto *context)
{
	int rc;

	if(context->will_delay_entry){
		return MOSQ_ERR_SUCCESS;
	}

	rc = will_delay__insert(context, db.now_real_s + context->will_delay_interval);
	if(rc){
		return rc;
	}

	loop__update_next_event((time_t)context->will_delay_interval*1000);
	plugin_persist__handle_client_update(context);

	return MOSQ_ERR_SUCCESS;
}


/* Call on broker startup only, after all persisted clients have been loaded.
 *
 * Restart the delay for every restored will. A client that was still connected
 * when the broker stopped unexpectedly has no will_delay_time, so its network
 * connection is considered closed as of now. */
void will_delay__restore(void)
{
	struct mosquitto *context, *context_tmp;

	HASH_ITER(hh_id, db.contexts_by_id, context, context_tmp){
		if(context->will == NULL || context->will_delay_interval == 0){
			continue;
		}
		if(context->will_delay_time > 0){
			will_delay__insert(context, context->will_delay_time);
		}else{
			will_delay__add(context);
		}
	}
}


/* Will this session, including its will, be available after a clean restart? */
static bool will_delay__is_persisted(const struct mosquitto *context)
{
	if(context->session_expiry_interval == MQTT_SESSION_EXPIRY_IMMEDIATE){
		return false;
	}
#ifdef WITH_PERSISTENCE
	/* Must match the clients saved by persist__client_save() */
	if(db.config->persistence && db.config->persistence_filepath && context->clean_start == false){
		return true;
	}
#endif
	return context->is_persisted && db.config->security_options.plugin_callbacks.persist_will_add;
}


/* Call on broker shutdown only
 *
 * If a session does not outlive the broker then it ends now, so its will must
 * be sent now. Otherwise the will stays pending, to be persisted. */
void will_delay__send_on_shutdown(void)
{
	struct will_delay_list *item, *tmp;

	DL_FOREACH_SAFE(delay_list, item, tmp){
		struct mosquitto *context = item->context;

		if(will_delay__is_persisted(context)){
			continue;
		}

		DL_DELETE(delay_list, item);
		mosquitto_FREE(item);

		/* Clear the interval before sending, otherwise context__send_will()
		 * would add the context straight back onto this list. */
		context->will_delay_interval = 0;
		context->will_delay_entry = NULL;
		context__send_will(context);
	}
}


/* Call on broker shutdown only, after pending wills have been persisted.
 * Discards the in-memory copies so that freeing the clients doesn't send them. */
void will_delay__clear_all(void)
{
	struct will_delay_list *item, *tmp;

	DL_FOREACH_SAFE(delay_list, item, tmp){
		struct mosquitto *context = item->context;

		will_delay__remove(context);
		will__clear(context);
	}
}


void will_delay__check(void)
{
	struct will_delay_list *item, *tmp;

	if(db.now_real_s <= last_check){
		if(delay_list){
			loop__update_next_event(1000);
		}
		return;
	}

	last_check = db.now_real_s;

	DL_FOREACH_SAFE(delay_list, item, tmp){
		if(item->context->will_delay_time <= db.now_real_s){
			struct mosquitto *context = item->context;

			DL_DELETE(delay_list, item);
			mosquitto_FREE(item);

			context->will_delay_interval = 0;
			context->will_delay_entry = NULL;
			context__send_will(context);

			if(context->session_expiry_interval == MQTT_SESSION_EXPIRY_IMMEDIATE){
				context__add_to_disused(context);
			}
		}else{
			loop__update_next_event((item->context->will_delay_time - db.now_real_s)*1000);
			return;
		}
	}
}


void will_delay__remove(struct mosquitto *mosq)
{
	if(mosq->will_delay_entry != NULL){
		DL_DELETE(delay_list, mosq->will_delay_entry);
		mosquitto_FREE(mosq->will_delay_entry);
	}
}


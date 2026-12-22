/*
Copyright (c) 2016-2021 Roger Light <roger@atchoo.org>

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

#include <stdint.h>
#include <string.h>
#include <time.h>

#include "mosquitto_broker_internal.h"
#include "mosquitto/broker.h"
#include "utlist.h"


static void plugin_tick__monotonic_ns(time_t *s, long *ns)
{
#ifdef CLOCK_MONOTONIC
	struct timespec tp;

	if(clock_gettime(CLOCK_MONOTONIC, &tp) == 0){
		*s = tp.tv_sec;
		*ns = tp.tv_nsec;
		return;
	}
#endif
	*s = mosquitto_time();
	*ns = 0;
}


static void plugin__handle_tick_single(struct mosquitto__security_options *opts)
{
	struct mosquitto_evt_tick event_data;
	struct mosquitto__callback *cb_base, *cb_next;

	memset(&event_data, 0, sizeof(event_data));

	// Using DL_FOREACH_SAFE here, as tick callbacks might unregister themself
	DL_FOREACH_SAFE(opts->plugin_callbacks.tick, cb_base, cb_next){
		time_t mono_s;
		long mono_ns;

		plugin_tick__monotonic_ns(&mono_s, &mono_ns);

		if(mosquitto_time_cmp(mono_s, mono_ns,
				cb_base->data.next_tick.tv_sec, cb_base->data.next_tick.tv_nsec) >= 0){

			mosquitto_time_ns(&event_data.now_s, &event_data.now_ns);
			event_data.next_s = 0;
			event_data.next_ms = 0;
			cb_base->cb(MOSQ_EVT_TICK, &event_data, cb_base->userdata);
			loop__update_next_event(event_data.next_s * 1000 + event_data.next_ms);

			cb_base->data.next_tick.tv_sec = mono_s + event_data.next_s;
			cb_base->data.next_tick.tv_nsec = mono_ns + 1000000L * event_data.next_ms;
			if(cb_base->data.next_tick.tv_nsec >= 1000000000L){
				cb_base->data.next_tick.tv_sec += cb_base->data.next_tick.tv_nsec / 1000000000L;
				cb_base->data.next_tick.tv_nsec %= 1000000000L;
			}
		}else{
			int64_t diff_ns = (int64_t)(cb_base->data.next_tick.tv_sec - mono_s) * 1000000000LL
					+ (int64_t)(cb_base->data.next_tick.tv_nsec - mono_ns);
			if(diff_ns > 0){
				time_t remaining_ms = (time_t)((diff_ns + 999999LL) / 1000000LL);
				loop__update_next_event(remaining_ms);
			}
		}
	}
}


void plugin__handle_tick(void)
{
	struct mosquitto__security_options *opts;

	/* Global plugins */
	plugin__handle_tick_single(&db.config->security_options);

	for(int i=0; i<db.config->listener_count; i++){
		opts = db.config->listeners[i].security_options;
		if(opts && opts->plugin_callbacks.tick){
			plugin__handle_tick_single(opts);
		}
	}
}

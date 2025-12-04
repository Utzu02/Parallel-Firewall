/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef __SO_CONSUMER_H__
#define __SO_CONSUMER_H__

#include <pthread.h>
#include <stdbool.h>

#include "ring_buffer.h"
#include "packet.h"

typedef struct so_work_item_t {
	size_t seq_no;
	char data[PKT_SZ];
} so_work_item_t;

typedef struct so_log_entry_t {
	bool ready;
	int len;
	char data[256];
} so_log_entry_t;

typedef struct so_consumer_ctx_t {
	struct so_ring_buffer_t *producer_rb;

	int out_fd;
	pthread_mutex_t log_mutex;
	pthread_cond_t log_cond;
	size_t next_to_log;
	so_log_entry_t *pending;
	size_t pending_cap;
	int active_consumers;
	bool use_logger;
	pthread_t logger_tid;
} so_consumer_ctx_t;

int create_consumers(pthread_t *tids,
					int num_consumers,
					so_ring_buffer_t *rb,
					const char *out_filename,
					size_t packet_count);
void destroy_consumer_ctx(void);

#endif /* __SO_CONSUMER_H__ */

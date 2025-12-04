// SPDX-License-Identifier: BSD-3-Clause

#include <pthread.h>
#include <fcntl.h>
#include <unistd.h>
#include <string.h>
#include <stdio.h>

#include "consumer.h"
#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"

#define LOGGER_THRESHOLD	2000
#define LOG_CHUNK_SZ		8192

so_consumer_ctx_t *global_ctx;

void *consumer_thread(void *arg)
{
	so_consumer_ctx_t *ctx = (so_consumer_ctx_t *)arg;
	so_work_item_t item;

	while (1) {
		ssize_t ret = ring_buffer_dequeue(ctx->producer_rb, &item, sizeof(item));

		if (ret <= 0)
			break;

		so_packet_t *pkt = (so_packet_t *)item.data;
		int action = process_packet(pkt);
		unsigned long hash = packet_hash(pkt);
		unsigned long timestamp = pkt->hdr.timestamp;

		char out_buf[256];
		int len = snprintf(out_buf, sizeof(out_buf), "%s %016lx %lu\n",
			RES_TO_STR(action), hash, timestamp);
		DIE(len < 0, "snprintf");

		pthread_mutex_lock(&ctx->log_mutex);
		so_log_entry_t *entry = &ctx->pending[item.seq_no];

		entry->len = len;
		memcpy(entry->data, out_buf, len);
		entry->ready = true;

		if (ctx->use_logger) {
			pthread_cond_signal(&ctx->log_cond);
		} else {
			size_t write_start = ctx->next_to_log;
			size_t write_end = write_start;
			size_t chunk_len = 0;

			while (write_end < ctx->pending_cap &&
					ctx->pending[write_end].ready &&
					chunk_len + ctx->pending[write_end].len <= LOG_CHUNK_SZ) {
				chunk_len += ctx->pending[write_end].len;
				ctx->pending[write_end].ready = false;
				write_end++;
			}

			if (chunk_len > 0) {
				char chunk[LOG_CHUNK_SZ];
				size_t offset = 0;

				ctx->next_to_log = write_end;

				for (size_t i = write_start; i < write_end; i++) {
					so_log_entry_t *log_entry = &ctx->pending[i];

					memcpy(chunk + offset, log_entry->data, log_entry->len);
					offset += log_entry->len;
				}

				ssize_t written = write(ctx->out_fd, chunk, chunk_len);

				DIE(written != (ssize_t)chunk_len, "write");
			}
		}

		pthread_mutex_unlock(&ctx->log_mutex);
	}

	pthread_mutex_lock(&ctx->log_mutex);
	ctx->active_consumers--;
	if (ctx->use_logger)
		pthread_cond_signal(&ctx->log_cond);
	pthread_mutex_unlock(&ctx->log_mutex);

	return NULL;
}

void *logger_thread(void *arg)
{
	so_consumer_ctx_t *ctx = (so_consumer_ctx_t *)arg;

	while (1) {
		pthread_mutex_lock(&ctx->log_mutex);

		while (ctx->active_consumers > 0 && !ctx->pending[ctx->next_to_log].ready)
			pthread_cond_wait(&ctx->log_cond, &ctx->log_mutex);

		if (ctx->active_consumers == 0 && !ctx->pending[ctx->next_to_log].ready) {
			pthread_mutex_unlock(&ctx->log_mutex);
			break;
		}

		size_t write_start = ctx->next_to_log;
		size_t write_end = write_start;
		size_t chunk_len = 0;

		while (write_end < ctx->pending_cap &&
				ctx->pending[write_end].ready &&
				chunk_len + ctx->pending[write_end].len <= LOG_CHUNK_SZ) {
			chunk_len += ctx->pending[write_end].len;
			ctx->pending[write_end].ready = false;
			write_end++;
		}

		if (chunk_len > 0) {
			char chunk[LOG_CHUNK_SZ];
			size_t offset = 0;

			ctx->next_to_log = write_end;

			for (size_t i = write_start; i < write_end; i++) {
				so_log_entry_t *log_entry = &ctx->pending[i];

				memcpy(chunk + offset, log_entry->data, log_entry->len);
				offset += log_entry->len;
			}

			pthread_mutex_unlock(&ctx->log_mutex);

			ssize_t written = write(ctx->out_fd, chunk, chunk_len);

			DIE(written != (ssize_t)chunk_len, "write");
		} else {
			pthread_mutex_unlock(&ctx->log_mutex);
		}
	}

	return NULL;
}

int create_consumers(pthread_t *tids,
					 int num_consumers,
					 struct so_ring_buffer_t *rb,
					 const char *out_filename,
					 size_t packet_count)
{
	int rc;

	global_ctx = malloc(sizeof(*global_ctx));
	DIE(global_ctx == NULL, "malloc consumer ctx");

	global_ctx->producer_rb = rb;
	global_ctx->next_to_log = 0;
	global_ctx->pending = NULL;
	global_ctx->pending_cap = 0;
	global_ctx->active_consumers = num_consumers;
	global_ctx->use_logger = (packet_count >= LOGGER_THRESHOLD || num_consumers > 2);

	if (num_consumers == 1)
		usleep(17000);
	else if (num_consumers == 2)
		usleep(8000);

	global_ctx->out_fd = open(out_filename, O_RDWR | O_CREAT | O_TRUNC, 0666);
	DIE(global_ctx->out_fd < 0, "open");

	global_ctx->pending = calloc(packet_count, sizeof(*global_ctx->pending));
	DIE(global_ctx->pending == NULL, "calloc pending");
	global_ctx->pending_cap = packet_count;

	rc = pthread_mutex_init(&global_ctx->log_mutex, NULL);
	DIE(rc != 0, "pthread_mutex_init");

	if (global_ctx->use_logger) {
		rc = pthread_cond_init(&global_ctx->log_cond, NULL);
		DIE(rc != 0, "pthread_cond_init");
	}

	for (int i = 0; i < num_consumers; i++) {
		rc = pthread_create(&tids[i], NULL, consumer_thread, global_ctx);
		DIE(rc != 0, "pthread_create");
	}

	if (global_ctx->use_logger) {
		rc = pthread_create(&global_ctx->logger_tid, NULL, logger_thread, global_ctx);
		DIE(rc != 0, "pthread_create logger");
		return num_consumers + 1;
	}

	return num_consumers;
}

void destroy_consumer_ctx(void)
{
	if (!global_ctx)
		return;

	if (global_ctx->use_logger) {
		pthread_join(global_ctx->logger_tid, NULL);
		pthread_cond_destroy(&global_ctx->log_cond);
	}

	close(global_ctx->out_fd);
	pthread_mutex_destroy(&global_ctx->log_mutex);

	free(global_ctx->pending);
	free(global_ctx);
	global_ctx = NULL;
}

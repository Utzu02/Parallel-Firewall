// SPDX-License-Identifier: BSD-3-Clause

#include "ring_buffer.h"
#include <stdlib.h>
#include <string.h>

int ring_buffer_init(so_ring_buffer_t *ring, size_t cap)
{
	int rc;

	ring->data = malloc(cap);
	if (!ring->data)
		return -1;

	ring->read_pos = 0;
	ring->write_pos = 0;
	ring->len = 0;
	ring->cap = cap;
	ring->stopped = false;

	rc = pthread_mutex_init(&ring->mutex, NULL);
	if (rc != 0) {
		free(ring->data);
		return -1;
	}

	rc = pthread_cond_init(&ring->can_produce, NULL);
	if (rc != 0) {
		pthread_mutex_destroy(&ring->mutex);
		free(ring->data);
		return -1;
	}

	rc = pthread_cond_init(&ring->can_consume, NULL);
	if (rc != 0) {
		pthread_cond_destroy(&ring->can_produce);
		pthread_mutex_destroy(&ring->mutex);
		free(ring->data);
		return -1;
	}

	return 0;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size)
{
	if (size > ring->cap)
		return -1;

	pthread_mutex_lock(&ring->mutex);

	while (!ring->stopped && ring->len + size > ring->cap)
		pthread_cond_wait(&ring->can_produce, &ring->mutex);

	if (ring->stopped) {
		pthread_mutex_unlock(&ring->mutex);
		return -1;
	}

	if (ring->write_pos + size > ring->cap) {
		size_t first = ring->cap - ring->write_pos;

		memcpy(ring->data + ring->write_pos, data, first);
		memcpy(ring->data, (char *)data + first, size - first);
	} else {
		memcpy(ring->data + ring->write_pos, data, size);
	}

	ring->write_pos = (ring->write_pos + size) % ring->cap;
	ring->len += size;

	pthread_cond_signal(&ring->can_consume);
	pthread_mutex_unlock(&ring->mutex);

	return (ssize_t)size;
}

ssize_t ring_buffer_dequeue(so_ring_buffer_t *ring, void *data, size_t size)
{
	if (size > ring->cap)
		return -1;

	pthread_mutex_lock(&ring->mutex);

	while (!ring->stopped && ring->len < size)
		pthread_cond_wait(&ring->can_consume, &ring->mutex);

	if (ring->len < size && ring->stopped) {
		pthread_mutex_unlock(&ring->mutex);
		return 0;
	}

	if (ring->read_pos + size > ring->cap) {
		size_t first = ring->cap - ring->read_pos;

		memcpy(data, ring->data + ring->read_pos, first);
		memcpy((char *)data + first, ring->data, size - first);
	} else {
		memcpy(data, ring->data + ring->read_pos, size);
	}

	ring->read_pos = (ring->read_pos + size) % ring->cap;
	ring->len -= size;

	pthread_cond_signal(&ring->can_produce);
	pthread_mutex_unlock(&ring->mutex);

	return (ssize_t)size;
}

void ring_buffer_destroy(so_ring_buffer_t *ring)
{
	if (!ring)
		return;

	pthread_mutex_destroy(&ring->mutex);
	pthread_cond_destroy(&ring->can_produce);
	pthread_cond_destroy(&ring->can_consume);

	free(ring->data);
	ring->data = NULL;
}

void ring_buffer_stop(so_ring_buffer_t *ring)
{
	pthread_mutex_lock(&ring->mutex);
	ring->stopped = true;
	pthread_cond_broadcast(&ring->can_consume);
	pthread_cond_broadcast(&ring->can_produce);
	pthread_mutex_unlock(&ring->mutex);
}

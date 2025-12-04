// SPDX-License-Identifier: BSD-3-Clause

#include <string.h>
#include <unistd.h>
#include <fcntl.h>

#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"
#include "producer.h"
#include "consumer.h"

void publish_data(so_ring_buffer_t *rb, const char *filename)
{
	char buffer[PKT_SZ];
	ssize_t sz;
	int fd;
	size_t seq = 0;
	so_work_item_t item;

	fd = open(filename, O_RDONLY);
	DIE(fd < 0, "open");

	while ((sz = read(fd, buffer, PKT_SZ)) != 0) {
		DIE(sz != PKT_SZ, "packet truncated");

		item.seq_no = seq++;
		memcpy(item.data, buffer, sz);

		/* enequeue packet into ring buffer */
		ring_buffer_enqueue(rb, &item, sizeof(item));
	}

	ring_buffer_stop(rb);
}

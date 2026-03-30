/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef __SO_CONSUMER_H__
#define __SO_CONSUMER_H__

#include "ring_buffer.h"
#include "packet.h"

typedef struct completed_packet {
    char line[128];
    int ready;      // 1 if packet has been processed
    int written;    // 1 if packet has been written to output
    int len;        // Length of the line
} completed_packet_t;

typedef struct so_consumer_ctx_t {
    struct so_ring_buffer_t *producer_rb;
    int output_fd;
    pthread_mutex_t write_lock;
    pthread_cond_t write_cond;
    int write_index;  // Next position to write
    completed_packet_t *completed_packets;  // Array for storing processed packets
    unsigned long total_packets;            // Total packets expected
} so_consumer_ctx_t;

// Consumer thread function
void *consumer_thread(void *arg);

#endif /* __SO_CONSUMER_H__ */
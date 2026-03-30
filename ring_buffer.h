/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef __SO_RINGBUFFER_H__
#define __SO_RINGBUFFER_H__

#include <sys/types.h>
#include <string.h>
#include "packet.h"

typedef struct so_ring_buffer_t {
    char *data;
    size_t read_pos;
    size_t write_pos;
    size_t len;
    size_t cap;
    int stopped;
    
    pthread_mutex_t lock;
    pthread_cond_t empty;
    pthread_cond_t full;
    
    unsigned long next_seq;
    unsigned long *seq_numbers;
    size_t seq_capacity;
} so_ring_buffer_t;

int     ring_buffer_init(so_ring_buffer_t *rb, size_t cap);
ssize_t ring_buffer_enqueue(so_ring_buffer_t *rb, void *data, size_t size);
// In ring_buffer.h
ssize_t ring_buffer_dequeue_with_seq(so_ring_buffer_t *ring, void *data, 
                                     size_t size, unsigned long *seq);
void    ring_buffer_destroy(so_ring_buffer_t *rb);
void    ring_buffer_stop(so_ring_buffer_t *rb);

#endif /* __SO_RINGBUFFER_H__ */
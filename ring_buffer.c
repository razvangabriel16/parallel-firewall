// SPDX-License-Identifier: BSD-3-Clause

#include "ring_buffer.h"
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include "packet.h"

int ring_buffer_init(so_ring_buffer_t *ring, size_t cap)
{
    ring->data = malloc(cap);
    if (!ring->data) return -1;

    ring->cap = cap;
    ring->len = 0;
    ring->read_pos = 0;
    ring->write_pos = 0;
    ring->stopped = 0;
    ring->next_seq = 0;
    
    // Allocate sequence array (one per packet)
    size_t max_packets = cap / PKT_SZ;
    ring->seq_numbers = malloc(max_packets * sizeof(unsigned long));
    if (!ring->seq_numbers) {
        free(ring->data);
        return -1;
    }
    ring->seq_capacity = max_packets;
    
    pthread_mutex_init(&ring->lock, NULL);
    pthread_cond_init(&ring->full, NULL);
    pthread_cond_init(&ring->empty, NULL);

    return 0;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size)
{
    pthread_mutex_lock(&ring->lock);
    
    while (ring->len + size > ring->cap && !ring->stopped)
        pthread_cond_wait(&ring->full, &ring->lock);
    
    if (ring->stopped) {
        pthread_mutex_unlock(&ring->lock);
        return -1;
    }
    
    // Assign sequence number BEFORE copying data
    unsigned long seq = ring->next_seq++;
    
    // Find where to store this sequence (at write_pos)
    size_t packet_index = ring->write_pos / PKT_SZ;
    if (packet_index < ring->seq_capacity) {
        ring->seq_numbers[packet_index] = seq;
    }
    
    // Copy data as before
    size_t first_chunk = ring->cap - ring->write_pos;
    if (first_chunk > size) first_chunk = size;
    
    memcpy(ring->data + ring->write_pos, data, first_chunk);
    if (first_chunk < size) {
        memcpy(ring->data, (char*)data + first_chunk, size - first_chunk);
    }
    
    ring->write_pos = (ring->write_pos + size) % ring->cap;
    ring->len += size;
    
    pthread_cond_signal(&ring->empty);
    pthread_mutex_unlock(&ring->lock);

    return size;
}

// In ring_buffer.c
ssize_t ring_buffer_dequeue_with_seq(so_ring_buffer_t *ring, void *data, 
                                     size_t size, unsigned long *seq)
{
    pthread_mutex_lock(&ring->lock);
    
    while (ring->len < size && !ring->stopped)
        pthread_cond_wait(&ring->empty, &ring->lock);

    if (ring->len < size && ring->stopped) {
        pthread_mutex_unlock(&ring->lock);
        return -1;
    }
    
    // Get sequence number for this packet
    size_t packet_index = ring->read_pos / PKT_SZ;
    if (seq && packet_index < ring->seq_capacity) {
        *seq = ring->seq_numbers[packet_index];
    }
    
    // Copy data as before
    size_t first_chunk = ring->cap - ring->read_pos;
    if (first_chunk > size) first_chunk = size;
    
    memcpy(data, ring->data + ring->read_pos, first_chunk);
    if (first_chunk < size) {
        memcpy((char*)data + first_chunk, ring->data, size - first_chunk);
    }
    
    ring->read_pos = (ring->read_pos + size) % ring->cap;
    ring->len -= size;
    
    pthread_cond_signal(&ring->full);
    pthread_mutex_unlock(&ring->lock);

    return size;
}

void ring_buffer_destroy(so_ring_buffer_t *ring)
{
    free(ring->data);
    pthread_mutex_destroy(&ring->lock);
    pthread_cond_destroy(&ring->full);
    pthread_cond_destroy(&ring->empty);
}

void ring_buffer_stop(so_ring_buffer_t *ring)
{
    pthread_mutex_lock(&ring->lock);
    ring->stopped = 1;
    pthread_cond_broadcast(&ring->empty);
    pthread_cond_broadcast(&ring->full);
    pthread_mutex_unlock(&ring->lock);
}
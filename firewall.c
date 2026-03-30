// SPDX-License-Identifier: BSD-3-Clause

#include <stdio.h>
#include <stdlib.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <pthread.h>
#include <fcntl.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "ring_buffer.h"
#include "consumer.h"
#include "producer.h"
#include "log/log.h"
#include "packet.h"
#include "utils.h"

#define SO_RING_SZ        (PKT_SZ * 20000)

pthread_mutex_t MUTEX_LOG;

void log_lock(bool lock, void *udata)
{
    pthread_mutex_t *LOCK = (pthread_mutex_t *) udata;

    if (lock)
        pthread_mutex_lock(LOCK);
    else
        pthread_mutex_unlock(LOCK);
}

void __attribute__((constructor)) init()
{
    pthread_mutex_init(&MUTEX_LOG, NULL);
    log_set_lock(log_lock, &MUTEX_LOG);
}

void __attribute__((destructor)) dest()
{
    pthread_mutex_destroy(&MUTEX_LOG);
}

int main(int argc, char **argv)
{
    so_ring_buffer_t ring_buffer;
    int num_consumers, threads, rc;
    pthread_t *thread_ids = NULL;

    if (argc < 4) {
        fprintf(stderr, "Usage %s <input-file> <output-file> <num-consumers:1-32>\n", argv[0]);
        exit(EXIT_FAILURE);
    }

    int fd = open(argv[1], O_RDONLY);
    DIE(fd < 0, "open input file for counting");
    
    struct stat st;
    fstat(fd, &st);
    unsigned long total_packets = st.st_size / PKT_SZ;
    close(fd);
    
    printf("Total packets to process: %lu\n", total_packets);

    rc = ring_buffer_init(&ring_buffer, SO_RING_SZ);
    DIE(rc < 0, "ring_buffer_init");

    num_consumers = strtol(argv[3], NULL, 10);

    if (num_consumers <= 0 || num_consumers > 32) {
        fprintf(stderr, "num-consumers [%d] must be in the interval [1-32]\n", num_consumers);
        exit(EXIT_FAILURE);
    }

    thread_ids = calloc(num_consumers, sizeof(pthread_t));
    DIE(thread_ids == NULL, "calloc pthread_t");

	completed_packet_t *completed_packets = calloc(total_packets, sizeof(completed_packet_t));
    DIE(completed_packets == NULL, "calloc completed_packets");
    
    for (unsigned long i = 0; i < total_packets; i++) {
        completed_packets[i].ready = 0;
        completed_packets[i].written = 0;
        completed_packets[i].len = 0;
        completed_packets[i].line[0] = '\0';
    }

    so_consumer_ctx_t ctx = {
        .producer_rb = &ring_buffer,
        .output_fd = open(argv[2], O_RDWR|O_CREAT|O_TRUNC, 0666),
        .write_index = 0,
        .completed_packets = completed_packets,
        .total_packets = total_packets
    };
    
    pthread_mutex_init(&ctx.write_lock, NULL);
    pthread_cond_init(&ctx.write_cond, NULL);
    
    int started = 0;
    for (int i = 0; i < num_consumers; i++) {
        int rc = pthread_create(&thread_ids[i], NULL, consumer_thread, &ctx);
        if (rc != 0) {
            errno = rc;
            fprintf(stderr, "Failed to create thread %d\n", i);
            for (int j = 0; j < i; j++) {
                pthread_cancel(thread_ids[j]);
            }
            break;
        }
        started++;
    }
    
    if (started != num_consumers) {
        free(completed_packets);
        free(thread_ids);
        ring_buffer_destroy(&ring_buffer);
        if (ctx.output_fd >= 0) close(ctx.output_fd);
        exit(EXIT_FAILURE);
    }

    /* start publishing data */
    publish_data(&ring_buffer, argv[1]);

    /* wait for child threads to finish execution */
    for (int i = 0; i < num_consumers; i++) {
        pthread_join(thread_ids[i], NULL);
    }
    
    // Final flush: write any remaining packets that were processed
    pthread_mutex_lock(&ctx.write_lock);
    while (ctx.write_index < ctx.total_packets) {
        if (ctx.completed_packets[ctx.write_index].ready &&
            !ctx.completed_packets[ctx.write_index].written) {
            
            ssize_t written = 0;
            char *line = ctx.completed_packets[ctx.write_index].line;
            int line_len = ctx.completed_packets[ctx.write_index].len;
            
            while (written < line_len) {
                ssize_t w = write(ctx.output_fd, line + written, 
                                 (size_t)(line_len - written));
                if (w == -1) {
                    if (errno == EINTR)
                        continue;
                    break;
                }
                written += w;
            }
            
            ctx.completed_packets[ctx.write_index].written = 1;
        }
        ctx.write_index++;
    }
    pthread_mutex_unlock(&ctx.write_lock);
    
    // Verify all packets were written
    unsigned long missing = 0;
    for (unsigned long i = 0; i < total_packets; i++) {
        if (!completed_packets[i].written && completed_packets[i].ready) {
            missing++;
            fprintf(stderr, "Warning: Packet %lu was processed but not written\n", i);
        }
    }
    
    if (missing > 0) {
        fprintf(stderr, "Warning: %lu packets were not written\n", missing);
    }

    /* Cleanup */
    pthread_mutex_destroy(&ctx.write_lock);
    pthread_cond_destroy(&ctx.write_cond);
    free(completed_packets);
    free(thread_ids);
    ring_buffer_destroy(&ring_buffer);
    close(ctx.output_fd);

    return 0;
}
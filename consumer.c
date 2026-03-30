// SPDX-License-Identifier: BSD-3-Clause
#include <pthread.h>
#include <unistd.h>
#include <stdio.h>
#include <errno.h>
#include <string.h>
#include <stdlib.h>
#include "consumer.h"
#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"

void *consumer_thread(void *arg) {
    struct so_consumer_ctx_t *ctx = (struct so_consumer_ctx_t *)arg;
    
    for (;;) {
        char buffer[PKT_SZ];
        unsigned long seq_num;
        
        // Dequeue a packet with its sequence number
        ssize_t deq = ring_buffer_dequeue_with_seq(ctx->producer_rb, buffer, 
                                                   PKT_SZ, &seq_num);
        if (deq <= 0) {
            // No more data or error
            break;
        }
        
        // Process the packet
        struct so_packet_t *pkt = (struct so_packet_t *)buffer;
        int action = process_packet(pkt);
        unsigned long hash = packet_hash(pkt);
        unsigned long timestamp = pkt->hdr.timestamp;
        
        // Prepare the output line
        char out_buf[128];
        int len = snprintf(out_buf, sizeof(out_buf), "%s %016lx %lu\n",
                          RES_TO_STR(action), hash, timestamp);
        if (len < 0)
            len = 0;
        if (len >= (int)sizeof(out_buf))
            len = (int)sizeof(out_buf) - 1;
        
        pthread_mutex_lock(&ctx->write_lock);
        
        // Store the processed result at its correct sequence position
        if (seq_num < ctx->total_packets && 
            !ctx->completed_packets[seq_num].ready) {
            
            strncpy(ctx->completed_packets[seq_num].line, out_buf, len);
            ctx->completed_packets[seq_num].line[len] = '\0';
            ctx->completed_packets[seq_num].ready = 1;
            ctx->completed_packets[seq_num].len = len;
            
            // Write all consecutive ready packets
            while (ctx->write_index < ctx->total_packets &&
                   ctx->completed_packets[ctx->write_index].ready &&
                   !ctx->completed_packets[ctx->write_index].written) {
                
                char *line = ctx->completed_packets[ctx->write_index].line;
                int line_len = ctx->completed_packets[ctx->write_index].len;
                ssize_t written = 0;
                
                while (written < line_len) {
                    ssize_t w = write(ctx->output_fd, line + written, 
                                     (size_t)(line_len - written));
                    if (w == -1) {
                        if (errno == EINTR)
                            continue;
                        // On write error, break out
                        break;
                    }
                    written += w;
                }
                
                ctx->completed_packets[ctx->write_index].written = 1;
                ctx->write_index++;
            }
        }
        
        pthread_cond_broadcast(&ctx->write_cond);
        pthread_mutex_unlock(&ctx->write_lock);
    }
    
    // Before exiting, signal to wake up any waiting threads
    pthread_mutex_lock(&ctx->write_lock);
    pthread_cond_broadcast(&ctx->write_cond);
    pthread_mutex_unlock(&ctx->write_lock);
    
    return NULL;
}
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>
#include "log.h"

#define INITIAL_CAPACITY 4096

/*
 * Server_Log: Thread-safe log with reader-writer synchronization.
 *
 * Uses writer-priority to prevent writer starvation:
 * - Writers (GET) acquire exclusive access
 * - Readers (POST) can run concurrently, but yield to waiting writers
 */
struct Server_Log
{
    char *buffer;    // Dynamic buffer for log entries
    int size;        // Current used size in bytes
    int capacity;    // Allocated capacity
    int debug_sleep; // Sleep duration for debug mode (seconds)

    // Reader-writer lock with writer priority
    pthread_mutex_t mutex;
    pthread_cond_t readers_ok;
    pthread_cond_t writers_ok;
    int active_readers;
    int active_writers;
    int waiting_writers;
};

server_log create_log()
{
    server_log log = malloc(sizeof(struct Server_Log));
    if (!log)
        return NULL;

    log->buffer = malloc(INITIAL_CAPACITY);
    if (!log->buffer)
    {
        free(log);
        return NULL;
    }
    log->buffer[0] = '\0';
    log->size = 0;
    log->capacity = INITIAL_CAPACITY;
    log->debug_sleep = 0;

    pthread_mutex_init(&log->mutex, NULL);
    pthread_cond_init(&log->readers_ok, NULL);
    pthread_cond_init(&log->writers_ok, NULL);
    log->active_readers = 0;
    log->active_writers = 0;
    log->waiting_writers = 0;

    return log;
}

void destroy_log(server_log log)
{
    if (!log)
        return;
    pthread_mutex_destroy(&log->mutex);
    pthread_cond_destroy(&log->readers_ok);
    pthread_cond_destroy(&log->writers_ok);
    free(log->buffer);
    free(log);
}

void set_log_debug_sleep(server_log log, int seconds)
{
    if (log)
        log->debug_sleep = seconds;
}

/*
 * Acquire read lock (for POST requests).
 * Blocks if a writer is active or waiting (writer priority).
 */
static void read_lock(server_log log)
{
    pthread_mutex_lock(&log->mutex);
    while (log->active_writers > 0 || log->waiting_writers > 0)
    {
        pthread_cond_wait(&log->readers_ok, &log->mutex);
    }
    log->active_readers++;
    pthread_mutex_unlock(&log->mutex);
}

static void read_unlock(server_log log)
{
    pthread_mutex_lock(&log->mutex);
    log->active_readers--;
    if (log->active_readers == 0 && log->waiting_writers > 0)
    {
        pthread_cond_signal(&log->writers_ok);
    }
    pthread_mutex_unlock(&log->mutex);
}

/*
 * Acquire write lock (for GET requests).
 * Blocks until no readers or writers are active.
 */
static void write_lock(server_log log)
{
    pthread_mutex_lock(&log->mutex);
    log->waiting_writers++;
    while (log->active_readers > 0 || log->active_writers > 0)
    {
        pthread_cond_wait(&log->writers_ok, &log->mutex);
    }
    log->waiting_writers--;
    log->active_writers++;
    pthread_mutex_unlock(&log->mutex);
}

static void write_unlock(server_log log)
{
    pthread_mutex_lock(&log->mutex);
    log->active_writers--;
    if (log->waiting_writers > 0)
    {
        pthread_cond_signal(&log->writers_ok);
    }
    else
    {
        pthread_cond_broadcast(&log->readers_ok);
    }
    pthread_mutex_unlock(&log->mutex);
}

int get_log(server_log log, char **dst)
{
    if (!log || !dst)
    {
        *dst = NULL;
        return 0;
    }

    read_lock(log);

    // Debug sleep inside reading critical section
    if (log->debug_sleep > 0)
    {
        sleep(log->debug_sleep);
    }

    int len = log->size;
    *dst = malloc(len + 1);
    if (*dst)
    {
        memcpy(*dst, log->buffer, len);
        (*dst)[len] = '\0';
    }
    read_unlock(log);

    return len;
}

void add_to_log(server_log log, const char *data, int data_len)
{
    if (!log || !data || data_len <= 0)
        return;

    write_lock(log);

    // Debug sleep inside writing critical section
    if (log->debug_sleep > 0)
    {
        sleep(log->debug_sleep);
    }

    // Grow buffer if needed
    while (log->size + data_len >= log->capacity)
    {
        log->capacity *= 2;
        log->buffer = realloc(log->buffer, log->capacity);
    }

    memcpy(log->buffer + log->size, data, data_len);
    log->size += data_len;
    log->buffer[log->size] = '\0';

    write_unlock(log);
}

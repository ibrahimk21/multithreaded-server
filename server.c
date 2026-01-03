#include "segel.h"
#include "request.h"
#include "log.h"

//
// server.c: A very, very simple web server
//
// To run:
//  ./server <portnum (above 2000)>
//
// Repeatedly handles HTTP requests sent to this port number.
// Most of the work is done within routines written in request.c
//

/**
 * ThreadPool: A bounded FIFO queue (circular buffer) for connection file descriptors
 * 
 * This structure implements a producer-consumer pattern where:
 * - The master thread (producer) enqueues incoming connections
 * - Worker threads (consumers) dequeue and process connections
 */
typedef struct {
    int *buffer;                    // Circular buffer to hold connection file descriptors
    int queue_size;                 // Maximum capacity of the queue
    int head;                       // Index for dequeue
    int tail;                       // Index for enqueue
    int count;                      // Number of items in the queue
    
    pthread_mutex_t lock;           // Mutex for thread-safe access
    pthread_cond_t queue_not_full;  // Signaled when queue has space (for producer)
    pthread_cond_t queue_not_empty; // Signaled when queue has items (for consumers)
} ThreadPool;

/**
 * Initialize the thread pool with the given queue size
 * 
 * @param pool Pointer to the ThreadPool structure
 * @param queue_size Maximum number of connections the queue can hold
 */
void threadpool_init(ThreadPool *pool, int queue_size) {
    pool->buffer = (int *)malloc(sizeof(int) * queue_size);
    if (pool->buffer == NULL) {
        fprintf(stderr, "Error: Failed to allocate queue buffer\n");
        exit(1);
    }
    
    pool->queue_size = queue_size;
    pool->head = 0;
    pool->tail = 0;
    pool->count = 0;
    
    // Initialize synchronization primitives
    pthread_mutex_init(&pool->lock, NULL);
    pthread_cond_init(&pool->queue_not_full, NULL);
    pthread_cond_init(&pool->queue_not_empty, NULL);
}

/**
 * Destroy the thread pool and free resources
 * 
 * @param pool Pointer to the ThreadPool structure
 */
void threadpool_destroy(ThreadPool *pool) {
    free(pool->buffer);
    pthread_mutex_destroy(&pool->lock);
    pthread_cond_destroy(&pool->queue_not_full);
    pthread_cond_destroy(&pool->queue_not_empty);
}

/**
 * Enqueue a connection file descriptor (Producer operation)
 * 
 * This function is called by the master thread to add new connections.
 * It blocks if the queue is full until space becomes available.
 * 
 * @param pool Pointer to the ThreadPool structure
 * @param connfd The connection file descriptor to enqueue
 */
void threadpool_enqueue(ThreadPool *pool, int connfd) {
    pthread_mutex_lock(&pool->lock);
    
    // Wait while the queue is full (blocking wait, not busy-waiting)
    while (pool->count == pool->queue_size) {
        pthread_cond_wait(&pool->queue_not_full, &pool->lock);
    }
    
    // Enqueue the connection at the tail position
    pool->buffer[pool->tail] = connfd;
    
    // Advance tail using modulo for circular buffer wrap-around
    pool->tail = (pool->tail + 1) % pool->queue_size;
    pool->count++;
    
    // Signal waiting worker threads that there's work available
    pthread_cond_signal(&pool->queue_not_empty);
    
    pthread_mutex_unlock(&pool->lock);
}

/**
 * Dequeue a connection file descriptor (Consumer operation)
 * 
 * This function is called by worker threads to get the next connection.
 * It blocks if the queue is empty until a connection becomes available.
 * 
 * @param pool Pointer to the ThreadPool structure
 * @return The connection file descriptor to process
 */
int threadpool_dequeue(ThreadPool *pool) {
    pthread_mutex_lock(&pool->lock);
    
    // Wait while the queue is empty (blocking wait, not busy-waiting)
    while (pool->count == 0) {
        pthread_cond_wait(&pool->queue_not_empty, &pool->lock);
    }
    
    // Dequeue the connection from the head position
    int connfd = pool->buffer[pool->head];
    
    // Advance head using modulo for circular buffer wrap-around
    pool->head = (pool->head + 1) % pool->queue_size;
    pool->count--;
    
    // Signal the master thread that there's space available
    pthread_cond_signal(&pool->queue_not_full);
    
    pthread_mutex_unlock(&pool->lock);
    
    return connfd;
}

/**
 * Worker thread function (Consumer)
 * 
 * Each worker thread runs this function in an infinite loop:
 * 1. Dequeue a connection (blocks if queue is empty)
 * 2. Process the request
 * 3. Close the connection
 * 4. Repeat
 * 
 * @param arg Pointer to WorkerArgs structure
 * @return NULL (never returns in normal operation)
 */
void *worker_thread(void *arg) {
    WorkerArgs *args = (WorkerArgs *)arg;
    ThreadPool *pool = args->pool;
    int thread_id = args->thread_id;
    server_log log = args->log;
    int debug_sleep = args->debug_sleep;
    
    // Per-thread statistics (persistent across all requests handled by this thread)
    threads_stats t_stats = malloc(sizeof(struct Threads_stats));
    if (t_stats == NULL) {
        fprintf(stderr, "Error: Failed to allocate thread stats for thread %d\n", thread_id);
        pthread_exit(NULL);
    }
    
    t_stats->id = thread_id;
    t_stats->stat_req = 0;
    t_stats->dynm_req = 0;
    t_stats->post_req = 0;
    t_stats->total_req = 0;
    
    // Infinite loop to process requests
    while (1) {
        // Step 1: Dequeue a connection (blocks if queue is empty)
        int connfd = threadpool_dequeue(pool);
        
        // Optional debug sleep to simulate processing delay
        if (debug_sleep > 0) {
            usleep(debug_sleep);
        }
        
        // Step 2: Create dummy time_stats for now (will be implemented later)
        time_stats tm_stats;
        memset(&tm_stats, 0, sizeof(time_stats));
        
        // Step 3: Process the request
        requestHandle(connfd, tm_stats, t_stats, log);
        
        // Step 4: Close the connection
        Close(connfd);
    }
    
    // This code is unreachable in normal operation, but included for completeness
    free(t_stats);
    return NULL;
}


// Parses command-line arguments
void getargs(int *port, int argc, char *argv[])
{
    if (argc < 2) {
        fprintf(stderr, "Usage: %s <port>\n", argv[0]);
        exit(1);
    }
    *port = atoi(argv[1]);
}
// TODO: HW3 — Initialize thread pool and request queue
// This server currently handles all requests in the main thread.
// You must implement a thread pool (fixed number of worker threads)
// that process requests from a synchronized queue.

int main(int argc, char *argv[])
{
    // Create the global server log
    server_log log = create_log();

    int listenfd, connfd, port, clientlen;
    struct sockaddr_in clientaddr;

    getargs(&port, argc, argv);



    listenfd = Open_listenfd(port);
    while (1) {
        clientlen = sizeof(clientaddr);
        connfd = Accept(listenfd, (SA *)&clientaddr, (socklen_t*) &clientlen);

        // TODO: HW3 — Record the request arrival time here

        // DEMO PURPOSE ONLY:
        // This is a dummy request handler that immediately processes
        // the request in the main thread without concurrency.
        // Replace this with logic to enqueue the connection and let
        // a worker thread process it from the queue.

        threads_stats t = malloc(sizeof(struct Threads_stats));
        t->id = 0;             // Thread ID (placeholder)
        t->stat_req = 0;       // Static request count
        t->dynm_req = 0;       // Dynamic request count
        t->total_req = 0;      // Total request count

        time_stats dum;

        // gettimeofday(&arrival, NULL);

        // Call the request handler (immediate in main thread — DEMO ONLY)
        requestHandle(connfd, dum, t, log);

        free(t); // Cleanup
        Close(connfd); // Close the connection
    }

    // Clean up the server log before exiting
    destroy_log(log);

    // TODO: HW3 — Add cleanup code for thread pool and queue
}

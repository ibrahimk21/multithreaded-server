#define _GNU_SOURCE // for accept4()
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
 * Job: Represents a single request with its connection fd and timing info
 */
typedef struct
{
    int connfd;                  // Connection file descriptor
    struct timeval arrival_time; // Time when request was accepted by master thread
} job_t;

/**
 * ThreadPool: A bounded FIFO queue (circular buffer) for connection file descriptors
 *
 * This structure implements a producer-consumer pattern where:
 * - The master thread (producer) enqueues incoming connections
 * - Worker threads (consumers) dequeue and process connections
 */
typedef struct
{
    job_t *buffer;  // Circular buffer to hold jobs (connfd + arrival_time)
    int queue_size; // Maximum capacity of the queue
    int head;       // Index for dequeue
    int tail;       // Index for enqueue
    int count;      // Number of items in the queue

    pthread_mutex_t lock;           // Mutex for thread-safe access
    pthread_cond_t queue_not_full;  // Signaled when queue has space (for producer)
    pthread_cond_t queue_not_empty; // Signaled when queue has items (for consumers)
} ThreadPool;

/**
 * WorkerArgs: Arguments passed to each worker thread
 */
typedef struct
{
    int thread_id;    // Worker id
    ThreadPool *pool; // Pointer to the shared thread pool
    server_log log;   // Pointer to the shared server log
    int debug_sleep;  // Debug sleep time in microseconds
} WorkerArgs;

// Global thread pool
static ThreadPool g_pool;

/**
 * Initialize the thread pool with the given queue size
 *
 * @param pool Pointer to the ThreadPool structure
 * @param queue_size Maximum number of connections the queue can hold
 */
void threadpool_init(ThreadPool *pool, int queue_size)
{
    pool->buffer = (job_t *)malloc(sizeof(job_t) * queue_size);
    if (pool->buffer == NULL)
    {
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
void threadpool_destroy(ThreadPool *pool)
{
    free(pool->buffer);
    pthread_mutex_destroy(&pool->lock);
    pthread_cond_destroy(&pool->queue_not_full);
    pthread_cond_destroy(&pool->queue_not_empty);
}

/**
 * Enqueue a job (Producer operation)
 *
 * This function is called by the master thread to add new connections.
 * It blocks if the queue is full until space becomes available.
 *
 * @param pool Pointer to the ThreadPool structure
 * @param job The job containing connfd and arrival_time to enqueue
 */
void threadpool_enqueue(ThreadPool *pool, job_t job)
{
    pthread_mutex_lock(&pool->lock);

    // Wait while the queue is full (blocking wait, not busy-waiting)
    while (pool->count == pool->queue_size)
    {
        pthread_cond_wait(&pool->queue_not_full, &pool->lock);
    }

    // Enqueue the job at the tail position
    pool->buffer[pool->tail] = job;

    // Advance tail using modulo for circular buffer wrap-around
    pool->tail = (pool->tail + 1) % pool->queue_size;
    pool->count++;

    // Signal waiting worker threads that there's work available
    pthread_cond_signal(&pool->queue_not_empty);

    pthread_mutex_unlock(&pool->lock);
}

/**
 * Dequeue a job (Consumer operation)
 *
 * This function is called by worker threads to get the next job.
 * It blocks if the queue is empty until a job becomes available.
 *
 * @param pool Pointer to the ThreadPool structure
 * @return The job containing connfd and arrival_time to process
 */
job_t threadpool_dequeue(ThreadPool *pool)
{
    pthread_mutex_lock(&pool->lock);

    // Wait while the queue is empty (blocking wait, not busy-waiting)
    while (pool->count == 0)
    {
        pthread_cond_wait(&pool->queue_not_empty, &pool->lock);
    }

    // Dequeue the job from the head position
    job_t job = pool->buffer[pool->head];

    // Advance head using modulo for circular buffer wrap-around
    pool->head = (pool->head + 1) % pool->queue_size;
    pool->count--;

    // Signal the master thread that there's space available
    pthread_cond_signal(&pool->queue_not_full);

    pthread_mutex_unlock(&pool->lock);

    return job;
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
void *worker_thread(void *arg)
{
    WorkerArgs *args = (WorkerArgs *)arg;
    ThreadPool *pool = args->pool;
    int thread_id = args->thread_id;
    server_log log = args->log;
    int debug_sleep = args->debug_sleep;

    // Per-thread statistics (persistent across all requests handled by this thread)
    threads_stats t_stats = malloc(sizeof(struct Threads_stats));
    if (t_stats == NULL)
    {
        fprintf(stderr, "Error: Failed to allocate thread stats for thread %d\n", thread_id);
        pthread_exit(NULL);
    }

    t_stats->id = thread_id;
    t_stats->stat_req = 0;
    t_stats->dynm_req = 0;
    t_stats->post_req = 0;
    t_stats->total_req = 0;

    // Infinite loop to process requests
    while (1)
    {
        // Step 1: Dequeue a job (blocks if queue is empty)
        job_t job = threadpool_dequeue(pool);

        // Step 2: Capture dispatch time immediately after dequeue
        struct timeval dispatch_time;
        gettimeofday(&dispatch_time, NULL);

        // Optional debug sleep to simulate processing delay
        if (debug_sleep > 0)
        {
            usleep(debug_sleep);
        }

        // Step 3: Populate time_stats with arrival and dispatch times
        time_stats tm_stats;
        tm_stats.task_arrival = job.arrival_time;
        tm_stats.task_dispatch = dispatch_time;
        // Initialize log times to 0 (will be filled later in Task 3)
        memset(&tm_stats.log_enter, 0, sizeof(struct timeval));
        memset(&tm_stats.log_exit, 0, sizeof(struct timeval));

        // Step 4: Process the request
        requestHandle(job.connfd, &tm_stats, t_stats, log);

        // Step 5: Close the connection
        Close(job.connfd);
    }

    // This code is unreachable in normal operation, but included for completeness
    free(t_stats);
    return NULL;
}

/**
 * Parse command-line arguments
 *
 * @param port Output: port number to listen on
 * @param threads Output: number of worker threads to create
 * @param queue_size Output: maximum size of the request queue
 * @param debug_sleep Output: debug sleep time in microseconds
 * @param argc Argument count
 * @param argv Argument values
 */
void getargs(int *port, int *threads, int *queue_size, int *debug_sleep,
             int argc, char *argv[])
{
    if (argc < 5)
    {
        fprintf(stderr, "Usage: %s <port> <threads> <queue_size> <debug_sleep>\n", argv[0]);
        fprintf(stderr, "  port:        Port number to listen on (> 2000)\n");
        fprintf(stderr, "  threads:     Number of worker threads\n");
        fprintf(stderr, "  queue_size:  Maximum size of the request queue\n");
        fprintf(stderr, "  debug_sleep: Debug sleep time in microseconds (0 = disabled)\n");
        exit(1);
    }

    *port = atoi(argv[1]);
    *threads = atoi(argv[2]);
    *queue_size = atoi(argv[3]);
    *debug_sleep = atoi(argv[4]);

    // Argument validation
    if (*port <= 2000)
    {
        fprintf(stderr, "Error: Port must be greater than 2000\n");
        exit(1);
    }
    if (*threads <= 0)
    {
        fprintf(stderr, "Error: Number of threads must be positive\n");
        exit(1);
    }
    if (*queue_size <= 0)
    {
        fprintf(stderr, "Error: Queue size must be positive\n");
        exit(1);
    }
    if (*debug_sleep < 0)
    {
        fprintf(stderr, "Error: Debug sleep cannot be negative\n");
        exit(1);
    }
}

// TODO: HW3 — Initialize thread pool and request queue
// This server currently handles all requests in the main thread.
// You must implement a thread pool (fixed number of worker threads)
// that process requests from a synchronized queue.

int main(int argc, char *argv[])
{
    int listenfd, connfd, port, clientlen;
    int num_threads, queue_size, debug_sleep;
    struct sockaddr_in clientaddr;

    getargs(&port, &num_threads, &queue_size, &debug_sleep, argc, argv);

    // Writing to a client that hung up must return an error, not kill the server
    signal(SIGPIPE, SIG_IGN);

    // Create and configure the server log
    server_log log = create_log();
    set_log_debug_sleep(log, debug_sleep);

    threadpool_init(&g_pool, queue_size);

    // Allocate array for worker thread IDs
    pthread_t *worker_threads = (pthread_t *)malloc(sizeof(pthread_t) * num_threads);
    if (worker_threads == NULL)
    {
        fprintf(stderr, "Error: Failed to allocate worker thread array\n");
        exit(1);
    }

    WorkerArgs *worker_args = (WorkerArgs *)malloc(sizeof(WorkerArgs) * num_threads);
    if (worker_args == NULL)
    {
        fprintf(stderr, "Error: Failed to allocate worker args array\n");
        exit(1);
    }

    // Create worker threads
    for (int i = 0; i < num_threads; i++)
    {
        worker_args[i].thread_id = i + 1;
        worker_args[i].pool = &g_pool;
        worker_args[i].log = log;
        worker_args[i].debug_sleep = debug_sleep;

        int rc = pthread_create(&worker_threads[i], NULL, worker_thread, &worker_args[i]);
        if (rc != 0)
        {
            fprintf(stderr, "Error: Failed to create worker thread %d (error code: %d)\n", i, rc);
            exit(1);
        }
    }

    printf("Server started on port %d with %d worker threads and queue size %d\n",
           port, num_threads, queue_size);

    listenfd = Open_listenfd(port);
    // CGI programs must not inherit the server's sockets, or a connection
    // stays open until they exit
    fcntl(listenfd, F_SETFD, FD_CLOEXEC);
    while (1)
    {
        clientlen = sizeof(clientaddr);
        // accept4 sets close-on-exec atomically: a worker may fork at any moment
        connfd = accept4(listenfd, (SA *)&clientaddr, (socklen_t *)&clientlen, SOCK_CLOEXEC);
        if (connfd < 0)
            unix_error("Accept error");

        // Capture arrival time immediately after accepting the connection
        job_t job;
        job.connfd = connfd;
        gettimeofday(&job.arrival_time, NULL);

        threadpool_enqueue(&g_pool, job);
    }

    // Wait for all worker threads to finish (in practice, server runs forever)
    for (int i = 0; i < num_threads; i++)
    {
        pthread_join(worker_threads[i], NULL);
    }

    free(worker_threads);
    free(worker_args);

    // Destroy thread pool
    threadpool_destroy(&g_pool);

    destroy_log(log);

    return 0;
}

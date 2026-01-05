#ifndef SERVER_LOG_H
#define SERVER_LOG_H

/*
 * Thread-safe server log with reader-writer synchronization.
 * 
 * Implements writer priority: if writers are waiting, new readers block.
 * - GET requests are writers (append entries)
 * - POST requests are readers (retrieve log contents)
 */

typedef struct Server_Log *server_log;

// Create and destroy
server_log create_log();
void destroy_log(server_log log);

// Set debug sleep (seconds) for writer critical section
void set_log_debug_sleep(server_log log, int seconds);

// Read the entire log (caller frees dst). Returns length.
int get_log(server_log log, char **dst);

// Append data to the log
void add_to_log(server_log log, const char *data, int data_len);

#endif // SERVER_LOG_H

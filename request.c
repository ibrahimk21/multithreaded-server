#define _GNU_SOURCE // for pipe2()
#include "segel.h"
#include "request.h"

// Client sockets are read and written with the lowercase rio_* functions:
// the Rio_* wrappers exit() on error, so one client hanging up would stop the whole server.

int append_stats(char *buf, threads_stats t_stats, time_stats *tm_stats)
{
    int offset = strlen(buf);

    offset += sprintf(buf + offset, "Stat-Req-Arrival:: %ld.%06ld\r\n",
                      tm_stats->task_arrival.tv_sec, tm_stats->task_arrival.tv_usec);
    offset += sprintf(buf + offset, "Stat-Req-Dispatch:: %ld.%06ld\r\n",
                      tm_stats->task_dispatch.tv_sec, tm_stats->task_dispatch.tv_usec);
    offset += sprintf(buf + offset, "Stat-Log-Arrival:: %ld.%06ld\r\n",
                      tm_stats->log_enter.tv_sec, tm_stats->log_enter.tv_usec);
    offset += sprintf(buf + offset, "Stat-Log-Dispatch:: %ld.%06ld\r\n",
                      tm_stats->log_exit.tv_sec, tm_stats->log_exit.tv_usec);

    offset += sprintf(buf + offset, "Stat-Thread-Id:: %d\r\n", t_stats->id);
    offset += sprintf(buf + offset, "Stat-Thread-Count:: %d\r\n", t_stats->total_req);
    offset += sprintf(buf + offset, "Stat-Thread-Static:: %d\r\n", t_stats->stat_req);
    offset += sprintf(buf + offset, "Stat-Thread-Dynamic:: %d\r\n", t_stats->dynm_req);
    offset += sprintf(buf + offset, "Stat-Thread-Post:: %d\r\n\r\n", t_stats->post_req);
    return offset;
}

void requestError(int fd, char *cause, char *errnum, char *shortmsg, char *longmsg, time_stats *tm_stats, threads_stats t_stats)
{
    char buf[MAXLINE], body[MAXBUF];

    // Safely build the body content
    sprintf(body, "<html><title>OS-HW3 Error</title>");
    sprintf(body + strlen(body), "<body bgcolor=\"fffff\">\r\n");
    sprintf(body + strlen(body), "%s: %s\r\n", errnum, shortmsg);
    sprintf(body + strlen(body), "<p>%s: %s\r\n", longmsg, cause);
    sprintf(body + strlen(body), "<hr>OS-HW3 Web Server\r\n");

    // Build the header
    sprintf(buf, "HTTP/1.0 %s %s\r\n", errnum, shortmsg);
    sprintf(buf + strlen(buf), "Content-Type: text/html\r\n");
    sprintf(buf + strlen(buf), "Content-Length: %lu\r\n", strlen(body));

    // For error cases, we still append stats using the provided tm_stats
    int buf_len = append_stats(buf, t_stats, tm_stats);

    // A failed write only means this client is gone
    rio_writen(fd, buf, buf_len);
    rio_writen(fd, body, strlen(body));
}

// Returns 0 after the blank line, -1 if the connection ended or failed before it
int requestReadhdrs(rio_t *rp)
{
    char buf[MAXLINE];
    do
    {
        if (rio_readlineb(rp, buf, MAXLINE) <= 0)
            return -1;
    } while (strcmp(buf, "\r\n"));
    return 0;
}

int requestParseURI(char *uri, char *filename, char *cgiargs)
{
    char *ptr;
    if (strstr(uri, ".."))
    {
        sprintf(filename, "./public/home.html");
        return 1;
    }
    if (!strstr(uri, "cgi"))
    {
        strcpy(cgiargs, "");
        sprintf(filename, "./public/%s", uri);
        if (uri[strlen(uri) - 1] == '/')
            strcat(filename, "home.html");
        return 1;
    }
    else
    {
        ptr = index(uri, '?');
        if (ptr)
        {
            strcpy(cgiargs, ptr + 1);
            *ptr = '\0';
        }
        else
        {
            strcpy(cgiargs, "");
        }
        sprintf(filename, "./public/%s", uri);
        return 0;
    }
}

void requestGetFiletype(char *filename, char *filetype)
{
    if (strstr(filename, ".html"))
        strcpy(filetype, "text/html");
    else if (strstr(filename, ".gif"))
        strcpy(filetype, "image/gif");
    else if (strstr(filename, ".jpg"))
        strcpy(filetype, "image/jpeg");
    else
        strcpy(filetype, "text/plain");
}

char *requestPrepareDynamic(char *filename, char *cgiargs, int *out_len)
{
    char *emptylist[] = {NULL};
    int p[2];
    // Close-on-exec, so a CGI program started by another thread cannot keep this pipe open
    if (pipe2(p, O_CLOEXEC) < 0)
        return NULL;

    pid_t pid = Fork();
    if (pid == 0)
    {
        /* Child */
        Close(p[0]);
        Setenv("QUERY_STRING", cgiargs, 1);
        signal(SIGPIPE, SIG_DFL); // the server ignores it, the CGI program should not
        Dup2(p[1], STDOUT_FILENO); // the copy stays open across execve
        Execve(filename, emptylist, environ);
        exit(0);
    }
    Close(p[1]);
    char *body = malloc(MAXBUF);
    int total_read = 0, n;
    while ((n = Rio_readn(p[0], body + total_read, MAXBUF - total_read)) > 0)
    {
        total_read += n;
    }
    WaitPid(pid, NULL, 0);
    Close(p[0]);
    *out_len = total_read;
    return body;
}

void *requestPrepareStatic(char *filename, int filesize)
{
    int srcfd = Open(filename, O_RDONLY, 0);
    char *body = malloc(filesize);
    if (body)
    {
        Rio_readn(srcfd, body, filesize);
    }
    Close(srcfd);
    return (void *)body;
}

void requestHandle(int fd, time_stats *tm_stats, threads_stats t_stats, server_log log)
{
    int is_static = 0;
    struct stat sbuf;
    char buf[MAXLINE], method[MAXLINE], uri[MAXLINE], version[MAXLINE];
    char filename[MAXLINE], cgiargs[MAXLINE], filetype[MAXLINE];
    rio_t rio;

    void *body_content = NULL;
    int body_len = 0;
    char resp_headers[MAXBUF];

    // Increment total request count for every request (including errors)
    t_stats->total_req++;

    Rio_readinitb(&rio, fd);
    if (rio_readlineb(&rio, buf, MAXLINE) <= 0)
        return; // closed without sending anything
    sscanf(buf, "%s %s %s", method, uri, version);

    if (strcasecmp(method, "GET") == 0)
    {
        if (requestReadhdrs(&rio) < 0)
            return; // incomplete request: drop it
        is_static = requestParseURI(uri, filename, cgiargs);

        if (stat(filename, &sbuf) < 0)
        {
            requestError(fd, filename, "404", "Not found", "OS-HW3 Server could not find this file", tm_stats, t_stats);
            return;
        }

        if (is_static)
        {
            if (!(S_ISREG(sbuf.st_mode)) || !(S_IRUSR & sbuf.st_mode))
            {
                requestError(fd, filename, "403", "Forbidden", "OS-HW3 Server could not read this file", tm_stats, t_stats);
                return;
            }
            t_stats->stat_req++;

            requestGetFiletype(filename, filetype);
            body_len = sbuf.st_size;
            body_content = requestPrepareStatic(filename, body_len);

            sprintf(resp_headers, "HTTP/1.0 200 OK\r\n");
            sprintf(resp_headers + strlen(resp_headers), "Server: OS-HW3 Web Server\r\n");
            sprintf(resp_headers + strlen(resp_headers), "Content-Length: %d\r\n", body_len);
            sprintf(resp_headers + strlen(resp_headers), "Content-Type: %s\r\n", filetype);
        }
        else
        {
            if (!(S_ISREG(sbuf.st_mode)) || !(S_IXUSR & sbuf.st_mode))
            {
                requestError(fd, filename, "403", "Forbidden", "OS-HW3 Server could not run this CGI program", tm_stats, t_stats);
                return;
            }
            t_stats->dynm_req++;

            body_content = requestPrepareDynamic(filename, cgiargs, &body_len);

            sprintf(resp_headers, "HTTP/1.0 200 OK\r\n");
            sprintf(resp_headers + strlen(resp_headers), "Server: OS-HW3 Web Server\r\n");
        }

        // Log entry for valid GET requests: capture timing and append to log
        char log_entry[MAXBUF];
        log_entry[0] = '\0';
        gettimeofday(&tm_stats->log_enter, NULL);
        int entry_len = append_stats(log_entry, t_stats, tm_stats);
        add_to_log(log, log_entry, entry_len);
        gettimeofday(&tm_stats->log_exit, NULL);
    }
    else if (strcasecmp(method, "POST") == 0)
    {
        t_stats->post_req++;

        // POST reads the log (reader operation)
        gettimeofday(&tm_stats->log_enter, NULL);
        body_len = get_log(log, (char **)&body_content);
        gettimeofday(&tm_stats->log_exit, NULL);

        sprintf(resp_headers, "HTTP/1.0 200 OK\r\n");
        sprintf(resp_headers + strlen(resp_headers), "Server: OS-HW3 Web Server\r\n");
        sprintf(resp_headers + strlen(resp_headers), "Content-Length: %d\r\n", body_len);
        sprintf(resp_headers + strlen(resp_headers), "Content-Type: text/plain\r\n");
    }
    else
    {
        requestError(fd, method, "501", "Not Implemented", "OS-HW3 Server does not implement this method", tm_stats, t_stats);
        return;
    }

    int total_header_len = append_stats(resp_headers, t_stats, tm_stats);
    rio_writen(fd, resp_headers, total_header_len);
    rio_writen(fd, body_content, body_len);

    if (body_content)
    {
        free(body_content);
    }
}

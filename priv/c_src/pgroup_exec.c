#ifdef __APPLE__
#define _DARWIN_C_SOURCE
#endif
#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#ifndef O_NOFOLLOW
#error "O_NOFOLLOW must be defined by <fcntl.h>"
#endif

static int write_all(int fd, const char *buf, size_t len) {
    size_t off = 0;
    while (off < len) {
        ssize_t n = write(fd, buf + off, len - off);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        off += (size_t)n;
    }
    return 0;
}

static int write_pgid_file(const char *path, pid_t pgid) {
    char content[64];
    int n = snprintf(content, sizeof(content), "%ld\n", (long)pgid);
    if (n <= 0 || (size_t)n >= sizeof(content)) return -1;

    char tmp_path[PATH_MAX];
    int use_tmp = snprintf(tmp_path, sizeof(tmp_path), "%s.tmp.%ld", path, (long)getpid());
    if (use_tmp <= 0 || (size_t)use_tmp >= sizeof(tmp_path)) {
        errno = ENAMETOOLONG;
        return -1;
    }

    int fd = open(tmp_path, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600);
    if (fd < 0) return -1;

    int rc = write_all(fd, content, (size_t)n);
    if (close(fd) != 0) rc = -1;
    if (rc != 0) {
        unlink(tmp_path);
        return -1;
    }
    if (rename(tmp_path, path) != 0) {
        unlink(tmp_path);
        return -1;
    }
    return 0;
}

static void drain_stderr_bounded(int read_fd, int err_fd, unsigned long long max_bytes) {
    int devnull = open("/dev/null", O_RDWR);
    if (devnull >= 0) {
        if (devnull != STDIN_FILENO) dup2(devnull, STDIN_FILENO);
        if (devnull != STDOUT_FILENO) dup2(devnull, STDOUT_FILENO);
        if (devnull != STDERR_FILENO) dup2(devnull, STDERR_FILENO);
        if (devnull > STDERR_FILENO) close(devnull);
    } else {
        close(STDIN_FILENO);
        close(STDOUT_FILENO);
        close(STDERR_FILENO);
    }

    signal(SIGPIPE, SIG_IGN);

    char buf[4096];
    unsigned long long written = 0;

    for (;;) {
        ssize_t n = read(read_fd, buf, sizeof(buf));
        if (n < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (n == 0) {
            break;
        }
        if (written < max_bytes) {
            unsigned long long remaining = max_bytes - written;
            size_t to_write = ((unsigned long long)n < remaining) ? (size_t)n : (size_t)remaining;
            if (write_all(err_fd, buf, to_write) == 0) {
                written += (unsigned long long)to_write;
            } else {
                written = max_bytes;
            }
        }
    }

    close(read_fd);
    close(err_fd);
    _exit(0);
}

int main(int argc, char *argv[]) {
    if (argc < 6 || strcmp(argv[4], "--") != 0) {
        return 64;
    }

    const char *pgid_file = argv[1];
    const char *stderr_log_file = argv[2];
    char *endptr = NULL;
    errno = 0;
    unsigned long long max_stderr_bytes = strtoull(argv[3], &endptr, 10);
    if (errno != 0 || endptr == argv[3] || *endptr != '\0') {
        return 64;
    }

    if (setpgid(0, 0) != 0 && getpgrp() != getpid()) {
        return 126;
    }

    if (write_pgid_file(pgid_file, getpgrp()) != 0) {
        return 126;
    }

    int err_fd = open(stderr_log_file, O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW, 0600);
    if (err_fd < 0) {
        return 126;
    }

    int pipefd[2];
    if (pipe(pipefd) != 0) {
        close(err_fd);
        return 126;
    }

    pid_t drain_pid = fork();
    if (drain_pid < 0) {
        close(pipefd[0]);
        close(pipefd[1]);
        close(err_fd);
        return 126;
    }

    if (drain_pid == 0) {
        close(pipefd[1]);
        drain_stderr_bounded(pipefd[0], err_fd, max_stderr_bytes);
    }

    close(pipefd[0]);
    close(err_fd);

    if (pipefd[1] != STDERR_FILENO) {
        if (dup2(pipefd[1], STDERR_FILENO) < 0) {
            close(pipefd[1]);
            return 126;
        }
        close(pipefd[1]);
    }

    signal(SIGPIPE, SIG_DFL);

    execvp(argv[5], &argv[5]);
    int saved_errno = errno;
    perror("pgroup_exec: execvp");
    close(STDERR_FILENO);
    return (saved_errno == ENOENT) ? 127 : 126;
}

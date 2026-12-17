#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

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
    const char *target = (use_tmp > 0 && (size_t)use_tmp < sizeof(tmp_path)) ? tmp_path : path;

    int fd = open(target, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (fd < 0) return -1;

    int rc = write_all(fd, content, (size_t)n);
    if (close(fd) != 0) rc = -1;
    if (rc != 0) {
        if (target == tmp_path) unlink(tmp_path);
        return -1;
    }
    if (target == tmp_path && rename(tmp_path, path) != 0) {
        unlink(tmp_path);
        return -1;
    }
    return 0;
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
    (void)max_stderr_bytes;

    int err_fd = open(stderr_log_file, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (err_fd < 0) {
        return 126;
    }
    if (err_fd != STDERR_FILENO) {
        if (dup2(err_fd, STDERR_FILENO) < 0) {
            close(err_fd);
            return 126;
        }
        close(err_fd);
    }

    if (setpgid(0, 0) != 0 && getpgrp() != getpid()) {
        perror("pgroup_exec: setpgid");
        return 126;
    }

    if (write_pgid_file(pgid_file, getpgrp()) != 0) {
        perror("pgroup_exec: write_pgid_file");
        return 126;
    }

    signal(SIGPIPE, SIG_DFL);

    execvp(argv[5], &argv[5]);
    int saved_errno = errno;
    perror("pgroup_exec: execvp");
    return (saved_errno == ENOENT) ? 127 : 126;
}

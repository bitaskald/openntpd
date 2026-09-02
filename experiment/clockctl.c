/* Linux-only clock state helper for the OpenNTPD transport experiment. */

#define _GNU_SOURCE
#include <sys/timex.h>

#include <errno.h>
#include <inttypes.h>
#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static void
die(const char *operation)
{
	fprintf(stderr, "%s: %s\n", operation, strerror(errno));
	exit(1);
}

static uint64_t
timespec_ns(const struct timespec *value)
{
	return ((uint64_t)value->tv_sec * 1000000000ULL + value->tv_nsec);
}

static uint64_t
parse_u64(const char *value)
{
	char *end = NULL;
	unsigned long long parsed;

	errno = 0;
	parsed = strtoull(value, &end, 10);
	if (errno != 0 || end == value || *end != '\0') {
		errno = EINVAL;
		die("parse integer");
	}
	return ((uint64_t)parsed);
}

static long
parse_long(const char *value)
{
	char *end = NULL;
	long parsed;

	errno = 0;
	parsed = strtol(value, &end, 10);
	if (errno != 0 || end == value || *end != '\0') {
		errno = EINVAL;
		die("parse integer");
	}
	return (parsed);
}

static double
parse_double(const char *value)
{
	char *end = NULL;
	double parsed;

	errno = 0;
	parsed = strtod(value, &end);
	if (errno != 0 || end == value || *end != '\0' || !isfinite(parsed)) {
		errno = EINVAL;
		die("parse floating point value");
	}
	return (parsed);
}

static void
snapshot(void)
{
	struct timespec realtime, monotonic;
	struct timex timex;
	int state;

	if (clock_gettime(CLOCK_REALTIME, &realtime) == -1)
		die("clock_gettime realtime");
	if (clock_gettime(CLOCK_MONOTONIC, &monotonic) == -1)
		die("clock_gettime monotonic");
	memset(&timex, 0, sizeof(timex));
	if ((state = adjtimex(&timex)) == -1)
		die("adjtimex query");
	printf("{\"realtime_ns\":%" PRIu64
	    ",\"monotonic_ns\":%" PRIu64
	    ",\"frequency_scaled_ppm\":%ld"
	    ",\"frequency_ppm\":%.9f"
	    ",\"offset_us\":%ld,\"status\":%d,\"state\":%d,"
	    "\"maxerror_us\":%ld,\"esterror_us\":%ld}\n",
	    timespec_ns(&realtime), timespec_ns(&monotonic), timex.freq,
	    (double)timex.freq / 65536.0, timex.offset, timex.status, state,
	    timex.maxerror, timex.esterror);
}

static void
set_frequency(long scaled)
{
	struct timex timex;

	memset(&timex, 0, sizeof(timex));
	timex.modes = ADJ_FREQUENCY;
	timex.freq = scaled;
	if (adjtimex(&timex) == -1)
		die("adjtimex set frequency");
}

static void
add_frequency(double ppm)
{
	struct timex timex;
	long delta;

	memset(&timex, 0, sizeof(timex));
	if (adjtimex(&timex) == -1)
		die("adjtimex query frequency");
	delta = lround(ppm * 65536.0);
	set_frequency(timex.freq + delta);
}

static void
set_offset(long microseconds)
{
	struct timex timex;

	memset(&timex, 0, sizeof(timex));
	timex.modes = ADJ_OFFSET_SINGLESHOT;
	timex.offset = microseconds;
	if (adjtimex(&timex) == -1)
		die("adjtimex set offset");
}

static void
offset_clock(double seconds)
{
	struct timespec now;
	int64_t delta, ns;

	if (clock_gettime(CLOCK_REALTIME, &now) == -1)
		die("clock_gettime offset");
	delta = llround(seconds * 1000000000.0);
	ns = (int64_t)timespec_ns(&now) + delta;
	if (ns < 0) {
		errno = EINVAL;
		die("negative clock target");
	}
	now.tv_sec = ns / 1000000000LL;
	now.tv_nsec = ns % 1000000000LL;
	if (clock_settime(CLOCK_REALTIME, &now) == -1)
		die("clock_settime offset");
}

static void
restore_time(uint64_t saved_realtime, uint64_t saved_monotonic)
{
	struct timespec current_monotonic, target;
	uint64_t current_ns, target_ns;

	if (clock_gettime(CLOCK_MONOTONIC, &current_monotonic) == -1)
		die("clock_gettime restore");
	current_ns = timespec_ns(&current_monotonic);
	if (current_ns < saved_monotonic) {
		errno = EINVAL;
		die("monotonic clock moved backwards");
	}
	target_ns = saved_realtime + current_ns - saved_monotonic;
	target.tv_sec = target_ns / 1000000000ULL;
	target.tv_nsec = target_ns % 1000000000ULL;
	if (clock_settime(CLOCK_REALTIME, &target) == -1)
		die("clock_settime restore");
}

static void
usage(const char *program)
{
	fprintf(stderr, "usage: %s snapshot | offset-seconds N | "
	    "add-frequency-ppm N | set-frequency-scaled N | "
	    "clear-offset | set-offset-us N | "
	    "restore-time REALTIME_NS MONOTONIC_NS\n", program);
	exit(2);
}

int
main(int argc, char **argv)
{
	if (argc == 2 && strcmp(argv[1], "snapshot") == 0)
		snapshot();
	else if (argc == 3 && strcmp(argv[1], "offset-seconds") == 0)
		offset_clock(parse_double(argv[2]));
	else if (argc == 3 && strcmp(argv[1], "add-frequency-ppm") == 0)
		add_frequency(parse_double(argv[2]));
	else if (argc == 3 && strcmp(argv[1], "set-frequency-scaled") == 0)
		set_frequency(parse_long(argv[2]));
	else if (argc == 2 && strcmp(argv[1], "clear-offset") == 0)
		set_offset(0);
	else if (argc == 3 && strcmp(argv[1], "set-offset-us") == 0)
		set_offset(parse_long(argv[2]));
	else if (argc == 4 && strcmp(argv[1], "restore-time") == 0)
		restore_time(parse_u64(argv[2]), parse_u64(argv[3]));
	else
		usage(argv[0]);
	return (0);
}

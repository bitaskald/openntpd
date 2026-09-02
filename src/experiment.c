/*
 * Copyright (c) 2026 Bitaskáld
 *
 * Permission to use, copy, modify, and distribute this software for any
 * purpose with or without fee is hereby granted, provided that the above
 * copyright notice and this permission notice appear in all copies.
 *
 * THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES
 * WITH REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF
 * MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR
 * ANY SPECIAL, DIRECT, INDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES
 * WHATSOEVER RESULTING FROM LOSS OF USE, DATA OR PROFITS, WHETHER IN AN
 * ACTION OF CONTRACT, NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING OUT OF
 * OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.
 */

/*
 * Experiment-only tracing and controls.
 *
 * The daemon's ordinary behavior is unchanged unless an
 * OPENNTPD_EXPERIMENT_ID is present in its environment.  The experiment
 * runner opens one trace per ntp engine before chroot/privilege separation,
 * then collects and joins the client and server records by the opaque NTP
 * originate token.  This keeps the standard NTP packet format untouched.
 */

#include <sys/types.h>
#include <sys/time.h>

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <time.h>
#include <unistd.h>

#include "ntpd.h"

struct experiment_config {
	FILE		*trace;
	int		 control_fd;
	const char	*id;
	const char	*transport;
	const char	*test;
	const char	*condition;
	const char	*role;
	uint64_t	 repetition;
	uint64_t	 seed;
	uint64_t	 server_sequence;
	uint64_t	 drop_ppm;
	uint64_t	 burst_every;
	uint64_t	 burst_length;
	time_t		 interval;
	time_t		 timeout;
	int		 enabled;
	int		 reference;
	int		 no_discipline;
};

static struct experiment_config expcfg;

static uint64_t	parse_u64_env(const char *, uint64_t, uint64_t);
static int	parse_bool_env(const char *);
static void	json_string(FILE *, const char *);
static void	json_double(FILE *, double);
static void	json_metadata(FILE *);
static uint64_t	lfp_token(struct l_fixedpt);
static const char *transport_name(enum ntp_transport);
static double	peer_jitter(const struct ntp_peer *);
static int	filter_good(const struct ntp_peer *);
static double	frequency_ppm(void);
static uint64_t	hash64(uint64_t);
static int	control_drop_all(void);

static uint64_t
parse_u64_env(const char *name, uint64_t fallback, uint64_t maximum)
{
	const char	*s;
	char		*end = NULL;
	unsigned long long value;

	s = getenv(name);
	if (s == NULL || *s == '\0')
		return (fallback);
	errno = 0;
	value = strtoull(s, &end, 10);
	if (errno != 0 || end == s || *end != '\0' || value > maximum)
		return (fallback);
	return ((uint64_t)value);
}

static int
parse_bool_env(const char *name)
{
	const char *s = getenv(name);

	if (s == NULL)
		return (0);
	return (strcmp(s, "1") == 0 || strcasecmp(s, "true") == 0 ||
	    strcasecmp(s, "yes") == 0);
}

static void
json_string(FILE *fp, const char *s)
{
	const unsigned char *p;

	fputc('"', fp);
	if (s != NULL) {
		for (p = (const unsigned char *)s; *p != '\0'; p++) {
			switch (*p) {
			case '"':
				fputs("\\\"", fp);
				break;
			case '\\':
				fputs("\\\\", fp);
				break;
			case '\b':
				fputs("\\b", fp);
				break;
			case '\f':
				fputs("\\f", fp);
				break;
			case '\n':
				fputs("\\n", fp);
				break;
			case '\r':
				fputs("\\r", fp);
				break;
			case '\t':
				fputs("\\t", fp);
				break;
			default:
				if (*p < 0x20)
					fprintf(fp, "\\u%04x", *p);
				else
					fputc(*p, fp);
			}
		}
	}
	fputc('"', fp);
}

static void
json_double(FILE *fp, double value)
{
	if (isfinite(value))
		fprintf(fp, "%.17g", value);
	else
		fputs("null", fp);
}

static void
json_metadata(FILE *fp)
{
	fputs("\"experiment_id\":", fp);
	json_string(fp, expcfg.id);
	fprintf(fp, ",\"repetition\":%" PRIu64, expcfg.repetition);
	fputs(",\"transport\":", fp);
	json_string(fp, expcfg.transport);
	fputs(",\"test\":", fp);
	json_string(fp, expcfg.test);
	fputs(",\"condition\":", fp);
	json_string(fp, expcfg.condition);
	fputs(",\"role\":", fp);
	json_string(fp, expcfg.role);
}

int
experiment_init(void)
{
	const char *path;

	memset(&expcfg, 0, sizeof(expcfg));
	expcfg.control_fd = -1;
	expcfg.id = getenv("OPENNTPD_EXPERIMENT_ID");
	if (expcfg.id == NULL || *expcfg.id == '\0')
		return (0);
	expcfg.enabled = 1;
	expcfg.transport = getenv("OPENNTPD_EXPERIMENT_TRANSPORT");
	expcfg.test = getenv("OPENNTPD_EXPERIMENT_TEST");
	expcfg.condition = getenv("OPENNTPD_EXPERIMENT_CONDITION");
	expcfg.role = getenv("OPENNTPD_EXPERIMENT_ROLE");
	if (expcfg.transport == NULL)
		expcfg.transport = "unknown";
	if (expcfg.test == NULL)
		expcfg.test = "unknown";
	if (expcfg.condition == NULL)
		expcfg.condition = "unknown";
	if (expcfg.role == NULL)
		expcfg.role = "unknown";
	expcfg.repetition = parse_u64_env("OPENNTPD_EXPERIMENT_REPETITION",
	    0, UINT64_MAX);
	expcfg.seed = parse_u64_env("OPENNTPD_EXPERIMENT_SEED", 0,
	    UINT64_MAX);
	expcfg.drop_ppm = parse_u64_env("OPENNTPD_EXPERIMENT_DROP_PPM", 0,
	    1000000);
	expcfg.burst_every = parse_u64_env(
	    "OPENNTPD_EXPERIMENT_BURST_DROP_EVERY", 0, UINT64_MAX);
	expcfg.burst_length = parse_u64_env(
	    "OPENNTPD_EXPERIMENT_BURST_DROP_LENGTH", 0, UINT64_MAX);
	expcfg.interval = (time_t)parse_u64_env(
	    "OPENNTPD_EXPERIMENT_INTERVAL_SECONDS", 1, 3600);
	expcfg.timeout = (time_t)parse_u64_env(
	    "OPENNTPD_EXPERIMENT_TIMEOUT_SECONDS", 2, 3600);
	expcfg.reference = parse_bool_env("OPENNTPD_EXPERIMENT_REFERENCE");
	expcfg.no_discipline = parse_bool_env(
	    "OPENNTPD_EXPERIMENT_NO_DISCIPLINE");
	path = getenv("OPENNTPD_EXPERIMENT_CONTROL");
	if (path != NULL && *path != '\0') {
		expcfg.control_fd = open(path, O_RDONLY | O_CLOEXEC);
		if (expcfg.control_fd == -1) {
			log_warn("open experiment control %s", path);
			return (-1);
		}
	}

	path = getenv("OPENNTPD_EXPERIMENT_TRACE");
	if (path == NULL || *path == '\0')
		return (0);
	expcfg.trace = fopen(path, "a");
	if (expcfg.trace == NULL) {
		log_warn("open experiment trace %s", path);
		return (-1);
	}
	if (setvbuf(expcfg.trace, NULL, _IOLBF, 0) != 0) {
		log_warn("line buffer experiment trace");
		fclose(expcfg.trace);
		expcfg.trace = NULL;
		return (-1);
	}

	fputs("{\"record\":\"lifecycle\",", expcfg.trace);
	json_metadata(expcfg.trace);
	fputs(",\"event\":\"trace_open\"}\n", expcfg.trace);
	return (0);
}

void
experiment_close(void)
{
	if (expcfg.trace != NULL) {
		fputs("{\"record\":\"lifecycle\",", expcfg.trace);
		json_metadata(expcfg.trace);
		fputs(",\"event\":\"trace_close\"}\n", expcfg.trace);
		fclose(expcfg.trace);
	}
	if (expcfg.control_fd != -1)
		close(expcfg.control_fd);
	memset(&expcfg, 0, sizeof(expcfg));
}

int
experiment_enabled(void)
{
	return (expcfg.enabled);
}

int
experiment_reference(void)
{
	return (expcfg.reference);
}

int
experiment_no_discipline(void)
{
	return (expcfg.no_discipline);
}

time_t
experiment_interval(time_t ordinary)
{
	return (expcfg.enabled ? expcfg.interval : ordinary);
}

time_t
experiment_timeout(time_t ordinary)
{
	return (expcfg.enabled ? expcfg.timeout : ordinary);
}

void
experiment_timestamp(struct ntp_timestamp *stamp, int corrected)
{
	struct timespec real, mono;
	int64_t ns, correction = 0;

	if (clock_gettime(CLOCK_REALTIME, &real) == -1 ||
	    clock_gettime(CLOCK_MONOTONIC, &mono) == -1)
		fatal("clock_gettime for experiment timestamp");
	/* The transport experiment deliberately uses raw CLOCK_REALTIME at
	 * T1--T4 on both hosts.  Preserve OpenNTPD's ordinary corrected-time
	 * behavior when experiment mode is not enabled. */
	if (corrected && !expcfg.enabled)
		correction = (int64_t)llround(getoffset() * 1000000000.0);
	ns = (int64_t)real.tv_sec * 1000000000LL + real.tv_nsec + correction;
	stamp->realtime_ns = ns < 0 ? 0 : (uint64_t)ns;
	stamp->monotonic_ns = (uint64_t)mono.tv_sec * 1000000000ULL +
	    (uint64_t)mono.tv_nsec;
	stamp->ntp = (double)real.tv_sec + JAN_1970 +
	    (double)real.tv_nsec / 1000000000.0 +
	    (double)correction / 1000000000.0;
}

void
experiment_query_begin(struct ntp_peer *p)
{
	p->experiment_sequence++;
	memset(&p->experiment_t1, 0, sizeof(p->experiment_t1));
}

void
experiment_mark_t1(struct ntp_peer *p)
{
	experiment_timestamp(&p->experiment_t1, 0);
	p->query.xmttime = p->experiment_t1.ntp;
}

static uint64_t
lfp_token(struct l_fixedpt value)
{
	return ((uint64_t)ntohl(value.int_partl) << 32 |
	    (uint64_t)ntohl(value.fractionl));
}

static const char *
transport_name(enum ntp_transport transport)
{
	switch (transport) {
	case NTP_TRANSPORT_UDP:
		return ("udp");
	case NTP_TRANSPORT_RDMA_UD:
		return ("rdma_ud");
	case NTP_TRANSPORT_RAW_UDP:
		return ("raw_udp");
	default:
		return ("unknown");
	}
}

static double
peer_jitter(const struct ntp_peer *p)
{
	double sum = 0.0, delta;
	int i, best = -1, count = 0;

	for (i = 0; i < OFFSET_ARRAY_SIZE; i++) {
		if (p->reply[i].delay <= 0.0)
			continue;
		if (best == -1 || p->reply[i].delay < p->reply[best].delay)
			best = i;
	}
	if (best == -1)
		return (NAN);
	for (i = 0; i < OFFSET_ARRAY_SIZE; i++) {
		if (i == best || p->reply[i].delay <= 0.0)
			continue;
		/* RFC 5905 peer jitter is the RMS difference between the
		 * surviving clock offsets and the lowest-delay sample. */
		delta = p->reply[i].offset - p->reply[best].offset;
		sum += delta * delta;
		count++;
	}
	if (count <= 1)
		return (0.0);
	return (sqrt(sum / count));
}

static int
filter_good(const struct ntp_peer *p)
{
	int i, count = 0;

	for (i = 0; i < OFFSET_ARRAY_SIZE; i++)
		if (p->reply[i].good)
			count++;
	return (count);
}

static double
frequency_ppm(void)
{
	int64_t frequency;

	if (adjfreq(NULL, &frequency) == -1)
		return (NAN);
	return ((double)frequency / 1000.0 / (double)(1LL << 32));
}

void
experiment_log_sample(struct ntp_peer *p, const struct ntp_msg *msg,
    const struct ntp_timestamp *t4, int accepted, const char *reason,
    double offset, double delay)
{
	struct ntp_timestamp observed;
	double t2 = NAN, t3 = NAN, processing = NAN;
	double raw_offset = offset, raw_delay = delay;
	double dispersion = NAN;
	uint64_t token;
	FILE *fp = expcfg.trace;

	if (fp == NULL)
		return;
	experiment_timestamp(&observed, 0);
	token = lfp_token(p->query.msg.xmttime);
	if (msg != NULL) {
		t2 = lfp_to_d(msg->rectime);
		t3 = lfp_to_d(msg->xmttime);
		processing = t3 - t2;
		dispersion = sfp_to_d(msg->dispersion);
		/* The experiment's primary measurements are calculated directly
		 * from the raw software T1--T4 placements.  OpenNTPD's internal
		 * offset includes getoffset(), which is correct for its filter and
		 * discipline loop but is not the raw relative-clock observation. */
		if (t4 != NULL && p->experiment_t1.realtime_ns != 0)
			raw_delay = (t4->ntp - p->query.xmttime) -
			    (t3 - t2);
		if (t4 != NULL && p->experiment_t1.realtime_ns != 0)
			raw_offset = ((t2 - p->query.xmttime) +
			    (t3 - t4->ntp)) / 2.0;
	}

	fputs("{\"record\":\"sample\",", fp);
	json_metadata(fp);
	fprintf(fp, ",\"sequence\":%" PRIu64, p->experiment_sequence);
	fprintf(fp, ",\"observation_time_unix_ns\":%" PRIu64,
	    observed.realtime_ns);
	fprintf(fp, ",\"observation_monotonic_ns\":%" PRIu64,
	    observed.monotonic_ns);
	fprintf(fp, ",\"query_token\":\"%016" PRIx64 "\"", token);
	fputs(",\"backend\":", fp);
	json_string(fp, transport_name(p->transport));
	fputs(",\"t1_ntp\":", fp);
	json_double(fp, p->query.xmttime);
	if (p->experiment_t1.realtime_ns != 0)
		fprintf(fp, ",\"t1_unix_ns\":%" PRIu64,
		    p->experiment_t1.realtime_ns);
	else
		fputs(",\"t1_unix_ns\":null", fp);
	fputs(",\"t2_ntp\":", fp);
	json_double(fp, t2);
	fputs(",\"t3_ntp\":", fp);
	json_double(fp, t3);
	if (msg != NULL) {
		fprintf(fp, ",\"t2_ntp_hex\":\"%08" PRIx32 "%08" PRIx32
		    "\",\"t3_ntp_hex\":\"%08" PRIx32 "%08" PRIx32 "\"",
		    ntohl(msg->rectime.int_partl), ntohl(msg->rectime.fractionl),
		    ntohl(msg->xmttime.int_partl), ntohl(msg->xmttime.fractionl));
	} else
		fputs(",\"t2_ntp_hex\":null,\"t3_ntp_hex\":null", fp);
	fputs(",\"t4_ntp\":", fp);
	json_double(fp, t4 == NULL ? NAN : t4->ntp);
	if (t4 != NULL)
		fprintf(fp, ",\"t4_unix_ns\":%" PRIu64, t4->realtime_ns);
	else
		fputs(",\"t4_unix_ns\":null", fp);
	fputs(",\"rtt_seconds\":", fp);
	json_double(fp, raw_delay);
	fputs(",\"clock_offset_seconds\":", fp);
	json_double(fp, raw_offset);
	fputs(",\"server_processing_seconds\":", fp);
	json_double(fp, processing);
	fprintf(fp, ",\"accepted\":%s,\"reject_reason\":",
	    accepted ? "true" : "false");
	if (accepted)
		fputs("null", fp);
	else
		json_string(fp, reason == NULL ? "rejected" : reason);
	fputs(",\"filtered_offset_seconds\":", fp);
	json_double(fp, p->update.offset);
	fputs(",\"peer_jitter_seconds\":", fp);
	json_double(fp, peer_jitter(p));
	fputs(",\"peer_dispersion_seconds\":", fp);
	json_double(fp, dispersion);
	fputs(",\"frequency_correction_ppm\":", fp);
	json_double(fp, frequency_ppm());
	fprintf(fp, ",\"peer_state\":%d,\"trust_level\":%u,"
	    "\"filter_good_samples\":%d,\"daemon_synced\":%s,"
	    "\"peer_stratum\":%u}\n", p->state, p->trustlevel,
	    filter_good(p), conf != NULL && conf->status.synced ? "true" : "false",
	    msg == NULL ? 0 : msg->stratum);
}

void
experiment_log_timeout(struct ntp_peer *p)
{
	experiment_log_sample(p, NULL, NULL, 0, "timeout", NAN, NAN);
}

void
experiment_server_begin(struct ntp_server_exchange *exchange,
    const struct ntp_msg *query, const struct ntp_timestamp *receive)
{
	memset(exchange, 0, sizeof(*exchange));
	exchange->receive = *receive;
	exchange->token = lfp_token(query->xmttime);
	exchange->sequence = ++expcfg.server_sequence;
}

void
experiment_server_submit(struct ntp_server_exchange *exchange,
    const struct ntp_msg *reply, const struct ntp_timestamp *transmit)
{
	FILE *fp = expcfg.trace;

	if (fp == NULL)
		return;
	fputs("{\"record\":\"server_exchange\",", fp);
	json_metadata(fp);
	fprintf(fp, ",\"sequence\":%" PRIu64, exchange->sequence);
	fprintf(fp, ",\"observation_time_unix_ns\":%" PRIu64,
	    transmit->realtime_ns);
	fprintf(fp, ",\"query_token\":\"%016" PRIx64 "\"",
	    exchange->token);
	fprintf(fp, ",\"t2_unix_ns\":%" PRIu64
	    ",\"t2_monotonic_ns\":%" PRIu64,
	    exchange->receive.realtime_ns, exchange->receive.monotonic_ns);
	fprintf(fp, ",\"t3_unix_ns\":%" PRIu64
	    ",\"t3_monotonic_ns\":%" PRIu64,
	    transmit->realtime_ns, transmit->monotonic_ns);
	fprintf(fp, ",\"t2_ntp_hex\":\"%08" PRIx32 "%08" PRIx32
	    "\",\"t3_ntp_hex\":\"%08" PRIx32 "%08" PRIx32 "\"",
	    ntohl(reply->rectime.int_partl), ntohl(reply->rectime.fractionl),
	    ntohl(reply->xmttime.int_partl), ntohl(reply->xmttime.fractionl));
	fprintf(fp, ",\"server_processing_ns\":%" PRIu64 "}\n",
	    transmit->monotonic_ns >= exchange->receive.monotonic_ns ?
	    transmit->monotonic_ns - exchange->receive.monotonic_ns : 0);
}

static uint64_t
hash64(uint64_t value)
{
	value += 0x9e3779b97f4a7c15ULL;
	value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9ULL;
	value = (value ^ (value >> 27)) * 0x94d049bb133111ebULL;
	return (value ^ (value >> 31));
}

static int
control_drop_all(void)
{
	char buf[64];
	ssize_t n;

	if (expcfg.control_fd == -1)
		return (0);
	n = pread(expcfg.control_fd, buf, sizeof(buf) - 1, 0);
	if (n <= 0)
		return (0);
	buf[n] = '\0';
	return (strstr(buf, "drop_all=1") != NULL);
}

int
experiment_drop_packet(enum ntp_transport transport, const char *direction,
    uint64_t sequence)
{
	uint64_t value, direction_hash = 0;
	const unsigned char *p;
	int drop = 0;

	if (!expcfg.enabled)
		return (0);
	if (control_drop_all())
		drop = 1;
	for (p = (const unsigned char *)direction; *p != '\0'; p++)
		direction_hash = direction_hash * 131 + *p;
	if (expcfg.burst_every != 0 && expcfg.burst_length != 0 &&
	    sequence % expcfg.burst_every < expcfg.burst_length)
		drop = 1;
	value = hash64(sequence ^ expcfg.seed ^ direction_hash);
	if (value % 1000000 < expcfg.drop_ppm)
		drop = 1;
	if (drop)
		experiment_log_transport(transport, "injected_drop",
		    direction, sequence);
	return (drop);
}

void
experiment_log_transport(enum ntp_transport transport, const char *event,
    const char *detail, uint64_t count)
{
	struct ntp_timestamp observed;
	FILE *fp = expcfg.trace;

	if (fp == NULL)
		return;
	experiment_timestamp(&observed, 0);
	fputs("{\"record\":\"transport_event\",", fp);
	json_metadata(fp);
	fprintf(fp, ",\"observation_time_unix_ns\":%" PRIu64,
	    observed.realtime_ns);
	fputs(",\"backend\":", fp);
	json_string(fp, transport_name(transport));
	fputs(",\"event\":", fp);
	json_string(fp, event);
	fputs(",\"detail\":", fp);
	json_string(fp, detail == NULL ? "" : detail);
	fprintf(fp, ",\"count\":%" PRIu64 "}\n", count);
}

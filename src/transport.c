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

#include <sys/types.h>
#include <sys/socket.h>

#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "ntpd.h"

#ifndef HAVE_RDMA

int
transport_init(struct ntpd_conf *lconf, struct servent *se)
{
	struct listen_addr	*la;
	struct ntp_peer		*p;

	(void)se;
	TAILQ_FOREACH(la, &lconf->listen_addrs, entry) {
		if (la->transport != NTP_TRANSPORT_UDP) {
			log_warnx("transport support was not built in");
			return (-1);
		}
	}
	TAILQ_FOREACH(p, &lconf->ntp_peers, entry) {
		if (p->transport != NTP_TRANSPORT_UDP) {
			log_warnx("transport support was not built in");
			return (-1);
		}
	}
	return (0);
}

int
transport_restart(struct ntpd_conf *lconf)
{
	(void)lconf;
	return (0);
}

void
transport_close(struct ntpd_conf *lconf)
{
	(void)lconf;
}

int
transport_client_send(struct ntp_peer *p, const struct ntp_msg *msg)
{
	(void)p;
	(void)msg;
	errno = EPROTONOSUPPORT;
	return (-1);
}

int
transport_client_dispatch(struct ntp_peer *p, u_int8_t settime,
    u_int8_t automatic)
{
	(void)p;
	(void)settime;
	(void)automatic;
	errno = EPROTONOSUPPORT;
	return (-1);
}

void
transport_client_reset(struct ntp_peer *p)
{
	(void)p;
}

int
transport_server_dispatch(struct listen_addr *la, struct ntpd_conf *lconf)
{
	(void)la;
	(void)lconf;
	errno = EPROTONOSUPPORT;
	return (-1);
}

#else /* HAVE_RDMA */

#include <sys/epoll.h>

#include <infiniband/verbs.h>

#define RDMA_RX_DEPTH		64
#define RDMA_TX_DEPTH		32
#define RDMA_GRH_SIZE		40
#define VERBS_BUFFER_SIZE	2048
#define RDMA_DISCOVERY_MAGIC	0x4f4e5452U	/* "ONTR" */
#define RDMA_DISCOVERY_VERSION	1
#define RDMA_DISCOVERY_QUERY	1
#define RDMA_DISCOVERY_REPLY	2
#define RDMA_NTP_QKEY		0x4f4e5450U	/* "ONTP" */
#define RAW_CLIENT_PORT_BASE	49152
#define RAW_ETHERTYPE_IPV4	0x0800
#define RAW_IP_VERSION_IHL	0x45
#define RAW_IP_DF		0x4000
#define RAW_IP_TTL		64

enum rdma_wr_kind {
	RDMA_WR_RECV,
	RDMA_WR_SEND
};

struct transport_ctx;

struct rdma_wr_slot {
	enum rdma_wr_kind	 kind;
	struct transport_ctx	*ctx;
};

struct rdma_rx_slot {
	struct rdma_wr_slot	 base;
	size_t			 offset;
};

struct rdma_tx_slot {
	struct rdma_wr_slot	 base;
	size_t			 offset;
	struct ibv_ah		*ah;
	int			 transient_ah;
	int			 busy;
};

struct rdma_discovery {
	uint32_t	magic;
	uint16_t	version;
	uint16_t	type;
	uint32_t	qpn;
	uint32_t	qkey;
	uint16_t	lid;
	uint8_t		port;
	uint8_t		reserved;
} __attribute__((__packed__));

struct raw_ether_header {
	uint8_t		dst[NTP_LLADDR_LEN];
	uint8_t		src[NTP_LLADDR_LEN];
	uint16_t	ethertype;
} __attribute__((__packed__));

struct raw_ipv4_header {
	uint8_t		version_ihl;
	uint8_t		tos;
	uint16_t	total_length;
	uint16_t	id;
	uint16_t	fragment;
	uint8_t		ttl;
	uint8_t		protocol;
	uint16_t	checksum;
	uint32_t	src;
	uint32_t	dst;
} __attribute__((__packed__));

struct raw_udp_header {
	uint16_t	src_port;
	uint16_t	dst_port;
	uint16_t	length;
	uint16_t	checksum;
} __attribute__((__packed__));

struct raw_flow_rule {
	struct ibv_flow_attr		attr;
	struct ibv_flow_spec_eth	eth;
	struct ibv_flow_spec_ipv4	ipv4;
	struct ibv_flow_spec_tcp_udp	udp;
} __attribute__((__packed__, __aligned__(8)));

struct raw_packet {
	const u_char	*payload;
	size_t		 payload_len;
	u_int8_t	 src_mac[NTP_LLADDR_LEN];
	struct in_addr	 src_ip;
	struct in_addr	 dst_ip;
	uint16_t	 src_port;
	uint16_t	 dst_port;
};

struct transport_ctx {
	enum ntp_transport	 transport;
	int			 is_server;
	int			 epfd;
	int			 control_fd;
	uint8_t			 port;
	uint16_t		 lid;
	struct ibv_context	*verbs;
	struct ibv_pd		*pd;
	struct ibv_comp_channel	*channel;
	struct ibv_cq		*cq;
	struct ibv_qp		*qp;
	struct ibv_mr		*rx_mr;
	struct ibv_mr		*tx_mr;
	u_char			*rx_buf;
	u_char			*tx_buf;
	size_t			 rx_stride;
	size_t			 tx_stride;
	struct rdma_rx_slot	 rx[RDMA_RX_DEPTH];
	struct rdma_tx_slot	 tx[RDMA_TX_DEPTH];
	struct ibv_ah		*remote_ah;
	uint32_t		 remote_qpn;
	uint32_t		 remote_qkey;
	int			 endpoint_ready;
	struct ibv_flow		*flow;
	u_int8_t		 local_mac[NTP_LLADDR_LEN];
	u_int8_t		 remote_mac[NTP_LLADDR_LEN];
	struct in_addr		 local_ip;
	struct in_addr		 remote_ip;
	uint16_t		 local_port;
	uint16_t		 remote_port;
	u_char			 pending[NTP_MSGSIZE];
	size_t			 pending_len;
	struct listen_addr	*listener;
	struct ntp_peer		*peer;
	uint64_t		 tx_errors;
	uint64_t		 rx_errors;
	uint64_t		 cq_errors;
	uint64_t		 repost_errors;
	uint64_t		 ring_overruns;
};

static int	add_epoll_fd(struct transport_ctx *, int);
static int	set_nonblock(int);
static void	destroy_verbs_context(struct transport_ctx *);
static int	configure_qp(struct transport_ctx *);
static int	recover_qp(struct transport_ctx *, const char *);
static struct transport_ctx *create_verbs_context(const char *, uint8_t, int,
		    enum ntp_transport);
static int	create_server_control(struct transport_ctx *,
		    struct sockaddr *);
static int	create_client_control(struct transport_ctx *,
		    struct sockaddr *, struct sockaddr *);
static int	post_receive(struct transport_ctx *, struct rdma_rx_slot *);
static int	post_send(struct transport_ctx *, const void *, size_t,
		    struct ibv_ah *, uint32_t, uint32_t, int);
static int	create_raw_flow(struct transport_ctx *, int);
static int	raw_send(struct transport_ctx *, const void *, size_t,
		    const u_int8_t *, struct in_addr, uint16_t, struct in_addr,
		    uint16_t);
static int	raw_parse(struct transport_ctx *, const void *, size_t,
		    struct raw_packet *);
static int	send_discovery(struct transport_ctx *);
static int	dispatch_server_control(struct transport_ctx *);
static int	dispatch_client_control(struct transport_ctx *);
static int	dispatch_cq(struct transport_ctx *, struct ntpd_conf *,
		    u_int8_t, u_int8_t);
static int	dispatch_epoll(struct transport_ctx *, struct ntpd_conf *,
		    u_int8_t, u_int8_t);

static int
set_nonblock(int fd)
{
	int flags;

	if ((flags = fcntl(fd, F_GETFL)) == -1)
		return (-1);
	if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) == -1)
		return (-1);
	return (0);
}

static void
destroy_verbs_context(struct transport_ctx *ctx)
{
	int i;

	if (ctx == NULL)
		return;
	if (ctx->flow != NULL)
		ibv_destroy_flow(ctx->flow);
	if (ctx->qp != NULL)
		ibv_destroy_qp(ctx->qp);
	for (i = 0; i < RDMA_TX_DEPTH; i++)
		if (ctx->tx[i].transient_ah && ctx->tx[i].ah != NULL)
			ibv_destroy_ah(ctx->tx[i].ah);
	if (ctx->remote_ah != NULL)
		ibv_destroy_ah(ctx->remote_ah);
	if (ctx->rx_mr != NULL)
		ibv_dereg_mr(ctx->rx_mr);
	if (ctx->tx_mr != NULL)
		ibv_dereg_mr(ctx->tx_mr);
	if (ctx->cq != NULL)
		ibv_destroy_cq(ctx->cq);
	if (ctx->channel != NULL)
		ibv_destroy_comp_channel(ctx->channel);
	if (ctx->pd != NULL)
		ibv_dealloc_pd(ctx->pd);
	if (ctx->verbs != NULL)
		ibv_close_device(ctx->verbs);
	if (ctx->control_fd != -1)
		close(ctx->control_fd);
	if (ctx->epfd != -1)
		close(ctx->epfd);
	free(ctx->rx_buf);
	free(ctx->tx_buf);
	free(ctx);
}

static int
add_epoll_fd(struct transport_ctx *ctx, int fd)
{
	struct epoll_event ev;

	memset(&ev, 0, sizeof(ev));
	ev.events = EPOLLIN;
	ev.data.fd = fd;
	return (epoll_ctl(ctx->epfd, EPOLL_CTL_ADD, fd, &ev));
}

static struct ibv_context *
open_device(const char *name)
{
	struct ibv_device	**devices;
	struct ibv_context	 *verbs = NULL;
	int			  count, i;

	devices = ibv_get_device_list(&count);
	if (devices == NULL)
		return (NULL);
	for (i = 0; i < count; i++) {
		if (strcmp(ibv_get_device_name(devices[i]), name) != 0)
			continue;
		verbs = ibv_open_device(devices[i]);
		break;
	}
	ibv_free_device_list(devices);
	if (verbs == NULL && i == count)
		errno = ENODEV;
	return (verbs);
}

static int
post_receive(struct transport_ctx *ctx, struct rdma_rx_slot *slot)
{
	struct ibv_recv_wr	 wr, *bad;
	struct ibv_sge		 sge;

	memset(&sge, 0, sizeof(sge));
	sge.addr = (uintptr_t)(ctx->rx_buf + slot->offset);
	sge.length = ctx->rx_stride;
	sge.lkey = ctx->rx_mr->lkey;
	memset(&wr, 0, sizeof(wr));
	wr.wr_id = (uintptr_t)&slot->base;
	wr.sg_list = &sge;
	wr.num_sge = 1;
	return (ibv_post_recv(ctx->qp, &wr, &bad));
}

static int
configure_qp(struct transport_ctx *ctx)
{
	struct ibv_qp_attr attr;
	int rc;

	memset(&attr, 0, sizeof(attr));
	attr.qp_state = IBV_QPS_INIT;
	attr.port_num = ctx->port;
	if (ctx->transport == NTP_TRANSPORT_RDMA_UD) {
		attr.pkey_index = 0;
		attr.qkey = RDMA_NTP_QKEY;
		rc = ibv_modify_qp(ctx->qp, &attr, IBV_QP_STATE |
		    IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_QKEY);
	} else
		rc = ibv_modify_qp(ctx->qp, &attr,
		    IBV_QP_STATE | IBV_QP_PORT);
	if (rc != 0)
		goto fail;
	memset(&attr, 0, sizeof(attr));
	attr.qp_state = IBV_QPS_RTR;
	if ((rc = ibv_modify_qp(ctx->qp, &attr, IBV_QP_STATE)) != 0)
		goto fail;
	memset(&attr, 0, sizeof(attr));
	attr.qp_state = IBV_QPS_RTS;
	attr.sq_psn = arc4random() & 0xffffff;
	if (ctx->transport == NTP_TRANSPORT_RDMA_UD)
		rc = ibv_modify_qp(ctx->qp, &attr,
		    IBV_QP_STATE | IBV_QP_SQ_PSN);
	else
		rc = ibv_modify_qp(ctx->qp, &attr, IBV_QP_STATE);
	if (rc == 0)
		return (0);
fail:
	errno = rc;
	return (-1);
}

static int
recover_qp(struct transport_ctx *ctx, const char *reason)
{
	struct ibv_qp_attr attr;
	struct ibv_wc wc[32];
	int i, n, rc;

	experiment_log_transport(ctx->transport, "qp_recovery_begin", reason,
	    ctx->cq_errors);
	/* mlx5 flow creation requires privileges held before the NTP engine
	 * drops to its chrooted user.  A raw-packet flow remains attached to the
	 * same QP across RESET -> RTS, so retain it; UD has no flow object. */
	if (ctx->flow != NULL && ctx->transport != NTP_TRANSPORT_RAW_UDP) {
		ibv_destroy_flow(ctx->flow);
		ctx->flow = NULL;
	}
	memset(&attr, 0, sizeof(attr));
	attr.qp_state = IBV_QPS_RESET;
	if ((rc = ibv_modify_qp(ctx->qp, &attr, IBV_QP_STATE)) != 0) {
		errno = rc;
		return (-1);
	}
	while ((n = ibv_poll_cq(ctx->cq, 32, wc)) > 0)
		;
	if (n < 0)
		return (-1);
	for (i = 0; i < RDMA_TX_DEPTH; i++) {
		if (ctx->tx[i].transient_ah && ctx->tx[i].ah != NULL)
			ibv_destroy_ah(ctx->tx[i].ah);
		ctx->tx[i].ah = NULL;
		ctx->tx[i].transient_ah = 0;
		ctx->tx[i].busy = 0;
	}
	if (configure_qp(ctx) == -1)
		return (-1);
	for (i = 0; i < RDMA_RX_DEPTH; i++)
		if ((rc = post_receive(ctx, &ctx->rx[i])) != 0) {
			errno = rc;
			return (-1);
		}
	if (ctx->transport == NTP_TRANSPORT_RAW_UDP && ctx->flow == NULL &&
	    create_raw_flow(ctx, !ctx->is_server) == -1)
		return (-1);
	experiment_log_transport(ctx->transport, "qp_recovery_complete", reason,
	    ctx->cq_errors);
	return (0);
}

static struct transport_ctx *
create_verbs_context(const char *device, uint8_t port, int is_server,
    enum ntp_transport transport)
{
	struct transport_ctx	*ctx = NULL;
	struct ibv_port_attr	 port_attr;
	struct ibv_qp_init_attr	 init;
	int			 i, rc;

	if ((ctx = calloc(1, sizeof(*ctx))) == NULL)
		return (NULL);
	ctx->epfd = -1;
	ctx->control_fd = -1;
	ctx->port = port;
	ctx->is_server = is_server;
	ctx->transport = transport;
	ctx->rx_stride = VERBS_BUFFER_SIZE;
	ctx->tx_stride = VERBS_BUFFER_SIZE;

	if ((ctx->verbs = open_device(device)) == NULL) {
		log_warn("open RDMA device %s", device);
		goto fail;
	}
	if (ibv_query_port(ctx->verbs, port, &port_attr) != 0) {
		log_warn("query RDMA device %s port %u", device, port);
		goto fail;
	}
	if (port_attr.state != IBV_PORT_ACTIVE ||
	    (transport == NTP_TRANSPORT_RDMA_UD &&
	    port_attr.link_layer != IBV_LINK_LAYER_INFINIBAND) ||
	    (transport == NTP_TRANSPORT_RAW_UDP &&
	    port_attr.link_layer != IBV_LINK_LAYER_ETHERNET)) {
		log_warnx("device %s port %u has the wrong link state or layer",
		    device, port);
		goto fail;
	}
	ctx->lid = port_attr.lid;
	if (transport == NTP_TRANSPORT_RAW_UDP) {
		union ibv_gid gid;

		if (ibv_query_gid(ctx->verbs, port, 0, &gid) != 0) {
			log_warn("query Ethernet device GID");
			goto fail;
		}
		ctx->local_mac[0] = gid.raw[8] ^ 0x02;
		ctx->local_mac[1] = gid.raw[9];
		ctx->local_mac[2] = gid.raw[10];
		ctx->local_mac[3] = gid.raw[13];
		ctx->local_mac[4] = gid.raw[14];
		ctx->local_mac[5] = gid.raw[15];
	}

	if ((ctx->pd = ibv_alloc_pd(ctx->verbs)) == NULL) {
		log_warn("ibv_alloc_pd");
		goto fail;
	}
	if ((ctx->channel = ibv_create_comp_channel(ctx->verbs)) == NULL) {
		log_warn("ibv_create_comp_channel");
		goto fail;
	}
	if (set_nonblock(ctx->channel->fd) == -1) {
		log_warn("completion channel nonblocking mode");
		goto fail;
	}
	ctx->cq = ibv_create_cq(ctx->verbs, RDMA_RX_DEPTH + RDMA_TX_DEPTH,
	    ctx, ctx->channel, 0);
	if (ctx->cq == NULL) {
		log_warn("ibv_create_cq");
		goto fail;
	}
	if (ibv_req_notify_cq(ctx->cq, 0) != 0) {
		log_warn("ibv_req_notify_cq");
		goto fail;
	}

	memset(&init, 0, sizeof(init));
	init.qp_context = ctx;
	init.send_cq = ctx->cq;
	init.recv_cq = ctx->cq;
	init.qp_type = transport == NTP_TRANSPORT_RDMA_UD ?
	    IBV_QPT_UD : IBV_QPT_RAW_PACKET;
	init.cap.max_send_wr = RDMA_TX_DEPTH;
	init.cap.max_recv_wr = RDMA_RX_DEPTH;
	init.cap.max_send_sge = 1;
	init.cap.max_recv_sge = 1;
	init.cap.max_inline_data = NTP_MSGSIZE;
	if ((ctx->qp = ibv_create_qp(ctx->pd, &init)) == NULL) {
		log_warn("ibv_create_qp transport");
		goto fail;
	}
	if (configure_qp(ctx) == -1) {
		log_warn("move transport QP to RTS");
		goto fail;
	}

	ctx->rx_buf = calloc(RDMA_RX_DEPTH, ctx->rx_stride);
	ctx->tx_buf = calloc(RDMA_TX_DEPTH, ctx->tx_stride);
	if (ctx->rx_buf == NULL || ctx->tx_buf == NULL) {
		log_warn("allocate RDMA buffers");
		goto fail;
	}
	ctx->rx_mr = ibv_reg_mr(ctx->pd, ctx->rx_buf,
	    RDMA_RX_DEPTH * ctx->rx_stride, IBV_ACCESS_LOCAL_WRITE);
	ctx->tx_mr = ibv_reg_mr(ctx->pd, ctx->tx_buf,
	    RDMA_TX_DEPTH * ctx->tx_stride, 0);
	if (ctx->rx_mr == NULL || ctx->tx_mr == NULL) {
		log_warn("ibv_reg_mr");
		goto fail;
	}
	for (i = 0; i < RDMA_RX_DEPTH; i++) {
		ctx->rx[i].base.kind = RDMA_WR_RECV;
		ctx->rx[i].base.ctx = ctx;
		ctx->rx[i].offset = i * ctx->rx_stride;
		if ((rc = post_receive(ctx, &ctx->rx[i])) != 0) {
			errno = rc;
			log_warn("post RDMA receive");
			goto fail;
		}
	}
	for (i = 0; i < RDMA_TX_DEPTH; i++) {
		ctx->tx[i].base.kind = RDMA_WR_SEND;
		ctx->tx[i].base.ctx = ctx;
		ctx->tx[i].offset = i * ctx->tx_stride;
	}

	if ((ctx->epfd = epoll_create1(EPOLL_CLOEXEC)) == -1) {
		log_warn("epoll_create1 for RDMA transport");
		goto fail;
	}
	if (add_epoll_fd(ctx, ctx->channel->fd) == -1) {
		log_warn("epoll add RDMA completion channel");
		goto fail;
	}
	return (ctx);
fail:
	destroy_verbs_context(ctx);
	return (NULL);
}

static int
create_server_control(struct transport_ctx *ctx, struct sockaddr *local)
{
	ctx->control_fd = socket(local->sa_family,
	    SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
	if (ctx->control_fd == -1)
		return (-1);
	if (bind(ctx->control_fd, local, SA_LEN(local)) == -1)
		return (-1);
	return (add_epoll_fd(ctx, ctx->control_fd));
}

static int
create_client_control(struct transport_ctx *ctx, struct sockaddr *local,
    struct sockaddr *remote)
{
	ctx->control_fd = socket(remote->sa_family,
	    SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
	if (ctx->control_fd == -1)
		return (-1);
	if (local != NULL && bind(ctx->control_fd, local, SA_LEN(local)) == -1)
		return (-1);
	if (connect(ctx->control_fd, remote, SA_LEN(remote)) == -1)
		return (-1);
	return (add_epoll_fd(ctx, ctx->control_fd));
}

static int
post_send(struct transport_ctx *ctx, const void *buf, size_t len,
    struct ibv_ah *ah, uint32_t qpn, uint32_t qkey, int transient_ah)
{
	struct rdma_tx_slot	*slot = NULL;
	struct ibv_send_wr	 wr, *bad;
	struct ibv_sge		 sge;
	int			 i, rc;

	if (len > ctx->tx_stride) {
		errno = EMSGSIZE;
		return (-1);
	}
	for (i = 0; i < RDMA_TX_DEPTH; i++) {
		if (!ctx->tx[i].busy) {
			slot = &ctx->tx[i];
			break;
		}
	}
	if (slot == NULL) {
		errno = ENOBUFS;
		ctx->ring_overruns++;
		experiment_log_transport(ctx->transport, "send_ring_overrun",
		    "no free send work request", ctx->ring_overruns);
		return (-1);
	}

	memcpy(ctx->tx_buf + slot->offset, buf, len);
	slot->busy = 1;
	slot->ah = ah;
	slot->transient_ah = transient_ah;
	memset(&sge, 0, sizeof(sge));
	sge.addr = (uintptr_t)(ctx->tx_buf + slot->offset);
	sge.length = len;
	sge.lkey = ctx->tx_mr->lkey;
	memset(&wr, 0, sizeof(wr));
	wr.wr_id = (uintptr_t)&slot->base;
	wr.sg_list = &sge;
	wr.num_sge = 1;
	wr.opcode = IBV_WR_SEND;
	wr.send_flags = IBV_SEND_SIGNALED;
	if (ctx->transport == NTP_TRANSPORT_RDMA_UD) {
		wr.wr.ud.ah = ah;
		wr.wr.ud.remote_qpn = qpn;
		wr.wr.ud.remote_qkey = qkey;
	}
	if ((rc = ibv_post_send(ctx->qp, &wr, &bad)) != 0) {
		slot->busy = 0;
		if (transient_ah)
			ibv_destroy_ah(ah);
		errno = rc;
		ctx->tx_errors++;
		experiment_log_transport(ctx->transport, "post_send_error",
		    strerror(rc), ctx->tx_errors);
		return (-1);
	}
	return (0);
}

static uint32_t
checksum_add(uint32_t sum, const void *data, size_t len)
{
	const uint8_t *p = data;

	while (len > 1) {
		sum += ((uint16_t)p[0] << 8) | p[1];
		p += 2;
		len -= 2;
	}
	if (len != 0)
		sum += (uint16_t)p[0] << 8;
	return (sum);
}

static uint16_t
checksum_finish(uint32_t sum)
{
	while (sum >> 16)
		sum = (sum & 0xffff) + (sum >> 16);
	return ((uint16_t)~sum);
}

static uint32_t
udp_pseudo_sum(struct in_addr src, struct in_addr dst, uint16_t udp_len)
{
	uint8_t pseudo[12];

	memcpy(pseudo, &src.s_addr, sizeof(src.s_addr));
	memcpy(pseudo + 4, &dst.s_addr, sizeof(dst.s_addr));
	pseudo[8] = 0;
	pseudo[9] = IPPROTO_UDP;
	memcpy(pseudo + 10, &udp_len, sizeof(udp_len));
	return (checksum_add(0, pseudo, sizeof(pseudo)));
}

static int
create_raw_flow(struct transport_ctx *ctx, int match_remote)
{
	struct raw_flow_rule rule;

	memset(&rule, 0, sizeof(rule));
	rule.attr.type = IBV_FLOW_ATTR_NORMAL;
	rule.attr.size = sizeof(rule);
	rule.attr.priority = 0;
	rule.attr.num_of_specs = 3;
	rule.attr.port = ctx->port;

	rule.eth.type = IBV_FLOW_SPEC_ETH;
	rule.eth.size = sizeof(rule.eth);
	memcpy(rule.eth.val.dst_mac, ctx->local_mac, NTP_LLADDR_LEN);
	memset(rule.eth.mask.dst_mac, 0xff, NTP_LLADDR_LEN);
	rule.eth.val.ether_type = htons(RAW_ETHERTYPE_IPV4);
	rule.eth.mask.ether_type = htons(UINT16_MAX);

	rule.ipv4.type = IBV_FLOW_SPEC_IPV4;
	rule.ipv4.size = sizeof(rule.ipv4);
	rule.ipv4.val.dst_ip = ctx->local_ip.s_addr;
	rule.ipv4.mask.dst_ip = UINT32_MAX;
	if (match_remote) {
		rule.ipv4.val.src_ip = ctx->remote_ip.s_addr;
		rule.ipv4.mask.src_ip = UINT32_MAX;
	}

	rule.udp.type = IBV_FLOW_SPEC_UDP;
	rule.udp.size = sizeof(rule.udp);
	rule.udp.val.dst_port = ctx->local_port;
	rule.udp.mask.dst_port = htons(UINT16_MAX);
	if (match_remote) {
		rule.udp.val.src_port = ctx->remote_port;
		rule.udp.mask.src_port = htons(UINT16_MAX);
	}

	ctx->flow = ibv_create_flow(ctx->qp,
	    (struct ibv_flow_attr *)(void *)&rule);
	if (ctx->flow == NULL) {
		log_warn("create raw UDP flow");
		return (-1);
	}
	return (0);
}

static int
raw_send(struct transport_ctx *ctx, const void *payload, size_t payload_len,
    const u_int8_t *remote_mac, struct in_addr src_ip, uint16_t src_port,
    struct in_addr dst_ip, uint16_t dst_port)
{
	u_char frame[sizeof(struct raw_ether_header) +
	    sizeof(struct raw_ipv4_header) + sizeof(struct raw_udp_header) +
	    NTP_MSGSIZE];
	struct raw_ether_header *eth;
	struct raw_ipv4_header *ip;
	struct raw_udp_header *udp;
	u_char *body;
	uint16_t udp_len;
	uint32_t sum;
	size_t frame_len;

	if (payload_len > NTP_MSGSIZE) {
		errno = EMSGSIZE;
		return (-1);
	}
	frame_len = sizeof(*eth) + sizeof(*ip) + sizeof(*udp) + payload_len;
	memset(frame, 0, frame_len);
	eth = (struct raw_ether_header *)frame;
	ip = (struct raw_ipv4_header *)(eth + 1);
	udp = (struct raw_udp_header *)(ip + 1);
	body = (u_char *)(udp + 1);

	memcpy(eth->dst, remote_mac, NTP_LLADDR_LEN);
	memcpy(eth->src, ctx->local_mac, NTP_LLADDR_LEN);
	eth->ethertype = htons(RAW_ETHERTYPE_IPV4);

	ip->version_ihl = RAW_IP_VERSION_IHL;
	ip->tos = IPTOS_LOWDELAY;
	ip->total_length = htons(sizeof(*ip) + sizeof(*udp) + payload_len);
	ip->id = htons(arc4random() & UINT16_MAX);
	ip->fragment = htons(RAW_IP_DF);
	ip->ttl = RAW_IP_TTL;
	ip->protocol = IPPROTO_UDP;
	ip->src = src_ip.s_addr;
	ip->dst = dst_ip.s_addr;
	ip->checksum = htons(checksum_finish(checksum_add(0, ip, sizeof(*ip))));

	udp_len = htons(sizeof(*udp) + payload_len);
	udp->src_port = src_port;
	udp->dst_port = dst_port;
	udp->length = udp_len;
	memcpy(body, payload, payload_len);
	sum = udp_pseudo_sum(src_ip, dst_ip, udp_len);
	sum = checksum_add(sum, udp, sizeof(*udp) + payload_len);
	udp->checksum = htons(checksum_finish(sum));
	if (udp->checksum == 0)
		udp->checksum = htons(UINT16_MAX);

	return (post_send(ctx, frame, frame_len, NULL, 0, 0, 0));
}

static int
raw_parse(struct transport_ctx *ctx, const void *frame, size_t frame_len,
    struct raw_packet *packet)
{
	const struct raw_ether_header *eth = frame;
	const struct raw_ipv4_header *ip;
	const struct raw_udp_header *udp;
	struct in_addr src, dst;
	uint16_t ip_len, udp_len;
	uint32_t sum;

	if (frame_len < sizeof(*eth) + sizeof(*ip) + sizeof(*udp))
		return (-1);
	ip = (const struct raw_ipv4_header *)(eth + 1);
	udp = (const struct raw_udp_header *)(ip + 1);
	if (memcmp(eth->dst, ctx->local_mac, NTP_LLADDR_LEN) != 0 ||
	    ntohs(eth->ethertype) != RAW_ETHERTYPE_IPV4 ||
	    ip->version_ihl != RAW_IP_VERSION_IHL ||
	    ip->protocol != IPPROTO_UDP ||
	    (ntohs(ip->fragment) & 0x3fff) != 0)
		return (-1);
	ip_len = ntohs(ip->total_length);
	udp_len = ntohs(udp->length);
	if (ip_len < sizeof(*ip) + sizeof(*udp) ||
	    sizeof(*eth) + ip_len > frame_len ||
	    udp_len < sizeof(*udp) ||
	    udp_len != ip_len - sizeof(*ip))
		return (-1);
	if (checksum_finish(checksum_add(0, ip, sizeof(*ip))) != 0)
		return (-1);

	src.s_addr = ip->src;
	dst.s_addr = ip->dst;
	if (dst.s_addr != ctx->local_ip.s_addr ||
	    udp->dst_port != ctx->local_port)
		return (-1);
	if (!ctx->is_server &&
	    (src.s_addr != ctx->remote_ip.s_addr ||
	    udp->src_port != ctx->remote_port ||
	    memcmp(eth->src, ctx->remote_mac, NTP_LLADDR_LEN) != 0))
		return (-1);
	if (udp->checksum != 0) {
		sum = udp_pseudo_sum(src, dst, udp->length);
		sum = checksum_add(sum, udp, udp_len);
		if (checksum_finish(sum) != 0)
			return (-1);
	}

	memset(packet, 0, sizeof(*packet));
	packet->payload = (const u_char *)(udp + 1);
	packet->payload_len = udp_len - sizeof(*udp);
	memcpy(packet->src_mac, eth->src, NTP_LLADDR_LEN);
	packet->src_ip = src;
	packet->dst_ip = dst;
	packet->src_port = udp->src_port;
	packet->dst_port = udp->dst_port;
	return (0);
}

static void
fill_discovery(struct transport_ctx *ctx, struct rdma_discovery *msg,
    uint16_t type)
{
	memset(msg, 0, sizeof(*msg));
	msg->magic = htonl(RDMA_DISCOVERY_MAGIC);
	msg->version = htons(RDMA_DISCOVERY_VERSION);
	msg->type = htons(type);
	msg->qpn = htonl(ctx->qp->qp_num);
	msg->qkey = htonl(RDMA_NTP_QKEY);
	msg->lid = htons(ctx->lid);
	msg->port = ctx->port;
}

static int
send_discovery(struct transport_ctx *ctx)
{
	struct rdma_discovery msg;
	ssize_t n;

	fill_discovery(ctx, &msg, RDMA_DISCOVERY_QUERY);
	n = send(ctx->control_fd, &msg, sizeof(msg), 0);
	if (n == -1)
		return (-1);
	if ((size_t)n != sizeof(msg)) {
		errno = EIO;
		return (-1);
	}
	return (0);
}

static int
valid_discovery(const struct rdma_discovery *msg, uint16_t type)
{
	return (ntohl(msg->magic) == RDMA_DISCOVERY_MAGIC &&
	    ntohs(msg->version) == RDMA_DISCOVERY_VERSION &&
	    ntohs(msg->type) == type);
}

static int
dispatch_server_control(struct transport_ctx *ctx)
{
	struct sockaddr_storage from;
	struct rdma_discovery query, reply;
	socklen_t fromlen;
	ssize_t n;

	for (;;) {
		fromlen = sizeof(from);
		n = recvfrom(ctx->control_fd, &query, sizeof(query), 0,
		    (struct sockaddr *)&from, &fromlen);
		if (n == -1) {
			if (errno == EAGAIN || errno == EWOULDBLOCK)
				return (0);
			log_warn("RDMA discovery receive");
			return (-1);
		}
		if ((size_t)n != sizeof(query) ||
		    !valid_discovery(&query, RDMA_DISCOVERY_QUERY))
			continue;
		fill_discovery(ctx, &reply, RDMA_DISCOVERY_REPLY);
		n = sendto(ctx->control_fd, &reply, sizeof(reply), 0,
		    (struct sockaddr *)&from, fromlen);
		if (n == -1) {
			log_warn("RDMA discovery reply");
			return (-1);
		}
	}
}

static int
dispatch_client_control(struct transport_ctx *ctx)
{
	struct rdma_discovery msg;
	struct ibv_ah_attr attr;
	ssize_t n;

	for (;;) {
		n = recv(ctx->control_fd, &msg, sizeof(msg), 0);
		if (n == -1) {
			if (errno == EAGAIN || errno == EWOULDBLOCK)
				return (0);
			log_warn("RDMA discovery reply receive");
			return (-1);
		}
		if ((size_t)n != sizeof(msg) ||
		    !valid_discovery(&msg, RDMA_DISCOVERY_REPLY))
			continue;
		if (ctx->endpoint_ready)
			continue;

		memset(&attr, 0, sizeof(attr));
		attr.dlid = ntohs(msg.lid);
		attr.port_num = ctx->port;
		if (ctx->remote_ah != NULL)
			ibv_destroy_ah(ctx->remote_ah);
		ctx->remote_ah = ibv_create_ah(ctx->pd, &attr);
		if (ctx->remote_ah == NULL) {
			log_warn("create remote RDMA address handle");
			return (-1);
		}
		ctx->remote_qpn = ntohl(msg.qpn);
		ctx->remote_qkey = ntohl(msg.qkey);
		ctx->endpoint_ready = 1;
		log_debug("RDMA UD endpoint ready: LID 0x%04x QPN 0x%06x",
		    ntohs(msg.lid), ctx->remote_qpn);

		if (ctx->pending_len != 0) {
			experiment_mark_t1(ctx->peer);
			if (post_send(ctx, ctx->pending, ctx->pending_len,
			    ctx->remote_ah, ctx->remote_qpn, ctx->remote_qkey,
			    0) == -1) {
				log_warn("send pending RDMA NTP query");
				return (-1);
			}
			ctx->pending_len = 0;
		}
	}
}

static int
handle_send_completion(struct rdma_tx_slot *slot)
{
	if (slot->transient_ah && slot->ah != NULL)
		ibv_destroy_ah(slot->ah);
	slot->ah = NULL;
	slot->transient_ah = 0;
	slot->busy = 0;
	return (0);
}

static int
handle_server_receive(struct transport_ctx *ctx, struct ibv_wc *wc,
    struct rdma_rx_slot *slot, struct ntpd_conf *lconf)
{
	struct sockaddr_storage from;
	struct ntp_msg reply;
	struct ntp_timestamp receive;
	struct ntp_server_exchange exchange;
	struct ibv_ah *ah;
	u_char *buf;
	ssize_t len;
	int result;

	experiment_timestamp(&receive, 1);
	if (wc->byte_len < RDMA_GRH_SIZE) {
		ctx->rx_errors++;
		experiment_log_transport(ctx->transport, "short_receive",
		    "RDMA packet shorter than GRH", ctx->rx_errors);
		return (0);
	}
	buf = ctx->rx_buf + slot->offset;
	len = wc->byte_len - RDMA_GRH_SIZE;
	memset(&from, 0, sizeof(from));
	from.ss_family = AF_UNSPEC;
	if (server_prepare_reply((struct sockaddr *)&from,
	    buf + RDMA_GRH_SIZE, len, &receive, lconf, &reply, &exchange) != 1)
		return (0);

	ah = ibv_create_ah_from_wc(ctx->pd, wc, (struct ibv_grh *)buf,
	    ctx->port);
	if (ah == NULL) {
		log_warn("create RDMA reply address handle");
		return (-1);
	}
	if (server_submit_reply(ctx->transport, &reply, &exchange)) {
		ibv_destroy_ah(ah);
		return (0);
	}
	result = post_send(ctx, &reply, sizeof(reply), ah, wc->src_qp,
	    RDMA_NTP_QKEY, 1);
	server_reply_submitted(&reply, &exchange);
	if (result == -1) {
		log_warn("send RDMA NTP reply");
		return (-1);
	}
	return (0);
}

static int
handle_client_receive(struct transport_ctx *ctx, struct ibv_wc *wc,
    struct rdma_rx_slot *slot, u_int8_t settime, u_int8_t automatic)
{
	u_char *buf;
	ssize_t len;
	struct ntp_timestamp t4;

	experiment_timestamp(&t4, 0);
	if (wc->byte_len < RDMA_GRH_SIZE) {
		ctx->rx_errors++;
		experiment_log_transport(ctx->transport, "short_receive",
		    "RDMA packet shorter than GRH", ctx->rx_errors);
		return (0);
	}
	buf = ctx->rx_buf + slot->offset;
	len = wc->byte_len - RDMA_GRH_SIZE;
	return (client_dispatch_packet(ctx->peer, buf + RDMA_GRH_SIZE, len,
	    &t4, settime, automatic));
}

static int
handle_raw_server_receive(struct transport_ctx *ctx, struct ibv_wc *wc,
    struct rdma_rx_slot *slot, struct ntpd_conf *lconf)
{
	struct raw_packet packet;
	struct sockaddr_in from;
	struct ntp_msg reply;
	struct ntp_timestamp receive;
	struct ntp_server_exchange exchange;
	u_char *buf;
	int result;

	experiment_timestamp(&receive, 1);
	buf = ctx->rx_buf + slot->offset;
	if (raw_parse(ctx, buf, wc->byte_len, &packet) == -1) {
		ctx->rx_errors++;
		experiment_log_transport(ctx->transport, "malformed_frame",
		    "server raw packet validation", ctx->rx_errors);
		return (0);
	}
	memset(&from, 0, sizeof(from));
	from.sin_family = AF_INET;
	from.sin_addr = packet.src_ip;
	from.sin_port = packet.src_port;
	if (server_prepare_reply((struct sockaddr *)&from, packet.payload,
	    packet.payload_len, &receive, lconf, &reply, &exchange) != 1)
		return (0);
	if (server_submit_reply(ctx->transport, &reply, &exchange))
		return (0);
	result = raw_send(ctx, &reply, sizeof(reply), packet.src_mac,
	    packet.dst_ip, packet.dst_port, packet.src_ip,
	    packet.src_port);
	server_reply_submitted(&reply, &exchange);
	if (result == -1) {
		log_warn("send raw UDP NTP reply");
		return (-1);
	}
	return (0);
}

static int
handle_raw_client_receive(struct transport_ctx *ctx, struct ibv_wc *wc,
    struct rdma_rx_slot *slot, u_int8_t settime, u_int8_t automatic)
{
	struct raw_packet packet;
	u_char *buf;
	struct ntp_timestamp t4;

	experiment_timestamp(&t4, 0);
	buf = ctx->rx_buf + slot->offset;
	if (raw_parse(ctx, buf, wc->byte_len, &packet) == -1) {
		ctx->rx_errors++;
		experiment_log_transport(ctx->transport, "malformed_frame",
		    "client raw packet validation", ctx->rx_errors);
		return (0);
	}
	return (client_dispatch_packet(ctx->peer, packet.payload,
	    packet.payload_len, &t4, settime, automatic));
}

static int
dispatch_cq(struct transport_ctx *ctx, struct ntpd_conf *lconf,
    u_int8_t settime, u_int8_t automatic)
{
	struct ibv_cq *event_cq;
	void *event_ctx;
	struct ibv_wc wc[16];
	struct rdma_wr_slot *base;
	int events = 0, n, i, rc, result = 0, needs_recovery = 0;

	while (ibv_get_cq_event(ctx->channel, &event_cq, &event_ctx) == 0) {
		ibv_ack_cq_events(event_cq, 1);
		events++;
	}
	if (errno != EAGAIN && errno != EWOULDBLOCK) {
		log_warn("read RDMA completion event");
		ctx->cq_errors++;
		experiment_log_transport(ctx->transport, "cq_event_error",
		    strerror(errno), ctx->cq_errors);
		return (-1);
	}
	if (events == 0)
		return (0);
	if (ibv_req_notify_cq(ctx->cq, 0) != 0) {
		log_warn("rearm RDMA completion queue");
		ctx->cq_errors++;
		experiment_log_transport(ctx->transport, "cq_rearm_error",
		    strerror(errno), ctx->cq_errors);
		return (-1);
	}

	while ((n = ibv_poll_cq(ctx->cq, 16, wc)) > 0) {
		for (i = 0; i < n; i++) {
			base = (struct rdma_wr_slot *)(uintptr_t)wc[i].wr_id;
			if (wc[i].status != IBV_WC_SUCCESS) {
				log_warnx("RDMA completion failed: %s",
				    ibv_wc_status_str(wc[i].status));
				ctx->cq_errors++;
				experiment_log_transport(ctx->transport,
				    "completion_failure",
				    ibv_wc_status_str(wc[i].status), ctx->cq_errors);
				if (base->kind == RDMA_WR_SEND)
					handle_send_completion(
					    (struct rdma_tx_slot *)base);
				needs_recovery = 1;
				continue;
			}
			if (base->kind == RDMA_WR_SEND) {
				handle_send_completion((struct rdma_tx_slot *)base);
				continue;
			}

			if (ctx->transport == NTP_TRANSPORT_RAW_UDP) {
				if (ctx->is_server)
					rc = handle_raw_server_receive(ctx, &wc[i],
					    (struct rdma_rx_slot *)base, lconf);
				else
					rc = handle_raw_client_receive(ctx, &wc[i],
					    (struct rdma_rx_slot *)base, settime,
					    automatic);
			} else if (ctx->is_server)
				rc = handle_server_receive(ctx, &wc[i],
				    (struct rdma_rx_slot *)base, lconf);
			else
				rc = handle_client_receive(ctx, &wc[i],
				    (struct rdma_rx_slot *)base, settime, automatic);
			if (post_receive(ctx, (struct rdma_rx_slot *)base) != 0) {
				log_warn("repost RDMA receive");
				ctx->repost_errors++;
				experiment_log_transport(ctx->transport,
				    "receive_repost_error", strerror(errno),
				    ctx->repost_errors);
				needs_recovery = 1;
			}
			if (rc == 1)
				result = 1;
			else if (rc == -1)
				needs_recovery = 1;
		}
	}
	if (n < 0) {
		log_warn("poll RDMA completion queue");
		ctx->cq_errors++;
		experiment_log_transport(ctx->transport, "cq_poll_error",
		    strerror(errno), ctx->cq_errors);
		return (-1);
	}
	if (needs_recovery && recover_qp(ctx, "completion processing") == -1) {
		log_warn("recover transport queue pair");
		experiment_log_transport(ctx->transport, "qp_recovery_failed",
		    strerror(errno), ctx->cq_errors);
		return (-1);
	}
	return (result);
}

static int
dispatch_epoll(struct transport_ctx *ctx, struct ntpd_conf *lconf,
    u_int8_t settime, u_int8_t automatic)
{
	struct epoll_event ev[4];
	int i, n, rc, result = 0;

	n = epoll_wait(ctx->epfd, ev, 4, 0);
	if (n == -1) {
		if (errno == EINTR)
			return (0);
		log_warn("RDMA transport epoll_wait");
		return (-1);
	}
	for (i = 0; i < n; i++) {
		if (ev[i].data.fd == ctx->control_fd) {
			if (ctx->is_server)
				rc = dispatch_server_control(ctx);
			else
				rc = dispatch_client_control(ctx);
		} else if (ev[i].data.fd == ctx->channel->fd)
			rc = dispatch_cq(ctx, lconf, settime, automatic);
		else
			continue;
		if (rc == 1)
			result = 1;
		else if (rc == -1 && result != 1)
			result = -1;
	}
	return (result);
}

int
transport_init(struct ntpd_conf *lconf, struct servent *se)
{
	struct listen_addr	*la;
	struct ntp_peer		*p;
	struct transport_ctx	*ctx = NULL;
	struct sockaddr		*local, *remote;

	TAILQ_FOREACH(la, &lconf->listen_addrs, entry) {
		if (la->transport == NTP_TRANSPORT_UDP)
			continue;
		local = (struct sockaddr *)&la->sa;
		if (local->sa_family != AF_INET && local->sa_family != AF_INET6) {
			log_warnx("userspace transport listener requires an IP address");
			goto fail;
		}
		if (local->sa_family == AF_INET &&
		    ((struct sockaddr_in *)local)->sin_port == 0)
			((struct sockaddr_in *)local)->sin_port = se->s_port;
		else if (local->sa_family == AF_INET6 &&
		    ((struct sockaddr_in6 *)local)->sin6_port == 0)
			((struct sockaddr_in6 *)local)->sin6_port = se->s_port;

		ctx = create_verbs_context(la->device, la->ib_port, 1,
		    la->transport);
		if (ctx == NULL)
			goto fail;
		if (la->transport == NTP_TRANSPORT_RDMA_UD) {
			if (create_server_control(ctx, local) == -1) {
				log_warn("initialize RDMA UD listener on %s",
				    log_sockaddr(local));
				goto fail;
			}
			log_info("RDMA UD listening on %s via %s port %u, "
			    "LID 0x%04x QPN 0x%06x", log_sockaddr(local),
			    la->device, la->ib_port, ctx->lid, ctx->qp->qp_num);
		} else if (la->transport == NTP_TRANSPORT_RAW_UDP) {
			if (local->sa_family != AF_INET) {
				log_warnx("raw UDP currently supports IPv4 only");
				goto fail;
			}
			ctx->local_ip = ((struct sockaddr_in *)local)->sin_addr;
			ctx->local_port = ((struct sockaddr_in *)local)->sin_port;
			if (create_raw_flow(ctx, 0) == -1)
				goto fail;
			log_info("raw UDP listening on %s via %s port %u, "
			    "MAC %02x:%02x:%02x:%02x:%02x:%02x",
			    log_sockaddr(local), la->device, la->ib_port,
			    ctx->local_mac[0], ctx->local_mac[1],
			    ctx->local_mac[2], ctx->local_mac[3],
			    ctx->local_mac[4], ctx->local_mac[5]);
		} else {
			log_warnx("unknown userspace listener transport");
			goto fail;
		}
		ctx->listener = la;
		la->transport_ctx = ctx;
		la->fd = ctx->epfd;
		ctx = NULL;
	}

	TAILQ_FOREACH(p, &lconf->ntp_peers, entry) {
		if (p->transport == NTP_TRANSPORT_UDP)
			continue;
		if (p->addr == NULL) {
			log_warnx("userspace transport peer requires a numeric address");
			goto fail;
		}
		remote = (struct sockaddr *)&p->addr->ss;
		if (p->transport == NTP_TRANSPORT_RDMA_UD) {
			if (remote->sa_family == AF_INET)
				local = (struct sockaddr *)&p->query_addr4;
			else if (remote->sa_family == AF_INET6)
				local = (struct sockaddr *)&p->query_addr6;
			else {
				log_warnx("RDMA UD peer requires an IP address");
				goto fail;
			}
			if (local->sa_family != remote->sa_family)
				local = NULL;
			ctx = create_verbs_context(p->device, p->ib_port, 0,
			    p->transport);
			if (ctx == NULL ||
			    create_client_control(ctx, local, remote) == -1) {
				log_warn("initialize RDMA UD peer %s",
				    log_sockaddr(remote));
				goto fail;
			}
			log_info("RDMA UD peer %s via %s port %u, LID 0x%04x "
			    "QPN 0x%06x", log_sockaddr(remote), p->device,
			    p->ib_port, ctx->lid, ctx->qp->qp_num);
		} else if (p->transport == NTP_TRANSPORT_RAW_UDP) {
			if (remote->sa_family != AF_INET ||
			    p->query_addr4.sin_family != AF_INET ||
			    p->query_addr4.sin_addr.s_addr == INADDR_ANY ||
			    !p->has_lladdr) {
				log_warnx("raw UDP peer requires IPv4 query from and "
				    "lladdr settings");
				goto fail;
			}
			ctx = create_verbs_context(p->device, p->ib_port, 0,
			    p->transport);
			if (ctx == NULL)
				goto fail;
			ctx->local_ip = p->query_addr4.sin_addr;
			ctx->remote_ip =
			    ((struct sockaddr_in *)remote)->sin_addr;
			ctx->local_port = htons(RAW_CLIENT_PORT_BASE +
			    (p->id % (UINT16_MAX - RAW_CLIENT_PORT_BASE + 1)));
			ctx->remote_port =
			    ((struct sockaddr_in *)remote)->sin_port;
			memcpy(ctx->remote_mac, p->lladdr, NTP_LLADDR_LEN);
			if (create_raw_flow(ctx, 1) == -1)
				goto fail;
			log_info("raw UDP peer %s via %s port %u, local UDP "
			    "port %u", log_sockaddr(remote), p->device, p->ib_port,
			    ntohs(ctx->local_port));
		} else {
			log_warnx("unknown userspace peer transport");
			goto fail;
		}
		ctx->peer = p;
		p->transport_ctx = ctx;
		p->query.fd = ctx->epfd;
		ctx = NULL;
	}
	return (0);
fail:
	destroy_verbs_context(ctx);
	transport_close(lconf);
	return (-1);
}

int
transport_client_send(struct ntp_peer *p, const struct ntp_msg *msg)
{
	struct transport_ctx *ctx = p->transport_ctx;

	if (ctx == NULL) {
		errno = ENXIO;
		return (-1);
	}
	if (ctx->transport == NTP_TRANSPORT_RAW_UDP) {
		experiment_mark_t1(p);
		return (raw_send(ctx, msg, sizeof(*msg), ctx->remote_mac,
		    ctx->local_ip, ctx->local_port, ctx->remote_ip,
		    ctx->remote_port));
	}
	if (ctx->endpoint_ready) {
		experiment_mark_t1(p);
		return (post_send(ctx, msg, sizeof(*msg), ctx->remote_ah,
		    ctx->remote_qpn, ctx->remote_qkey, 0));
	}
	memcpy(ctx->pending, msg, sizeof(*msg));
	ctx->pending_len = sizeof(*msg);
	return (send_discovery(ctx));
}

int
transport_client_dispatch(struct ntp_peer *p, u_int8_t settime,
    u_int8_t automatic)
{
	struct transport_ctx *ctx = p->transport_ctx;

	if (ctx == NULL) {
		errno = ENXIO;
		return (-1);
	}
	return (dispatch_epoll(ctx, conf, settime, automatic));
}

void
transport_client_reset(struct ntp_peer *p)
{
	struct transport_ctx *ctx = p->transport_ctx;

	if (ctx == NULL)
		return;
	if (ctx->transport == NTP_TRANSPORT_RAW_UDP)
		return;
	if (ctx->remote_ah != NULL) {
		ibv_destroy_ah(ctx->remote_ah);
		ctx->remote_ah = NULL;
	}
	ctx->endpoint_ready = 0;
	ctx->pending_len = 0;
}

int
transport_server_dispatch(struct listen_addr *la, struct ntpd_conf *lconf)
{
	struct transport_ctx *ctx = la->transport_ctx;

	if (ctx == NULL) {
		errno = ENXIO;
		return (-1);
	}
	return (dispatch_epoll(ctx, lconf, 0, 0));
}

int
transport_restart(struct ntpd_conf *lconf)
{
	struct listen_addr *la;
	struct ntp_peer *p;
	struct transport_ctx *ctx;

	/* The NTP engine is chrooted after initial setup, so reopening a verbs
	 * device by pathname is deliberately impossible here.  Reset each QP,
	 * replenish its receives, and rebuild raw-packet steering while retaining
	 * the already-open device/PD/MR/CQ resources. */
	TAILQ_FOREACH(la, &lconf->listen_addrs, entry) {
		ctx = la->transport_ctx;
		if (ctx == NULL)
			continue;
		if (recover_qp(ctx, "requested transport restart") == -1) {
			experiment_log_transport(ctx->transport,
			    "qp_recovery_failed", strerror(errno), ctx->cq_errors);
			return (-1);
		}
		la->fd = ctx->epfd;
	}
	TAILQ_FOREACH(p, &lconf->ntp_peers, entry) {
		ctx = p->transport_ctx;
		if (ctx == NULL)
			continue;
		if (recover_qp(ctx, "requested transport restart") == -1) {
			experiment_log_transport(ctx->transport,
			    "qp_recovery_failed", strerror(errno), ctx->cq_errors);
			return (-1);
		}
		if (ctx->transport == NTP_TRANSPORT_RDMA_UD) {
			ctx->endpoint_ready = 0;
			ctx->pending_len = 0;
		}
		p->query.fd = ctx->epfd;
	}
	return (0);
}

void
transport_close(struct ntpd_conf *lconf)
{
	struct listen_addr *la;
	struct ntp_peer *p;

	TAILQ_FOREACH(la, &lconf->listen_addrs, entry) {
		if (la->transport_ctx == NULL)
			continue;
		destroy_verbs_context(la->transport_ctx);
		la->transport_ctx = NULL;
		la->fd = -1;
	}
	TAILQ_FOREACH(p, &lconf->ntp_peers, entry) {
		if (p->transport_ctx == NULL)
			continue;
		destroy_verbs_context(p->transport_ctx);
		p->transport_ctx = NULL;
		p->query.fd = -1;
	}
}

#endif /* HAVE_RDMA */

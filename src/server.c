/*	$OpenBSD: server.c,v 1.44 2016/09/03 11:52:06 reyk Exp $ */

/*
 * Copyright (c) 2003, 2004 Henning Brauer <henning@openbsd.org>
 * Copyright (c) 2004 Alexander Guy <alexander@openbsd.org>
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
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <net/if.h>
#include <errno.h>
#include <ifaddrs.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "ntpd.h"

int
setup_listeners(struct servent *se, struct ntpd_conf *lconf, u_int *cnt)
{
	struct listen_addr	*la, *nla, *lap;
	struct ifaddrs		*ifa, *ifap;
	struct sockaddr		*sa;
#ifdef SO_RTABLE
	struct if_data		*ifd;
#endif
	u_int8_t		*a6;
	size_t			 sa6len = sizeof(struct in6_addr);
	u_int			 new_cnt = 0;
	int			 tos = IPTOS_LOWDELAY;
#ifdef IPV6_V6ONLY
	int			 on = 1;
#endif
#ifdef SO_RTABLE
	int			 rdomain = 0;
#endif

	TAILQ_FOREACH(lap, &lconf->listen_addrs, entry) {
		switch (lap->sa.ss_family) {
		case AF_UNSPEC:
			if (getifaddrs(&ifa) == -1)
				fatal("getifaddrs");

			for (ifap = ifa; ifap != NULL; ifap = ifap->ifa_next) {
				sa = ifap->ifa_addr;
				if (sa == NULL || SA_LEN(sa) == 0)
					continue;
#ifdef SO_RTABLE
				if (sa->sa_family == AF_LINK) {
					ifd = ifap->ifa_data;
					rdomain = ifd->ifi_rdomain;
				}
#endif
				if (sa->sa_family != AF_INET &&
				    sa->sa_family != AF_INET6)
					continue;
#ifdef SO_RTABLE
				if (lap->rtable != -1 && rdomain != lap->rtable)
					continue;
#endif

				if (sa->sa_family == AF_INET &&
				    ((struct sockaddr_in *)sa)->sin_addr.s_addr ==
				    INADDR_ANY)
					continue;

				if (sa->sa_family == AF_INET6) {
					a6 = ((struct sockaddr_in6 *)sa)->
					    sin6_addr.s6_addr;
					if (memcmp(a6, &in6addr_any, sa6len) == 0)
						continue;
				}

				if ((la = calloc(1, sizeof(struct listen_addr))) ==
				    NULL)
					fatal("setup_listeners calloc");

				memcpy(&la->sa, sa, SA_LEN(sa));
#ifdef SO_RTABLE
				la->rtable = rdomain;
#endif

				TAILQ_INSERT_TAIL(&lconf->listen_addrs, la, entry);
			}

			freeifaddrs(ifa);
		default:
			continue;
		}
	}


	for (la = TAILQ_FIRST(&lconf->listen_addrs); la; ) {
		switch (la->sa.ss_family) {
		case AF_INET:
			if (((struct sockaddr_in *)&la->sa)->sin_port == 0)
				((struct sockaddr_in *)&la->sa)->sin_port =
				    se->s_port;
			break;
		case AF_INET6:
			if (((struct sockaddr_in6 *)&la->sa)->sin6_port == 0)
				((struct sockaddr_in6 *)&la->sa)->sin6_port =
				    se->s_port;
			break;
		case AF_UNSPEC:
			nla = TAILQ_NEXT(la, entry);
			TAILQ_REMOVE(&lconf->listen_addrs, la, entry);
			free(la);
			la = nla;
			continue;
		default:
			fatalx("king bula sez: af borked");
		}

		log_info("listening on %s %s",
		    log_sockaddr((struct sockaddr *)&la->sa),
		    print_rtable(la->rtable));

		if (la->transport != NTP_TRANSPORT_UDP) {
			if (la->fd == -1)
				fatalx("transport listener was not initialized");
			new_cnt++;
			la = TAILQ_NEXT(la, entry);
			continue;
		}

		if ((la->fd = socket(la->sa.ss_family, SOCK_DGRAM, 0)) == -1)
			fatal("socket");

		if (la->sa.ss_family == AF_INET && setsockopt(la->fd,
		    IPPROTO_IP, IP_TOS, &tos, sizeof(tos)) == -1)
			log_warn("setsockopt IPTOS_LOWDELAY");

#ifdef IPV6_V6ONLY
		if (la->sa.ss_family == AF_INET6 && setsockopt(la->fd,
		    IPPROTO_IPV6, IPV6_V6ONLY, &on, sizeof(on)) == -1)
			log_warn("setsockopt IPV6_V6ONLY");
#endif

#ifdef SO_RTABLE
		if (la->rtable != -1 &&
		    setsockopt(la->fd, SOL_SOCKET, SO_RTABLE, &la->rtable,
		    sizeof(la->rtable)) == -1)
			fatal("setup_listeners setsockopt SO_RTABLE");
#endif

		if (bind(la->fd, (struct sockaddr *)&la->sa,
		    SA_LEN((struct sockaddr *)&la->sa)) == -1) {
			log_warn("bind on %s failed, skipping",
			    log_sockaddr((struct sockaddr *)&la->sa));
			close(la->fd);
			nla = TAILQ_NEXT(la, entry);
			TAILQ_REMOVE(&lconf->listen_addrs, la, entry);
			free(la);
			la = nla;
			continue;
		}
		new_cnt++;
		la = TAILQ_NEXT(la, entry);
	}

	*cnt = new_cnt;

	return (0);
}

int
server_dispatch(struct listen_addr *la, struct ntpd_conf *lconf)
{
	ssize_t			 size;
	struct sockaddr_storage	 fsa;
	socklen_t		 fsa_len;
	struct ntp_msg		 reply;
	struct ntp_timestamp	 receive;
	struct ntp_server_exchange exchange;
	char			 buf[NTP_MSGSIZE];

	if (la->transport != NTP_TRANSPORT_UDP)
		return (transport_server_dispatch(la, lconf));

	fsa_len = sizeof(fsa);
	if ((size = recvfrom(la->fd, &buf, sizeof(buf), 0,
	    (struct sockaddr *)&fsa, &fsa_len)) == -1) {
		log_warn("recvfrom");
		experiment_log_transport(la->transport, "socket_error",
		    "server recvfrom", errno);
		return (0);
	}

	experiment_timestamp(&receive, 1);
	if (server_prepare_reply((struct sockaddr *)&fsa, buf, size, &receive,
	    lconf, &reply, &exchange) != 1)
		return (0);
	if (server_submit_reply(la->transport, &reply, &exchange))
		return (0);

	if (ntp_sendmsg(la->fd, (struct sockaddr *)&fsa, &reply) == -1)
		experiment_log_transport(la->transport, "socket_error",
		    "server sendto", errno);
	server_reply_submitted(&reply, &exchange);
	return (0);
}

int
server_prepare_reply(struct sockaddr *sa, const void *buf, ssize_t size,
    const struct ntp_timestamp *receive, struct ntpd_conf *lconf,
    struct ntp_msg *reply, struct ntp_server_exchange *exchange)
{
	struct ntp_msg	query;

	if (ntp_getmsg(sa, (char *)buf, size, &query) == -1)
		return (0);
	experiment_server_begin(exchange, &query, receive);

	memset(reply, 0, sizeof(*reply));
	if (lconf->status.synced)
		reply->status = lconf->status.leap;
	else
		reply->status = LI_ALARM;
	reply->status |= (query.status & VERSIONMASK);
	if ((query.status & MODEMASK) == MODE_CLIENT)
		reply->status |= MODE_SERVER;
	else if ((query.status & MODEMASK) == MODE_SYM_ACT)
		reply->status |= MODE_SYM_PAS;
	else /* ignore packets of different type (e.g. bcast) */
		return (0);

	reply->stratum = lconf->status.stratum;
	reply->ppoll = query.ppoll;
	reply->precision = lconf->status.precision;
	reply->rectime = d_to_lfp(receive->ntp);
	reply->reftime = d_to_lfp(lconf->status.reftime);
	reply->orgtime = query.xmttime;
	reply->rootdelay = d_to_sfp(lconf->status.rootdelay);
	reply->refid = lconf->status.refid;

	return (1);
}

int
server_submit_reply(enum ntp_transport transport, struct ntp_msg *reply,
    struct ntp_server_exchange *exchange)
{
	/* Perform experiment controls before taking T3.  For non-dropped
	 * packets, only encoding the timestamp remains before send/ibv_post_send.
	 */
	if (experiment_drop_packet(transport, "server_tx",
	    exchange->sequence)) {
		experiment_timestamp(&exchange->transmit, 1);
		reply->xmttime = d_to_lfp(exchange->transmit.ntp);
		experiment_server_submit(exchange, reply, &exchange->transmit);
		return (1);
	}
	experiment_timestamp(&exchange->transmit, 1);
	reply->xmttime = d_to_lfp(exchange->transmit.ntp);
	return (0);
}

void
server_reply_submitted(const struct ntp_msg *reply,
    struct ntp_server_exchange *exchange)
{
	experiment_server_submit(exchange, reply, &exchange->transmit);
}

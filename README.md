This is the portable version of OpenBSD's native Network Time Protocol daemon,
OpenNTPD http://www.openntpd.org/

[![Linux](https://github.com/openntpd-portable/openntpd-portable/actions/workflows/linux.yml/badge.svg)](https://github.com/openntpd-portable/openntpd-portable/actions/workflows/linux.yml)
[![macOS](https://github.com/openntpd-portable/openntpd-portable/actions/workflows/macos.yml/badge.svg)](https://github.com/openntpd-portable/openntpd-portable/actions/workflows/macos.yml)
[![FreeBSD](https://github.com/openntpd-portable/openntpd-portable/actions/workflows/freebsd.yml/badge.svg)](https://github.com/openntpd-portable/openntpd-portable/actions/workflows/freebsd.yml)
[![Solaris](https://github.com/openntpd-portable/openntpd-portable/actions/workflows/solaris.yml/badge.svg)](https://github.com/openntpd-portable/openntpd-portable/actions/workflows/solaris.yml)

## Platform Requirements

 - adjtime(2) and settimeofday(2) syscalls or equivalent.
 - adjfreq(2) or an equivalent compatibility function for best results
 - daemon(3), setresgid(2), setresuid(2) or equivalent
 - a working arc4random(2) implementation (this project shares the same
   arc4random compatibility code from LibreSSL)
 - libtls from LibreSSL 3.4+ (or compatible libretls) is required for
   HTTPS time constraint validation.
 - On Linux, libibverbs and an epoll-capable libc are required for the optional
   remote direct memory access (RDMA) `rdma_ud` and `raw_udp` transports. They
   are detected automatically; use
   `--disable-rdma` to build without them or `--enable-rdma` to require them.

## Userspace transports

This fork explores improving OpenNTPD synchronization accuracy and stability
in datacenters where userspace networking and InfiniBand are available. It
moves packet I/O below the kernel socket data path while keeping the NTP
packet format, filtering, peer selection, and clock-discipline logic shared.

The normal kernel UDP socket transport remains the default. Linux builds with
libibverbs can select two additional transports per listener or server:

 - `rdma_ud` carries NTP payloads as native InfiniBand unreliable datagrams
   (UD). A small UDP exchange over IP over InfiniBand (IPoIB) discovers the
   server's dynamic queue-pair (QP) number.
 - `raw_udp` uses an Ethernet raw-packet verbs QP and hardware flow steering.
   OpenNTPD creates and parses the Ethernet, IPv4, and UDP headers in userspace.

For example, an RDMA UD server can listen with:

```
listen on 10.88.88.2 transport rdma_ud device ibp65s0
```

and a client can use it with:

```
query from 10.88.88.4
server 10.88.88.2 transport rdma_ud device ibp65s0
```

A raw UDP client additionally needs the peer's Ethernet address:

```
query from 10.100.0.1
server 10.100.0.2 transport raw_udp device rocep68s0 \
    lladdr 0c:42:a1:22:e4:b6
```

See `ntpd.conf(5)` for the complete syntax and privilege/security notes.

## Four-transport experiment

`run_experiment.py` and `experiment.toml` provide the reproducible two-host
comparison of kernel UDP over 10/100 GbE, raw userspace UDP over ConnectX-5,
and native InfiniBand UD. The runner validates the configured topology, builds
the daemon, records full per-exchange traces, executes the randomized test
matrix, restores both hosts, and generates compressed raw data, summaries,
SVG plots, and a report. See `experiment/README.md` for operation and safety
details. The scholarly transport-patch site and its compact validation bundle
are in `html/`; see `html/README.md` for the directory layout.

## Supported Operating Systems

OpenNTPD may work on other operating systems, newer and older, but the above
ones are tested most recently by the developer. At the time of writing,
OpenNTPD portable is known to build and work on:

 - OpenBSD (current)
 - Linux (Debian 12+, Ubuntu 22.04+)
 - FreeBSD (14.4, 15.0)
 - macOS (14+)
 - Solaris 11

Reports (success or otherwise) are welcome. You may report bugs or submit pull
requests at the GitHub project: https://github.com/openntpd-portable

// +build ignore

#include <linux/bpf.h>
#include <linux/if_ethernet.h>
#include <linux/ip.h>
#include <linux/in.h>
#include <linux/tcp.h>
#include <linux/udp.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_endian.h>

/*
 * ClickGuard XDP (eXpress Data Path) Edge Ingestion Rate-Limiter
 *
 * Runs inside the Linux kernel network driver RX ring BEFORE sk_buff memory allocation.
 * Volumetric DDoS floods and abusive high-frequency bot scanners are dropped at wire speed (10M+ pps)
 * without touching userspace Go goroutines or memory buffers.
 */

#define RATE_LIMIT_PORT 8080
#define MAX_TRACKED_IPS 65536
#define NANO_PER_SEC 1000000000ULL

// Token bucket rate-limiter bucket per source IP
struct rate_limit_bucket {
    __u64 last_seen_ns;
    __u32 tokens;
    __u32 drop_count;
};

// Global statistics indexes
enum stat_counter {
    STAT_RX_PACKETS = 0,
    STAT_PASS_PACKETS = 1,
    STAT_DROP_PACKETS = 2,
    STAT_NON_IP = 3,
};

// Map 1: LRU Hash table storing per-IP token bucket state
struct {
    __uint(type, BPF_MAP_TYPE_LRU_HASH);
    __uint(max_entries, MAX_TRACKED_IPS);
    __type(key, __u32);                     // IPv4 address (big-endian)
    __type(value, struct rate_limit_bucket);
} rate_limit_map SEC(".maps");

// Map 2: Atomic global packet counters for observability
struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 8);
    __type(key, __u32);
    __type(value, __u64);
} stats_map SEC(".maps");

// Helper to increment global statistics
static __always_inline void inc_stat(__u32 key) {
    __u64 *val = bpf_map_lookup_elem(&stats_map, &key);
    if (val) {
        __sync_fetch_and_add(val, 1);
    }
}

SEC("xdp")
int xdp_edge_filter(struct xdp_md *ctx) {
    void *data_end = (void *)(long)ctx->data_end;
    void *data = (void *)(long)ctx->data;

    inc_stat(STAT_RX_PACKETS);

    // 1. Parse Ethernet Header
    struct ethhdr *eth = data;
    if ((void *)(eth + 1) > data_end) {
        return XDP_PASS;
    }

    if (eth->h_proto != bpf_htons(ETH_P_IP)) {
        inc_stat(STAT_NON_IP);
        return XDP_PASS;
    }

    // 2. Parse IPv4 Header
    struct iphdr *ip = (void *)(eth + 1);
    if ((void *)(ip + 1) > data_end) {
        return XDP_PASS;
    }

    // Only inspect TCP or UDP traffic aimed at ingress
    if (ip->protocol != IPPROTO_TCP && ip->protocol != IPPROTO_UDP) {
        inc_stat(STAT_PASS_PACKETS);
        return XDP_PASS;
    }

    __u16 dest_port = 0;
    if (ip->protocol == IPPROTO_TCP) {
        struct tcphdr *tcp = (void *)((void *)ip + (ip->ihl * 4));
        if ((void *)(tcp + 1) > data_end) {
            return XDP_PASS;
        }
        dest_port = bpf_ntohs(tcp->dest);
    } else if (ip->protocol == IPPROTO_UDP) {
        struct udphdr *udp = (void *)((void *)ip + (ip->ihl * 4));
        if ((void *)(udp + 1) > data_end) {
            return XDP_PASS;
        }
        dest_port = bpf_ntohs(udp->dest);
    }

    // Only apply XDP filtering to the ClickGuard HTTP ingestion port (8080)
    if (dest_port != RATE_LIMIT_PORT) {
        inc_stat(STAT_PASS_PACKETS);
        return XDP_PASS;
    }

    // 3. Token Bucket Rate Limiting per source IP
    __u32 src_ip = ip->saddr;
    __u64 now = bpf_ktime_get_ns();

    // Default configuration: 10,000 packets per second capacity, replenish 10k/sec
    const __u32 burst_capacity = 10000;
    const __u64 replenish_interval_ns = 100000; // 1 token every 100 microseconds (10,000 tokens/sec)

    struct rate_limit_bucket *bucket = bpf_map_lookup_elem(&rate_limit_map, &src_ip);
    if (!bucket) {
        // Initialize new IP entry with burst capacity
        struct rate_limit_bucket new_bucket = {
            .last_seen_ns = now,
            .tokens = burst_capacity - 1,
            .drop_count = 0,
        };
        bpf_map_update_elem(&rate_limit_map, &src_ip, &new_bucket, BPF_ANY);
        inc_stat(STAT_PASS_PACKETS);
        return XDP_PASS;
    }

    // Calculate replenished tokens since last seen
    __u64 elapsed = now - bucket->last_seen_ns;
    if (elapsed > 0) {
        __u32 added = (__u32)(elapsed / replenish_interval_ns);
        if (added > 0) {
            bucket->tokens += added;
            if (bucket->tokens > burst_capacity) {
                bucket->tokens = burst_capacity;
            }
            bucket->last_seen_ns = now;
        }
    }

    // Check token availability
    if (bucket->tokens > 0) {
        bucket->tokens--;
        inc_stat(STAT_PASS_PACKETS);
        return XDP_PASS;
    }

    // Rate limit violated -> DROP packet immediately at kernel ingress!
    bucket->drop_count++;
    inc_stat(STAT_DROP_PACKETS);
    return XDP_DROP;
}

char _license[] SEC("license") = "GPL";

//! Iterative Kademlia Mainline DHT peer crawler (BEP 5).
//!
//! Supplements `librqbit-dht` (which caps traversal depth at 4) with a deeper,
//! distance-sorted iterative `get_peers` + `announce_peer` wave over a single UDP socket.

use std::collections::{HashMap, HashSet, VecDeque};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::{Duration, Instant};

use librqbit_bencode::BencodeValue;
use librqbit_buffers::ByteBuf;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::link::InfoHash;

const ALPHA: usize = 6;
const QUERY_TIMEOUT: Duration = Duration::from_millis(1400);
const MAX_QUERIES: usize = 48;
const WAVE_TIMEOUT: Duration = Duration::from_secs(10);
const PACKET_PACING: Duration = Duration::from_millis(20);
const CONVERGE_K: usize = 12;
const ANNOUNCE_TOP_K: usize = 4;
const INITIAL_BOOTSTRAP_SEEDS_WITH_RT: usize = 2;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CrawlStats {
    pub queried: usize,
    pub responded: usize,
    pub peers_found: usize,
}

/// Computes the 160-bit Kademlia XOR distance between two node/info-hash IDs.
pub fn xor_distance(a: &[u8; 20], b: &[u8; 20]) -> [u8; 20] {
    let mut out = [0u8; 20];
    for i in 0..20 {
        out[i] = a[i] ^ b[i];
    }
    out
}

/// Parses BEP 5 compact IPv4 node entries (26 bytes each: 20B node ID + 4B IP + 2B port).
pub fn parse_compact_nodes_v4(data: &[u8]) -> Vec<([u8; 20], SocketAddr)> {
    let mut out = Vec::with_capacity(data.len() / 26);
    for chunk in data.chunks_exact(26) {
        let mut id = [0u8; 20];
        id.copy_from_slice(&chunk[0..20]);
        let ip = Ipv4Addr::new(chunk[20], chunk[21], chunk[22], chunk[23]);
        let port = u16::from_be_bytes([chunk[24], chunk[25]]);
        if port == 0 || ip.is_unspecified() {
            continue;
        }
        out.push((id, SocketAddr::V4(SocketAddrV4::new(ip, port))));
    }
    out
}

/// Parses BEP 5 compact IPv4 peer entries (6 bytes each: 4B IP + 2B port).
pub fn parse_compact_peers_v4(data: &[u8]) -> Vec<SocketAddr> {
    let mut out = Vec::with_capacity(data.len() / 6);
    for chunk in data.chunks_exact(6) {
        let ip = Ipv4Addr::new(chunk[0], chunk[1], chunk[2], chunk[3]);
        let port = u16::from_be_bytes([chunk[4], chunk[5]]);
        if port == 0 || ip.is_unspecified() {
            continue;
        }
        out.push(SocketAddr::V4(SocketAddrV4::new(ip, port)));
    }
    out
}

/// Encodes a BEP 5 `get_peers` query dictionary with sorted bencode keys.
pub fn build_get_peers_query(tid: u16, our_id: &[u8; 20], info_hash: &[u8; 20]) -> Vec<u8> {
    let tid_b = tid.to_be_bytes();
    let mut out = Vec::with_capacity(96);
    out.extend_from_slice(b"d1:ad2:id20:");
    out.extend_from_slice(our_id);
    out.extend_from_slice(b"9:info_hash20:");
    out.extend_from_slice(info_hash);
    out.extend_from_slice(b"e1:q9:get_peers1:t2:");
    out.extend_from_slice(&tid_b);
    out.extend_from_slice(b"1:y1:qe");
    out
}

/// Encodes a BEP 5 `announce_peer` query dictionary with sorted bencode keys.
pub fn build_announce_peer_query(
    tid: u16,
    our_id: &[u8; 20],
    info_hash: &[u8; 20],
    port: u16,
    token: &[u8],
) -> Vec<u8> {
    let tid_b = tid.to_be_bytes();
    let mut out = Vec::with_capacity(128 + token.len());
    out.extend_from_slice(b"d1:ad2:id20:");
    out.extend_from_slice(our_id);
    out.extend_from_slice(b"12:implied_porti0e9:info_hash20:");
    out.extend_from_slice(info_hash);
    out.extend_from_slice(format!("4:porti{port}e5:token{}:", token.len()).as_bytes());
    out.extend_from_slice(token);
    out.extend_from_slice(b"e1:q13:announce_peer1:t2:");
    out.extend_from_slice(&tid_b);
    out.extend_from_slice(b"1:y1:qe");
    out
}

/// Runs a single iterative Mainline DHT `get_peers` (+ optional `announce_peer`) wave.
pub async fn crawl_peers_wave(
    our_id: [u8; 20],
    info_hash: InfoHash,
    seed_addrs: Vec<SocketAddr>,
    announce_port: Option<u16>,
    peer_tx: &mpsc::UnboundedSender<SocketAddr>,
    cancel: &CancellationToken,
) -> CrawlStats {
    crawl_peers_wave_seeded(
        our_id,
        info_hash,
        seed_addrs,
        Vec::new(),
        announce_port,
        peer_tx,
        cancel,
    )
    .await
}

/// Runs a single iterative Mainline DHT wave seeded with both bootstrap addresses (unknown ID)
/// and warm routing-table nodes `(node_id, addr)` pre-sorted into `candidates` by XOR distance.
pub async fn crawl_peers_wave_seeded(
    our_id: [u8; 20],
    info_hash: InfoHash,
    bootstrap_addrs: Vec<SocketAddr>,
    rt_nodes: Vec<([u8; 20], SocketAddr)>,
    announce_port: Option<u16>,
    peer_tx: &mpsc::UnboundedSender<SocketAddr>,
    cancel: &CancellationToken,
) -> CrawlStats {
    let mut stats = CrawlStats::default();
    let Ok(sock) = UdpSocket::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)).await
    else {
        return stats;
    };

    let mut candidates: HashMap<SocketAddr, [u8; 20]> = HashMap::new();
    for (nid, addr) in rt_nodes {
        if addr.is_ipv4() && addr.port() > 0 {
            candidates
                .entry(addr)
                .or_insert_with(|| xor_distance(&nid, &info_hash.0));
        }
    }

    let valid_bootstraps: Vec<SocketAddr> = bootstrap_addrs
        .into_iter()
        .filter(|a| a.is_ipv4() && a.port() > 0)
        .collect();
    let initial_seed_cap = if candidates.is_empty() {
        valid_bootstraps.len()
    } else {
        INITIAL_BOOTSTRAP_SEEDS_WITH_RT.min(valid_bootstraps.len())
    };
    let mut seed_queue: VecDeque<SocketAddr> = valid_bootstraps[..initial_seed_cap]
        .iter()
        .copied()
        .collect();
    let mut fallback_seeds: VecDeque<SocketAddr> = valid_bootstraps[initial_seed_cap..]
        .iter()
        .copied()
        .collect();
    let mut queried: HashSet<SocketAddr> = HashSet::new();
    let mut inflight: HashMap<u16, (SocketAddr, Instant)> = HashMap::new();
    let mut responded_dists: Vec<[u8; 20]> = Vec::new();
    let mut responded_tokens: Vec<([u8; 20], SocketAddr, Vec<u8>)> = Vec::new();
    let mut emitted_peers: HashSet<SocketAddr> = HashSet::new();
    let mut next_tid: u16 = rand::random();

    let deadline = tokio::time::Instant::now() + WAVE_TIMEOUT;
    let mut recv_buf = [0u8; 4096];
    let mut sweep_tick = tokio::time::interval(Duration::from_millis(200));
    sweep_tick.tick().await;

    loop {
        if cancel.is_cancelled() || tokio::time::Instant::now() >= deadline {
            break;
        }

        // Expire timed-out in-flight queries.
        let now = Instant::now();
        inflight.retain(|_, (_, sent_at)| now.duration_since(*sent_at) < QUERY_TIMEOUT);

        // Compute convergence cutoff once >= CONVERGE_K nodes responded.
        let kth_dist: Option<[u8; 20]> = if responded_dists.len() >= CONVERGE_K {
            responded_dists.sort_unstable();
            Some(responded_dists[CONVERGE_K - 1])
        } else {
            None
        };

        // Fill up to ALPHA concurrent queries.
        while inflight.len() < ALPHA && queried.len() < MAX_QUERIES {
            let next_addr = pop_next_candidate(
                &mut seed_queue,
                &mut candidates,
                &mut fallback_seeds,
                &queried,
                kth_dist.as_ref(),
            );
            let Some(addr) = next_addr else {
                break;
            };
            queried.insert(addr);
            let tid = loop {
                let candidate = next_tid;
                next_tid = next_tid.wrapping_add(1);
                if !inflight.contains_key(&candidate) {
                    break candidate;
                }
            };
            let pkt = build_get_peers_query(tid, &our_id, &info_hash.0);
            if sock.send_to(&pkt, addr).await.is_ok() {
                stats.queried += 1;
                inflight.insert(tid, (addr, Instant::now()));
                if !addr.ip().is_loopback() {
                    tokio::select! {
                        _ = cancel.cancelled() => return stats,
                        _ = tokio::time::sleep(PACKET_PACING) => {}
                    }
                }
            }
        }

        if inflight.is_empty() {
            let has_more = (queried.len() < MAX_QUERIES)
                && has_unqueried_closer(
                    &seed_queue,
                    &candidates,
                    &fallback_seeds,
                    &queried,
                    kth_dist.as_ref(),
                );
            if !has_more {
                break;
            }
        }

        tokio::select! {
            _ = cancel.cancelled() => return stats,
            _ = tokio::time::sleep_until(deadline) => break,
            _ = sweep_tick.tick() => continue,
            res = sock.recv_from(&mut recv_buf) => {
                let Ok((n, from)) = res else { continue };
                let Some(parsed) = parse_dht_response(&recv_buf[..n]) else { continue };
                let Some((expected_addr, _)) = inflight.remove(&parsed.tid) else { continue };
                stats.responded += 1;

                let node_addr = SocketAddr::new(from.ip(), expected_addr.port());
                let dist = parsed
                    .node_id
                    .map(|id| xor_distance(&id, &info_hash.0))
                    .unwrap_or([0xFF; 20]);
                responded_dists.push(dist);
                if let Some(tok) = parsed.token
                    && !tok.is_empty()
                {
                    responded_tokens.push((dist, node_addr, tok));
                }

                for peer in parsed.peers {
                    if emitted_peers.insert(peer) {
                        stats.peers_found += 1;
                        let _ = peer_tx.send(peer);
                    }
                }
                for (nid, naddr) in parsed.nodes {
                    if queried.contains(&naddr) {
                        continue;
                    }
                    let ndist = xor_distance(&nid, &info_hash.0);
                    candidates.entry(naddr).or_insert(ndist);
                }
            }
        }
    }

    // Best-effort BEP 5 announce_peer to the closest nodes that returned a token.
    if let Some(port) = announce_port
        && port > 0
        && !responded_tokens.is_empty()
        && !cancel.is_cancelled()
    {
        responded_tokens.sort_by_key(|(d, _, _)| *d);
        let mut announced: HashSet<SocketAddr> = HashSet::new();
        for (_, addr, tok) in responded_tokens {
            if announced.len() >= ANNOUNCE_TOP_K {
                break;
            }
            if !announced.insert(addr) {
                continue;
            }
            let tid = next_tid;
            next_tid = next_tid.wrapping_add(1);
            let pkt = build_announce_peer_query(tid, &our_id, &info_hash.0, port, &tok);
            let _ = sock.send_to(&pkt, addr).await;
        }
    }

    stats
}

fn pop_next_candidate(
    seed_queue: &mut VecDeque<SocketAddr>,
    candidates: &mut HashMap<SocketAddr, [u8; 20]>,
    fallback_seeds: &mut VecDeque<SocketAddr>,
    queried: &HashSet<SocketAddr>,
    kth_dist: Option<&[u8; 20]>,
) -> Option<SocketAddr> {
    while let Some(seed) = seed_queue.pop_front() {
        if !queried.contains(&seed) {
            return Some(seed);
        }
    }
    if let Some(best) = candidates
        .iter()
        .filter(|(addr, dist)| {
            !queried.contains(*addr) && kth_dist.is_none_or(|k| *dist < k)
        })
        .min_by_key(|(_, dist)| *dist)
        .map(|(addr, _)| *addr)
    {
        candidates.remove(&best);
        return Some(best);
    }
    if kth_dist.is_none() {
        while let Some(seed) = fallback_seeds.pop_front() {
            if !queried.contains(&seed) {
                return Some(seed);
            }
        }
    }
    None
}

fn has_unqueried_closer(
    seed_queue: &VecDeque<SocketAddr>,
    candidates: &HashMap<SocketAddr, [u8; 20]>,
    fallback_seeds: &VecDeque<SocketAddr>,
    queried: &HashSet<SocketAddr>,
    kth_dist: Option<&[u8; 20]>,
) -> bool {
    if seed_queue.iter().any(|s| !queried.contains(s)) {
        return true;
    }
    if candidates
        .iter()
        .any(|(addr, dist)| !queried.contains(addr) && kth_dist.is_none_or(|k| *dist < *k))
    {
        return true;
    }
    kth_dist.is_none() && fallback_seeds.iter().any(|s| !queried.contains(s))
}

struct ParsedDhtResponse {
    tid: u16,
    node_id: Option<[u8; 20]>,
    token: Option<Vec<u8>>,
    peers: Vec<SocketAddr>,
    nodes: Vec<([u8; 20], SocketAddr)>,
}

fn parse_dht_response(data: &[u8]) -> Option<ParsedDhtResponse> {
    let val: BencodeValue<ByteBuf<'_>> = librqbit_bencode::from_bytes(data).ok()?;
    let BencodeValue::Dict(dict) = val else {
        return None;
    };
    let tid = match dict.get(&ByteBuf(b"t")) {
        Some(BencodeValue::Bytes(t)) if t.0.len() == 2 => u16::from_be_bytes([t.0[0], t.0[1]]),
        _ => return None,
    };
    let Some(BencodeValue::Dict(r)) = dict.get(&ByteBuf(b"r")) else {
        return None;
    };
    let node_id = match r.get(&ByteBuf(b"id")) {
        Some(BencodeValue::Bytes(b)) if b.0.len() == 20 => {
            let mut arr = [0u8; 20];
            arr.copy_from_slice(b.0);
            Some(arr)
        }
        _ => None,
    };
    let token = match r.get(&ByteBuf(b"token")) {
        Some(BencodeValue::Bytes(b)) => Some(b.0.to_vec()),
        _ => None,
    };
    let mut peers = Vec::new();
    if let Some(BencodeValue::List(list)) = r.get(&ByteBuf(b"values")) {
        for item in list {
            if let BencodeValue::Bytes(raw) = item
                && raw.0.len() == 6
            {
                peers.extend(parse_compact_peers_v4(raw.0));
            }
        }
    }
    let nodes = match r.get(&ByteBuf(b"nodes")) {
        Some(BencodeValue::Bytes(raw)) => parse_compact_nodes_v4(raw.0),
        _ => Vec::new(),
    };
    Some(ParsedDhtResponse {
        tid,
        node_id,
        token,
        peers,
        nodes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[tokio::test]
    async fn dht_crawler_traverses_beyond_depth_4_and_finds_peers() {
        let ih = InfoHash([0xAA; 20]);
        let target_peer: SocketAddr = "127.0.0.1:45678".parse().unwrap();
        let announced = Arc::new(AtomicBool::new(false));
        let announced_bg = Arc::clone(&announced);

        // Build 6 UDP DHT hops: 0 -> 1 -> 2 -> 3 -> 4 -> 5 -> target_peer (depth 5 > librqbit max_depth 4).
        let mut sockets = Vec::new();
        let mut addrs = Vec::new();
        let mut node_ids = Vec::new();
        for i in 0..6u8 {
            let s = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            addrs.push(s.local_addr().unwrap());
            let mut id = ih.0;
            // Progressively closer XOR distance to `ih` at each hop.
            id[19] ^= 1u8 << (6 - i);
            node_ids.push(id);
            sockets.push(s);
        }

        let cancel = CancellationToken::new();
        for i in 0..6usize {
            let sock = sockets.remove(0);
            let my_id = node_ids[i];
            let next_entry = if i < 5 {
                Some((node_ids[i + 1], addrs[i + 1]))
            } else {
                None
            };
            let c = cancel.clone();
            let ann = Arc::clone(&announced_bg);
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                loop {
                    tokio::select! {
                        _ = c.cancelled() => return,
                        res = sock.recv_from(&mut buf) => {
                            let Ok((n, from)) = res else { return };
                            let Ok(val) = librqbit_bencode::from_bytes::<BencodeValue<ByteBuf<'_>>>(&buf[..n]) else {
                                continue;
                            };
                            let BencodeValue::Dict(dict) = val else { continue };
                            let Some(BencodeValue::Bytes(tid)) = dict.get(&ByteBuf(b"t")) else { continue };
                            let Some(BencodeValue::Bytes(q)) = dict.get(&ByteBuf(b"q")) else { continue };
                            if q.0 == b"announce_peer" {
                                ann.store(true, Ordering::SeqCst);
                                continue;
                            }
                            if q.0 != b"get_peers" {
                                continue;
                            }
                            let mut resp = Vec::new();
                            resp.extend_from_slice(b"d1:rd2:id20:");
                            resp.extend_from_slice(&my_id);
                            if let Some((nid, SocketAddr::V4(v4))) = next_entry {
                                resp.extend_from_slice(b"5:nodes26:");
                                resp.extend_from_slice(&nid);
                                resp.extend_from_slice(&v4.ip().octets());
                                resp.extend_from_slice(&v4.port().to_be_bytes());
                            } else {
                                let SocketAddr::V4(pv4) = target_peer else { unreachable!() };
                                resp.extend_from_slice(b"5:token4:tok56:valuesl6:");
                                resp.extend_from_slice(&pv4.ip().octets());
                                resp.extend_from_slice(&pv4.port().to_be_bytes());
                                resp.push(b'e');
                            }
                            resp.extend_from_slice(b"e1:t");
                            resp.extend_from_slice(format!("{}:", tid.0.len()).as_bytes());
                            resp.extend_from_slice(tid.0);
                            resp.extend_from_slice(b"1:y1:re");
                            let _ = sock.send_to(&resp, from).await;
                        }
                    }
                }
            });
        }

        let (peer_tx, mut peer_rx) = mpsc::unbounded_channel();
        let stats = crawl_peers_wave(
            [0x11; 20],
            ih,
            vec![addrs[0]],
            Some(2022),
            &peer_tx,
            &cancel,
        )
        .await;
        for _ in 0..50 {
            if announced.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        cancel.cancel();

        assert_eq!(stats.queried, 6);
        assert_eq!(stats.responded, 6);
        assert_eq!(stats.peers_found, 1);
        assert_eq!(peer_rx.try_recv().unwrap(), target_peer);
        assert!(announced.load(Ordering::SeqCst), "expected announce_peer on final hop");
    }

    #[tokio::test]
    async fn seeded_crawler_prefers_closest_rt_nodes_over_extra_bootstraps() {
        let ih = InfoHash([0x55; 20]);
        let target_peer: SocketAddr = "127.0.0.1:41234".parse().unwrap();

        let close_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let close_addr = close_sock.local_addr().unwrap();
        let mut close_id = ih.0;
        close_id[19] ^= 1;

        let cancel = CancellationToken::new();
        let c = cancel.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            loop {
                tokio::select! {
                    _ = c.cancelled() => return,
                    res = close_sock.recv_from(&mut buf) => {
                        let Ok((n, from)) = res else { return };
                        let Ok(val) = librqbit_bencode::from_bytes::<BencodeValue<ByteBuf<'_>>>(&buf[..n]) else {
                            continue;
                        };
                        let BencodeValue::Dict(dict) = val else { continue };
                        let Some(BencodeValue::Bytes(tid)) = dict.get(&ByteBuf(b"t")) else { continue };
                        let Some(BencodeValue::Bytes(q)) = dict.get(&ByteBuf(b"q")) else { continue };
                        if q.0 != b"get_peers" { continue; }
                        let SocketAddr::V4(pv4) = target_peer else { unreachable!() };
                        let mut resp = Vec::new();
                        resp.extend_from_slice(b"d1:rd2:id20:");
                        resp.extend_from_slice(&close_id);
                        resp.extend_from_slice(b"5:token4:tok06:valuesl6:");
                        resp.extend_from_slice(&pv4.ip().octets());
                        resp.extend_from_slice(&pv4.port().to_be_bytes());
                        resp.extend_from_slice(b"ee1:t");
                        resp.extend_from_slice(format!("{}:", tid.0.len()).as_bytes());
                        resp.extend_from_slice(tid.0);
                        resp.extend_from_slice(b"1:y1:re");
                        let _ = close_sock.send_to(&resp, from).await;
                    }
                }
            }
        });

        let (peer_tx, mut peer_rx) = mpsc::unbounded_channel();
        let stats = crawl_peers_wave_seeded(
            [0x22; 20],
            ih,
            Vec::new(),
            vec![(close_id, close_addr)],
            None,
            &peer_tx,
            &cancel,
        )
        .await;
        cancel.cancel();

        assert_eq!(stats.queried, 1);
        assert_eq!(stats.responded, 1);
        assert_eq!(stats.peers_found, 1);
        assert_eq!(peer_rx.try_recv().unwrap(), target_peer);
    }
}

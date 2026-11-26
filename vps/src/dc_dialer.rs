use crate::config::{telegram_dc, AppConfig};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;

const DC_PORTS: &[u16] = &[443, 80, 5222];
const COOLDOWN: Duration = Duration::from_secs(30);
const STAGGER: Duration = Duration::from_millis(250);
const ATTEMPT_TIMEOUT: Duration = Duration::from_millis(2500);

#[derive(Clone, Debug)]
struct Endpoint {
    addr: SocketAddr,
    is_ipv6: bool,
}

fn build_plan(cfg: &AppConfig, dc_id: i16) -> Vec<Endpoint> {
    let Some(dc) = telegram_dc(dc_id) else {
        return Vec::new();
    };
    let now = Instant::now();
    let mut ips: Vec<(IpAddr, bool)> = Vec::new();
    let max_len = dc.ipv4.len().max(dc.ipv6.len());
    for i in 0..max_len {
        if let Some(s) = dc.ipv4.get(i) {
            if let Ok(ip) = s.parse::<IpAddr>() {
                ips.push((ip, false));
            }
        }
        if let Some(s) = dc.ipv6.get(i) {
            if let Ok(ip) = s.parse::<IpAddr>() {
                ips.push((ip, true));
            }
        }
    }

    let mut fresh = Vec::new();
    let mut cooled = Vec::new();
    for (p_idx, &port) in DC_PORTS.iter().enumerate() {
        for i_idx in 0..ips.len() {
            let (ip, is_ipv6) = ips[(i_idx + p_idx) % ips.len()];
            let addr = SocketAddr::new(ip, port);
            let key = addr.to_string();
            let is_cooled = cfg
                .dc_cooldowns
                .get(&key)
                .map(|t| *t > now)
                .unwrap_or(false);
            let ep = Endpoint { addr, is_ipv6 };
            if is_cooled {
                cooled.push(ep);
            } else {
                fresh.push(ep);
            }
        }
    }

    fresh.extend(cooled);
    fresh.truncate(6);
    fresh
}

async fn connect_one(cfg: &AppConfig, ep: Endpoint) -> Result<(TcpStream, Endpoint), String> {
    let key = ep.addr.to_string();
    match tokio::time::timeout(ATTEMPT_TIMEOUT, TcpStream::connect(ep.addr)).await {
        Ok(Ok(stream)) => {
            let _ = stream.set_nodelay(true);
            cfg.dc_cooldowns.remove(&key);
            cfg.stats.dc_ok.fetch_add(1, Ordering::Relaxed);
            if ep.is_ipv6 {
                cfg.stats.dc_ok_ipv6.fetch_add(1, Ordering::Relaxed);
            }
            Ok((stream, ep))
        }
        Ok(Err(e)) => {
            cfg.stats.dc_fails.fetch_add(1, Ordering::Relaxed);
            cfg.dc_cooldowns.insert(key, Instant::now() + COOLDOWN);
            Err(e.to_string())
        }
        Err(_) => {
            cfg.stats.dc_fails.fetch_add(1, Ordering::Relaxed);
            cfg.dc_cooldowns.insert(key, Instant::now() + COOLDOWN);
            Err("timeout".into())
        }
    }
}

/// Happy Eyeballs staggered parallel TCP dialer (IPv4 + IPv6, ports 443/80/5222).
pub async fn dial_telegram_dc(cfg: &AppConfig, dc_id: i16) -> Result<TcpStream, String> {
    let plan = build_plan(cfg, dc_id);
    if plan.is_empty() {
        return Err(format!("unknown dc={dc_id}"));
    }

    let mut last_err = String::from("no candidates");
    for chunk in plan.chunks(2) {
        if chunk.len() == 1 {
            match connect_one(cfg, chunk[0].clone()).await {
                Ok((s, _)) => return Ok(s),
                Err(e) => last_err = e,
            }
            continue;
        }

        let ep1 = chunk[0].clone();
        let ep2 = chunk[1].clone();
        let fut1 = connect_one(cfg, ep1);
        let fut2 = async {
            tokio::time::sleep(STAGGER).await;
            connect_one(cfg, ep2).await
        };
        tokio::pin!(fut1);
        tokio::pin!(fut2);

        tokio::select! {
            r1 = &mut fut1 => {
                match r1 {
                    Ok((s, _)) => return Ok(s),
                    Err(e) => {
                        last_err = e;
                        if let Ok((s, _)) = fut2.await {
                            return Ok(s);
                        }
                    }
                }
            }
            r2 = &mut fut2 => {
                match r2 {
                    Ok((s, _)) => return Ok(s),
                    Err(e) => {
                        last_err = e;
                        if let Ok((s, _)) = fut1.await {
                            return Ok(s);
                        }
                    }
                }
            }
        }
    }

    Err(last_err)
}

use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

#[derive(Default)]
struct Store {
    hashes: HashMap<String, HashMap<String, Vec<u8>>>,
    lists: HashMap<String, VecDeque<Vec<u8>>>,
    zsets: HashMap<String, HashMap<Vec<u8>, f64>>,
}

#[derive(Clone)]
enum RespValue {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Vec<RespValue>),
}

impl RespValue {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Simple(s) => {
                out.push(b'+');
                out.extend_from_slice(s.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Self::Error(s) => {
                out.push(b'-');
                out.extend_from_slice(s.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Self::Integer(n) => {
                out.push(b':');
                out.extend_from_slice(n.to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Self::Bulk(None) => out.extend_from_slice(b"$-1\r\n"),
            Self::Bulk(Some(b)) => {
                out.push(b'$');
                out.extend_from_slice(b.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                out.extend_from_slice(b);
                out.extend_from_slice(b"\r\n");
            }
            Self::Array(items) => {
                out.push(b'*');
                out.extend_from_slice(items.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                for item in items {
                    item.encode(out);
                }
            }
        }
    }
}

fn read_line_crlf<R: BufRead>(reader: &mut R) -> std::io::Result<Option<String>> {
    let mut line = String::new();
    let n = reader.read_line(&mut line)?;
    if n == 0 {
        return Ok(None);
    }
    while line.ends_with('\n') || line.ends_with('\r') {
        line.pop();
    }
    Ok(Some(line))
}

fn read_command<R: BufRead>(reader: &mut R) -> std::io::Result<Option<Vec<Vec<u8>>>> {
    let Some(first) = read_line_crlf(reader)? else {
        return Ok(None);
    };
    if first.is_empty() {
        return Ok(Some(Vec::new()));
    }
    if !first.starts_with('*') {
        let parts = first
            .split_whitespace()
            .map(|s| s.as_bytes().to_vec())
            .collect();
        return Ok(Some(parts));
    }
    let count: usize = first[1..].parse().unwrap_or(0);
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        let Some(len_line) = read_line_crlf(reader)? else {
            return Ok(None);
        };
        if !len_line.starts_with('$') {
            return Ok(None);
        }
        let len: isize = len_line[1..].parse().unwrap_or(-1);
        if len < 0 {
            args.push(Vec::new());
            continue;
        }
        let mut buf = vec![0u8; len as usize];
        reader.read_exact(&mut buf)?;
        let mut crlf = [0u8; 2];
        reader.read_exact(&mut crlf)?;
        args.push(buf);
    }
    Ok(Some(args))
}

fn parse_score_bound(raw: &str) -> Result<(f64, bool), String> {
    if raw.eq_ignore_ascii_case("-inf") {
        return Ok((f64::NEG_INFINITY, false));
    }
    if raw.eq_ignore_ascii_case("+inf") || raw.eq_ignore_ascii_case("inf") {
        return Ok((f64::INFINITY, false));
    }
    if let Some(rest) = raw.strip_prefix('(') {
        let val = rest
            .parse::<f64>()
            .map_err(|_| "invalid score".to_string())?;
        return Ok((val, true));
    }
    let val = raw
        .parse::<f64>()
        .map_err(|_| "invalid score".to_string())?;
    Ok((val, false))
}

fn in_score_range(score: f64, min: (f64, bool), max: (f64, bool)) -> bool {
    let min_ok = if min.1 { score > min.0 } else { score >= min.0 };
    let max_ok = if max.1 { score < max.0 } else { score <= max.0 };
    min_ok && max_ok
}

fn as_str(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn execute_command(store: &Arc<Mutex<Store>>, args: &[Vec<u8>]) -> (RespValue, bool) {
    if args.is_empty() {
        return (RespValue::Error("ERR empty command".into()), false);
    }
    let cmd = as_str(&args[0]).to_ascii_uppercase();
    match cmd.as_str() {
        "PING" => {
            if args.len() > 1 {
                (RespValue::Bulk(Some(args[1].clone())), false)
            } else {
                (RespValue::Simple("PONG".into()), false)
            }
        }
        "QUIT" => (RespValue::Simple("OK".into()), true),
        "HELLO" => {
            let reply = RespValue::Array(vec![
                RespValue::Bulk(Some(b"server".to_vec())),
                RespValue::Bulk(Some(b"redis".to_vec())),
                RespValue::Bulk(Some(b"version".to_vec())),
                RespValue::Bulk(Some(b"7.0.0".to_vec())),
                RespValue::Bulk(Some(b"proto".to_vec())),
                RespValue::Integer(2),
            ]);
            (reply, false)
        }
        "AUTH" | "SELECT" => (RespValue::Simple("OK".into()), false),
        "CLIENT" => {
            let sub = args.get(1).map(|a| as_str(a).to_ascii_uppercase());
            match sub.as_deref() {
                Some("ID") => (RespValue::Integer(1), false),
                _ => (RespValue::Simple("OK".into()), false),
            }
        }
        "HSET" => {
            if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
                return (
                    RespValue::Error("ERR wrong number of arguments".into()),
                    false,
                );
            }
            let key = as_str(&args[1]);
            let mut guard = store.lock().unwrap();
            let map = guard.hashes.entry(key).or_default();
            let mut added = 0i64;
            for [field_raw, val] in args[2..].as_chunks::<2>().0 {
                let field = as_str(field_raw);
                if map.insert(field, val.clone()).is_none() {
                    added += 1;
                }
            }
            (RespValue::Integer(added), false)
        }
        "HGET" => {
            if args.len() != 3 {
                return (
                    RespValue::Error("ERR wrong number of arguments".into()),
                    false,
                );
            }
            let key = as_str(&args[1]);
            let field = as_str(&args[2]);
            let guard = store.lock().unwrap();
            let val = guard.hashes.get(&key).and_then(|m| m.get(&field)).cloned();
            (RespValue::Bulk(val), false)
        }
        "HDEL" => {
            if args.len() < 3 {
                return (
                    RespValue::Error("ERR wrong number of arguments".into()),
                    false,
                );
            }
            let key = as_str(&args[1]);
            let mut guard = store.lock().unwrap();
            let mut removed = 0i64;
            if let Some(map) = guard.hashes.get_mut(&key) {
                for field in &args[2..] {
                    if map.remove(&as_str(field)).is_some() {
                        removed += 1;
                    }
                }
            }
            (RespValue::Integer(removed), false)
        }
        "LPUSH" => {
            if args.len() < 3 {
                return (
                    RespValue::Error("ERR wrong number of arguments".into()),
                    false,
                );
            }
            let key = as_str(&args[1]);
            let mut guard = store.lock().unwrap();
            let list = guard.lists.entry(key).or_default();
            for val in &args[2..] {
                list.push_front(val.clone());
            }
            (RespValue::Integer(list.len() as i64), false)
        }
        "RPOP" => {
            if args.len() != 2 {
                return (
                    RespValue::Error("ERR wrong number of arguments".into()),
                    false,
                );
            }
            let key = as_str(&args[1]);
            let mut guard = store.lock().unwrap();
            let val = guard.lists.get_mut(&key).and_then(VecDeque::pop_back);
            (RespValue::Bulk(val), false)
        }
        "LLEN" => {
            if args.len() != 2 {
                return (
                    RespValue::Error("ERR wrong number of arguments".into()),
                    false,
                );
            }
            let key = as_str(&args[1]);
            let guard = store.lock().unwrap();
            let len = guard.lists.get(&key).map_or(0, VecDeque::len) as i64;
            (RespValue::Integer(len), false)
        }
        "ZADD" => {
            if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
                return (
                    RespValue::Error("ERR wrong number of arguments".into()),
                    false,
                );
            }
            let key = as_str(&args[1]);
            let mut guard = store.lock().unwrap();
            let zset = guard.zsets.entry(key).or_default();
            let mut added = 0i64;
            for [score_raw, member] in args[2..].as_chunks::<2>().0 {
                let Ok(score) = as_str(score_raw).parse::<f64>() else {
                    return (
                        RespValue::Error("ERR value is not a valid float".into()),
                        false,
                    );
                };
                if zset.insert(member.clone(), score).is_none() {
                    added += 1;
                }
            }
            (RespValue::Integer(added), false)
        }
        "ZREM" => {
            if args.len() < 3 {
                return (
                    RespValue::Error("ERR wrong number of arguments".into()),
                    false,
                );
            }
            let key = as_str(&args[1]);
            let mut guard = store.lock().unwrap();
            let mut removed = 0i64;
            if let Some(zset) = guard.zsets.get_mut(&key) {
                for member in &args[2..] {
                    if zset.remove(member).is_some() {
                        removed += 1;
                    }
                }
            }
            (RespValue::Integer(removed), false)
        }
        "ZCARD" => {
            if args.len() != 2 {
                return (
                    RespValue::Error("ERR wrong number of arguments".into()),
                    false,
                );
            }
            let key = as_str(&args[1]);
            let guard = store.lock().unwrap();
            let len = guard.zsets.get(&key).map_or(0, HashMap::len) as i64;
            (RespValue::Integer(len), false)
        }
        "ZRANGEBYSCORE" => {
            if args.len() < 4 {
                return (
                    RespValue::Error("ERR wrong number of arguments".into()),
                    false,
                );
            }
            let key = as_str(&args[1]);
            let Ok(min) = parse_score_bound(&as_str(&args[2])) else {
                return (
                    RespValue::Error("ERR min or max is not a float".into()),
                    false,
                );
            };
            let Ok(max) = parse_score_bound(&as_str(&args[3])) else {
                return (
                    RespValue::Error("ERR min or max is not a float".into()),
                    false,
                );
            };
            let mut offset = 0usize;
            let mut count = usize::MAX;
            let mut idx = 4usize;
            while idx < args.len() {
                if as_str(&args[idx]).eq_ignore_ascii_case("LIMIT") && idx + 2 < args.len() {
                    offset = as_str(&args[idx + 1]).parse::<usize>().unwrap_or(0);
                    count = as_str(&args[idx + 2])
                        .parse::<isize>()
                        .map(|n| if n < 0 { usize::MAX } else { n as usize })
                        .unwrap_or(usize::MAX);
                    idx += 3;
                } else {
                    idx += 1;
                }
            }

            let guard = store.lock().unwrap();
            let Some(zset) = guard.zsets.get(&key) else {
                return (RespValue::Array(Vec::new()), false);
            };
            let mut ordered: Vec<(f64, Vec<u8>)> = zset
                .iter()
                .filter(|&(_, &score)| in_score_range(score, min, max))
                .map(|(member, &score)| (score, member.clone()))
                .collect();
            ordered.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            let items = ordered
                .into_iter()
                .skip(offset)
                .take(count)
                .map(|(_, m)| RespValue::Bulk(Some(m)))
                .collect();
            (RespValue::Array(items), false)
        }
        "DEL" => {
            let mut guard = store.lock().unwrap();
            let mut removed = 0i64;
            for raw_key in &args[1..] {
                let key = as_str(raw_key);
                let hit = guard.hashes.remove(&key).is_some()
                    || guard.lists.remove(&key).is_some()
                    || guard.zsets.remove(&key).is_some();
                if hit {
                    removed += 1;
                }
            }
            (RespValue::Integer(removed), false)
        }
        "EXISTS" => {
            let guard = store.lock().unwrap();
            let mut found = 0i64;
            for raw_key in &args[1..] {
                let key = as_str(raw_key);
                if guard.hashes.contains_key(&key)
                    || guard.lists.contains_key(&key)
                    || guard.zsets.contains_key(&key)
                {
                    found += 1;
                }
            }
            (RespValue::Integer(found), false)
        }
        other => (
            RespValue::Error(format!("ERR unknown command '{other}'")),
            false,
        ),
    }
}

fn handle_client(mut stream: TcpStream, store: Arc<Mutex<Store>>) {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let Ok(read_clone) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::new(read_clone);
    let mut out = Vec::with_capacity(4096);
    while let Ok(Some(args)) = read_command(&mut reader) {
        if args.is_empty() {
            continue;
        }
        let (reply, should_quit) = execute_command(&store, &args);
        out.clear();
        reply.encode(&mut out);
        if stream.write_all(&out).is_err() {
            break;
        }
        if should_quit {
            break;
        }
    }
}

fn main() {
    let port: u16 = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let listener = TcpListener::bind(("127.0.0.1", port)).expect("failed to bind TCP port");
    let local_port = listener
        .local_addr()
        .expect("failed to read local addr")
        .port();
    println!("READY {local_port}");
    let _ = std::io::stdout().flush();

    let store = Arc::new(Mutex::new(Store::default()));
    for stream in listener.incoming().flatten() {
        let store_clone = Arc::clone(&store);
        thread::spawn(move || handle_client(stream, store_clone));
    }
}

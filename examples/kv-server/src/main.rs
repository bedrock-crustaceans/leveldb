//! A small HTTP key/value server on tokio.
//!
//! ```text
//! PUT    /kv/<key>            body is the value
//! GET    /kv/<key>            returns the value, or 404
//! DELETE /kv/<key>
//! GET    /scan?prefix=<p>&limit=<n>    one `key<TAB>value` line per entry
//! ```
//!
//! Keys are used as they appear in the path, so stick to URL-safe characters. Each connection
//! handles one request. Press Ctrl-C to close the database cleanly.
//!
//! Run with `cargo run -p kv-server -- 127.0.0.1:8080 /tmp/kv-data`, then in another terminal
//! `curl -X PUT -d world localhost:8080/kv/hello` and `curl localhost:8080/kv/hello`.

use leveldb_tokio::{Db, Options, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const MAX_HEAD: usize = 16 * 1024;
const MAX_BODY: usize = 16 * 1024 * 1024;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let addr = args.next().unwrap_or_else(|| "127.0.0.1:8080".to_owned());
    let dir = args.next().unwrap_or_else(|| {
        std::env::temp_dir()
            .join("leveldb-kv-server")
            .display()
            .to_string()
    });

    let db = Db::open(&dir, Options::default().create_if_missing(true)).await?;
    let listener = TcpListener::bind(&addr).await.map_err(io_error)?;
    println!("serving {dir} on http://{addr}");

    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, _) = accepted.map_err(io_error)?;
                let db = db.clone();
                tokio::spawn(async move {
                    if let Err(error) = serve(stream, db).await {
                        eprintln!("connection failed: {error}");
                    }
                });
            }
            _ = tokio::signal::ctrl_c() => break,
        }
    }
    println!("closing");
    db.close().await
}

fn io_error(error: std::io::Error) -> leveldb_tokio::Error {
    leveldb_tokio::Error::with_source(leveldb_tokio::ErrorKind::Io, "network", error)
}

struct Request {
    method: String,
    target: String,
    body: Vec<u8>,
}

struct Reply {
    status: &'static str,
    body: Vec<u8>,
}

impl Reply {
    fn new(status: &'static str, body: impl Into<Vec<u8>>) -> Reply {
        Reply {
            status,
            body: body.into(),
        }
    }
}

async fn serve(mut stream: TcpStream, db: Db) -> std::io::Result<()> {
    let reply = match read_request(&mut stream).await? {
        Some(request) => handle(&db, request).await,
        None => Reply::new("400 Bad Request", "malformed request\n"),
    };
    let head = format!(
        "HTTP/1.1 {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        reply.status,
        reply.body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&reply.body).await?;
    stream.shutdown().await
}

async fn read_request(stream: &mut TcpStream) -> std::io::Result<Option<Request>> {
    let mut buffer = Vec::new();
    let head_end = loop {
        if let Some(at) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
            break at;
        }
        if buffer.len() > MAX_HEAD {
            return Ok(None);
        }
        let mut chunk = [0; 4096];
        let read = stream.read(&mut chunk).await?;
        let Some(chunk) = chunk.get(..read).filter(|c| !c.is_empty()) else {
            return Ok(None);
        };
        buffer.extend_from_slice(chunk);
    };

    let Ok(head) = std::str::from_utf8(buffer.get(..head_end).unwrap_or_default()) else {
        return Ok(None);
    };
    let mut lines = head.split("\r\n");
    let mut request_line = lines.next().unwrap_or_default().split(' ');
    let (Some(method), Some(target)) = (request_line.next(), request_line.next()) else {
        return Ok(None);
    };
    let length = lines
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .map_or(Some(0), |(_, value)| value.trim().parse::<usize>().ok());
    let Some(length) = length.filter(|length| *length <= MAX_BODY) else {
        return Ok(None);
    };

    let (method, target) = (method.to_owned(), target.to_owned());
    let mut body = buffer.split_off(head_end + 4);
    if body.len() < length {
        let missing = length - body.len();
        let mut rest = vec![0; missing];
        stream.read_exact(&mut rest).await?;
        body.extend_from_slice(&rest);
    }
    body.truncate(length);
    Ok(Some(Request {
        method,
        target,
        body,
    }))
}

async fn handle(db: &Db, request: Request) -> Reply {
    match route(db, request).await {
        Ok(reply) => reply,
        Err(error) => Reply::new("500 Internal Server Error", format!("{error}\n")),
    }
}

async fn route(db: &Db, request: Request) -> Result<Reply> {
    let (path, query) = request
        .target
        .split_once('?')
        .unwrap_or((&request.target, ""));
    if let Some(key) = path.strip_prefix("/kv/") {
        return match request.method.as_str() {
            "GET" => Ok(match db.get(key).await? {
                Some(value) => Reply::new("200 OK", value),
                None => Reply::new("404 Not Found", "not found\n"),
            }),
            "PUT" => {
                db.put(key, request.body).await?;
                Ok(Reply::new("204 No Content", ""))
            }
            "DELETE" => {
                db.delete(key).await?;
                Ok(Reply::new("204 No Content", ""))
            }
            _ => Ok(Reply::new("405 Method Not Allowed", "")),
        };
    }
    if path == "/scan" && request.method == "GET" {
        let parameter = |name: &str| {
            query
                .split('&')
                .filter_map(|pair| pair.split_once('='))
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value)
        };
        let limit = parameter("limit")
            .and_then(|limit| limit.parse().ok())
            .unwrap_or(100);
        let mut entries = db.prefix(parameter("prefix").unwrap_or_default());
        let mut body = Vec::new();
        for _ in 0..limit {
            let Some(entry) = entries.next().await else {
                break;
            };
            let (key, value) = entry?;
            body.extend_from_slice(&key);
            body.push(b'\t');
            body.extend_from_slice(&value);
            body.push(b'\n');
        }
        return Ok(Reply::new("200 OK", body));
    }
    Ok(Reply::new("404 Not Found", "unknown route\n"))
}

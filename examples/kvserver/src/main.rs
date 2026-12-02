//! A tiny HTTP key/value server on leveldb-tokio.
//!
//! `GET /kvs/get/<key>` returns the value (404 if absent); `PUT` or `POST /kvs/put/<key>` stores
//! the request body, whose size must be given by `Content-Length`. Keys are taken verbatim from
//! the path. Each connection carries one request, and requests are served one at a time.

use std::io;

use leveldb_tokio::{Db, Options};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

/// Largest value accepted, so a bogus `Content-Length` cannot make the server allocate without
/// limit.
const MAX_BODY: usize = 64 << 20;

#[tokio::main]
async fn main() -> io::Result<()> {
    let store = Db::open("httpdb", Options::default().create_if_missing(true))
        .await
        .expect("open httpdb");
    let listener = TcpListener::bind("0.0.0.0:8080").await?;
    loop {
        let (stream, _) = listener.accept().await?;
        if let Err(e) = serve(&store, stream).await {
            eprintln!("kvserver: {e}");
        }
    }
}

/// Answers one request on `stream`, then closes it.
async fn serve(store: &Db, mut stream: TcpStream) -> io::Result<()> {
    let (status, body) = handle(store, &mut BufReader::new(&mut stream)).await?;
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        411 => "Length Required",
        413 => "Content Too Large",
        _ => "Internal Server Error",
    };
    let mut response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(&body);
    stream.write_all(&response).await
}

/// Reads one request and returns the response status and body.
async fn handle(
    store: &Db,
    reader: &mut (impl AsyncBufRead + Unpin),
) -> io::Result<(u16, Vec<u8>)> {
    let mut request_line = String::new();
    reader.read_line(&mut request_line).await?;
    let mut parts = request_line.split_whitespace();
    let (Some(method), Some(target)) = (parts.next(), parts.next()) else {
        return Ok((400, b"malformed request line\n".to_vec()));
    };

    let mut content_length = 0;
    let mut header = String::new();
    loop {
        header.clear();
        if reader.read_line(&mut header).await? == 0 {
            return Ok((400, b"truncated headers\n".to_vec()));
        }
        let line = header.trim_end();
        if line.is_empty() {
            break;
        }
        let (name, value) = line.split_once(':').unwrap_or((line, ""));
        if name.eq_ignore_ascii_case("content-length") {
            let Ok(n) = value.trim().parse() else {
                return Ok((400, b"bad Content-Length\n".to_vec()));
            };
            content_length = n;
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            return Ok((411, Vec::new()));
        }
    }

    let path = target.split('?').next().unwrap_or_default();
    if let Some(key) = path.strip_prefix("/kvs/get/").filter(|k| !k.is_empty()) {
        if method != "GET" {
            return Ok((405, Vec::new()));
        }
        return Ok(match store.get(key).await {
            Ok(Some(v)) => (200, v),
            Ok(None) => (404, Vec::new()),
            Err(e) => (500, format!("{e}\n").into_bytes()),
        });
    }
    if let Some(key) = path.strip_prefix("/kvs/put/").filter(|k| !k.is_empty()) {
        if method != "PUT" && method != "POST" {
            return Ok((405, Vec::new()));
        }
        if content_length > MAX_BODY {
            return Ok((413, Vec::new()));
        }
        let mut value = vec![0; content_length];
        reader.read_exact(&mut value).await?;
        return Ok(match store.put(key, &value).await {
            Ok(()) => (200, Vec::new()),
            Err(e) => (500, format!("{e}\n").into_bytes()),
        });
    }
    Ok((404, Vec::new()))
}

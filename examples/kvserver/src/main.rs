//! A tiny HTTP key/value server on rusty-leveldb, using only `std::net`.
//!
//! `GET /kvs/get/<key>` returns the value (404 if absent); `PUT` or `POST /kvs/put/<key>` stores
//! the request body, whose size must be given by `Content-Length`. Keys are taken verbatim from
//! the path. Each connection carries one request, and requests are served one at a time.

use std::io::{self, BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};

use rusty_leveldb::DB;

/// Largest value accepted, so a bogus `Content-Length` cannot make the server allocate without
/// limit.
const MAX_BODY: usize = 64 << 20;

fn main() -> io::Result<()> {
    let db = DB::open("httpdb", rusty_leveldb::Options::default()).expect("open httpdb");
    let listener = TcpListener::bind("0.0.0.0:8080")?;
    for stream in listener.incoming() {
        if let Err(e) = stream.and_then(|s| serve(&db, s)) {
            eprintln!("kvserver: {e}");
        }
    }
    Ok(())
}

/// Answers one request on `stream`, then closes it.
fn serve(db: &DB, mut stream: TcpStream) -> io::Result<()> {
    let (status, body) = handle(db, &mut BufReader::new(&stream))?;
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
    stream.write_all(&response)
}

/// Reads one request and returns the response status and body.
fn handle(db: &DB, reader: &mut impl BufRead) -> io::Result<(u16, Vec<u8>)> {
    let mut request_line = String::new();
    reader.read_line(&mut request_line)?;
    let mut parts = request_line.split_whitespace();
    let (Some(method), Some(target)) = (parts.next(), parts.next()) else {
        return Ok((400, b"malformed request line\n".to_vec()));
    };

    let mut content_length = 0;
    let mut header = String::new();
    loop {
        header.clear();
        if reader.read_line(&mut header)? == 0 {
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
        return Ok(db
            .get(key.as_bytes())
            .map_or((404, Vec::new()), |v| (200, v)));
    }
    if let Some(key) = path.strip_prefix("/kvs/put/").filter(|k| !k.is_empty()) {
        if method != "PUT" && method != "POST" {
            return Ok((405, Vec::new()));
        }
        if content_length > MAX_BODY {
            return Ok((413, Vec::new()));
        }
        let mut value = vec![0; content_length];
        reader.read_exact(&mut value)?;
        return Ok(match db.put(key.as_bytes(), &value) {
            Ok(()) => (200, Vec::new()),
            Err(e) => (500, format!("{e}\n").into_bytes()),
        });
    }
    Ok((404, Vec::new()))
}

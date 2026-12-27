//! Kvist and PostgreSQL side by side, and a client that writes down all that they answer.

use std::fmt::Write as _;
use std::io::{self, Read, Write as _};
use std::net::TcpStream;
use std::process::Command;
use std::time::Duration;

use kvist_store::KvistStore;
use tokio::sync::watch;

#[path = "temp_postgres.rs"]
mod temp_postgres;
use temp_postgres::TempPostgres;

/// Speaks the protocol itself, to see all that a server sends.
pub struct Client {
    stream: TcpStream,
    /// Also write down the types of columns, and NULL in another way than the text `NULL`.
    pub exact: bool,
}

impl Client {
    pub fn connect(port: u16, database: &str) -> Self {
        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        // Long enough for a busy machine.
        stream
            .set_read_timeout(Some(Duration::from_secs(90)))
            .unwrap();
        let mut c = Self {
            stream,
            exact: false,
        };
        let params = format!("user\0postgres\0database\0{database}\0client_encoding\0UTF8\0\0");
        let mut msg = (params.len() as i32 + 8).to_be_bytes().to_vec();
        msg.extend(196_608_i32.to_be_bytes());
        msg.extend(params.as_bytes());
        c.stream.write_all(&msg).unwrap();
        while c.read().unwrap().0 != b'Z' {}
        c
    }

    fn send(&mut self, kind: u8, body: &[u8]) -> io::Result<()> {
        let mut msg = vec![kind];
        msg.extend((body.len() as i32 + 4).to_be_bytes());
        msg.extend(body);
        self.stream.write_all(&msg)
    }

    fn read(&mut self) -> io::Result<(u8, Vec<u8>)> {
        let mut head = [0; 5];
        self.stream.read_exact(&mut head)?;
        let len = i32::from_be_bytes(head[1..].try_into().unwrap()) as usize;
        let mut body = vec![0; len - 4];
        self.stream.read_exact(&mut body)?;
        Ok((head[0], body))
    }

    /// Run one query and write down the answer. Fails if the server closes the connection or takes
    /// too long.
    pub fn run(&mut self, sql: &str, input: &[Vec<u8>], out: &mut String) -> io::Result<()> {
        self.send(b'Q', &[sql.as_bytes(), b"\0"].concat())?;
        let mut names = None;
        loop {
            let (kind, body) = self.read()?;
            // Kvist finds more errors before it sends the names of the columns.
            if let (b'D' | b'C', Some(names)) = (kind, names.take()) {
                writeln!(out, "{names}").unwrap();
            }
            match kind {
                b'Z' if body == b"I" => return Ok(()),
                b'Z' => {
                    writeln!(out, "in transaction: {}", body[0] as char).unwrap();
                    return Ok(());
                }
                b'T' => names = Some(column_names(&body, self.exact).join("|")),
                b'D' => {
                    let null = if self.exact { "\\N" } else { "NULL" };
                    writeln!(out, " {}", values(&body, null).join("|")).unwrap();
                }
                b'C' => writeln!(out, "{}", text(&body[..body.len() - 1])).unwrap(),
                b'E' => error(&body, out),
                b'G' => {
                    for part in input {
                        self.send(b'd', part)?;
                    }
                    self.send(b'c', b"")?;
                }
                b'H' => writeln!(out, "copy out, {} columns", body[2]).unwrap(),
                b'd' => writeln!(out, " > {}", text(&body)).unwrap(),
                // Notices are not sent for everything.
                b'N' | b'c' | b'I' | b'S' => {}
                other => panic!("unexpected message {}", other as char),
            }
        }
    }
}

fn text(raw: &[u8]) -> String {
    let text = String::from_utf8(raw.to_vec()).unwrap();
    let mut out = String::new();
    for c in text.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            c if c.is_control() => out.extend(c.escape_default()),
            c => out.push(c),
        }
    }
    out
}

fn column_names(mut body: &[u8], types: bool) -> Vec<String> {
    let count = usize::from(body[1]);
    body = &body[2..];
    (0..count)
        .map(|_| {
            let end = body.iter().position(|b| *b == 0).unwrap();
            let mut name = text(&body[..end]);
            let oid = u32::from_be_bytes(body[end + 7..end + 11].try_into().unwrap());
            if types {
                // Types that users make have other numbers in each database.
                name += &if oid < 16_384 {
                    format!(":{oid}")
                } else {
                    ":own".into()
                };
            }
            body = &body[end + 19..];
            name
        })
        .collect()
}

fn values(mut body: &[u8], null: &str) -> Vec<String> {
    let count = usize::from(body[1]);
    body = &body[2..];
    (0..count)
        .map(|_| {
            let len = i32::from_be_bytes(body[..4].try_into().unwrap());
            body = &body[4..];
            let Ok(len) = usize::try_from(len) else {
                return null.into();
            };
            let value = text(&body[..len]);
            body = &body[len..];
            value
        })
        .collect()
}

fn error(body: &[u8], out: &mut String) {
    let fields: Vec<(u8, String)> = (body.split(|b| *b == 0))
        .filter(|f| !f.is_empty())
        .map(|f| (f[0], text(&f[1..])))
        .collect();
    let field = |kind| (fields.iter().find(|f| f.0 == kind)).map(|f| f.1.as_str());
    let code = field(b'C').unwrap();
    // The wording of syntax errors differs.
    let message = if code == "42601" {
        ""
    } else {
        field(b'M').unwrap()
    };
    writeln!(out, "ERROR {code} {message}").unwrap();
    for (kind, name) in [
        (b'D', "detail"),
        (b'H', "hint"),
        (b's', "schema"),
        (b't', "table"),
        (b'c', "column"),
        (b'n', "constraint"),
        (b'W', "context"),
    ] {
        // PostgreSQL also shows the queries that it runs internally.
        let value = field(kind).filter(|v| kind != b'W' || v.starts_with("COPY"));
        if let Some(value) = value.filter(|_| code != "42601") {
            writeln!(out, "  {name}: {value}").unwrap();
        }
    }
}

/// A Kvist server in this process.
pub struct Kvist {
    pub port: u16,
    _stop: watch::Sender<bool>,
}

impl Kvist {
    pub async fn serve(store: KvistStore) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (stop, mut stopped) = watch::channel(false);
        let server = kvist_wire::PgWireServer::new(store);
        tokio::spawn(async move { server.serve_listener(listener, &mut stopped).await });
        Kvist { port, _stop: stop }
    }
}

/// A new PostgreSQL server, if this version or a later one is installed. Then it has to start.
pub fn postgres(at_least: u32) -> Option<TempPostgres> {
    let out = Command::new("postgres").arg("--version").output().ok()?;
    let version = String::from_utf8(out.stdout).ok()?;
    let version = version.split_whitespace().nth(2)?;
    let major: u32 = version.split(['.', 'b', 'r', 'd']).next()?.parse().ok()?;
    (major >= at_least).then(|| TempPostgres::start().expect("PostgreSQL starts"))
}

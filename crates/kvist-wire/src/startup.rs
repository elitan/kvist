//! What a client asks for in its startup packet.

use kvist_sql::{SqlError, SqlResult};

/// Startup parameter in which `kvist-proxy` passes on who it connects for.
pub const CLIENT_ADDR_PARAM: &str = "kvist.client_addr";
/// Protocol options that a client may ask for, see `codec::write_negotiate_protocol_version`.
pub const PROTOCOL_OPTION_PREFIX: &str = "_pq_.";

#[derive(Debug)]
pub(crate) struct StartupParams {
    pub user: String,
    pub database: String,
    pub route: Option<String>,
    /// In the order in which they apply. An error is for after the login: before that, nobody may
    /// learn more than that they have to log in.
    pub settings: SqlResult<Vec<(String, String)>>,
    /// Address of the client behind the proxy.
    pub proxied_for: Option<String>,
    /// Protocol options, none of which exist here.
    pub unknown: Vec<String>,
}

impl StartupParams {
    /// `packet` is what comes after the version.
    pub fn parse(packet: &[u8]) -> Self {
        let mut params = Self {
            user: "postgres".into(),
            database: "postgres".into(),
            route: None,
            settings: Ok(Vec::new()),
            proxied_for: None,
            unknown: Vec::new(),
        };
        let mut options = Vec::new();
        let mut settings = Vec::new();
        let mut is_replication = false;
        let mut strings = (packet.split(|&b| b == 0)).map(String::from_utf8_lossy);
        while let Some(name) = strings.next().filter(|name| !name.is_empty()) {
            let value = strings.next().unwrap_or_default().into_owned();
            match &*name {
                "user" => match value.split_once('@') {
                    Some((user, branch)) if !user.is_empty() && !branch.is_empty() => {
                        params.user = user.into();
                        params.route.get_or_insert_with(|| branch.into());
                    }
                    _ => params.user = value,
                },
                "database" => params.database = value,
                "options" => {
                    let (route, rest) = take_route(&value);
                    params.route = route.or(params.route);
                    options = rest;
                }
                "replication" => is_replication = !is_off(&value),
                CLIENT_ADDR_PARAM => params.proxied_for = Some(value),
                name if name.starts_with(PROTOCOL_OPTION_PREFIX) => {
                    params.unknown.push(name.into());
                }
                name => settings.push((name.into(), value)),
            }
        }
        params.settings = match is_replication {
            true => Err(SqlError::feature_not_supported(
                "replication connections are not supported",
            )),
            false => parse_settings(options).map(|mut first| {
                first.extend(settings);
                first
            }),
        };
        params
    }
}

fn is_off(value: &str) -> bool {
    let words = ["0", "f", "false", "n", "no", "of", "off"];
    words.iter().any(|w| w.eq_ignore_ascii_case(value))
}

/// The branch in `options`, given as `endpoint=…` or `-c kvist.branch=…`, and the other arguments.
pub fn take_route(options: &str) -> (Option<String>, Vec<String>) {
    let (mut route, mut rest) = (None, Vec::new());
    let mut args = split_options(options).into_iter().peekable();
    while let Some(arg) = args.next() {
        let next = args.peek().filter(|_| arg == "-c").map(|s| s.as_str());
        if let Some(branch) = route_in(next.unwrap_or(&arg)) {
            route = Some(branch.to_string());
            if next.is_some() {
                args.next();
            }
            continue;
        }
        rest.push(arg);
        if next.is_some() {
            rest.extend(args.next());
        }
    }
    (route, rest)
}

fn route_in(arg: &str) -> Option<&str> {
    let arg = (arg.strip_prefix("--").or_else(|| arg.strip_prefix("-c"))).unwrap_or(arg);
    let route = (arg.strip_prefix("endpoint=")).or_else(|| arg.strip_prefix("kvist.branch="))?;
    (!route.is_empty()).then_some(route)
}

fn is_space(c: char) -> bool {
    c.is_ascii_whitespace() || c == '\x0b'
}

/// Arguments are separated by spaces. A backslash makes the next character a part of one.
fn split_options(options: &str) -> Vec<String> {
    let mut args = Vec::new();
    let mut chars = options.chars().peekable();
    loop {
        while chars.next_if(|&c| is_space(c)).is_some() {}
        if chars.peek().is_none() {
            return args;
        }
        let mut arg = String::new();
        while let Some(c) = chars.next_if(|&c| !is_space(c)) {
            arg.extend(if c == '\\' { chars.next() } else { Some(c) });
        }
        args.push(arg);
    }
}

/// The opposite of what a server does with `options`.
pub fn join_options(args: &[String]) -> String {
    let mut options = String::new();
    for (i, arg) in args.iter().enumerate() {
        if i > 0 {
            options.push(' ');
        }
        for c in arg.chars() {
            if is_space(c) || c == '\\' {
                options.push('\\');
            }
            options.push(c);
        }
    }
    options
}

/// `-c name=value`, `-cname=value` and `--name=value`.
fn parse_settings(args: Vec<String>) -> SqlResult<Vec<(String, String)>> {
    let error = |message| SqlError::Pg {
        code: "42601",
        message,
    };
    let mut settings = Vec::new();
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let setting = match arg.strip_prefix("-c") {
            Some("") => args.next(),
            Some(setting) => Some(setting.to_string()),
            None => (arg.strip_prefix("--"))
                .filter(|setting| !setting.is_empty())
                .map(String::from),
        };
        let Some(setting) = setting else {
            return Err(error(format!(
                "invalid command-line argument for server process: {arg}"
            )));
        };
        let Some((name, value)) = setting.split_once('=') else {
            let flag = if arg.starts_with("--") { "--" } else { "-c " };
            return Err(error(format!("{flag}{setting} requires a value")));
        };
        settings.push((name.replace('-', "_"), value.to_string()));
    }
    Ok(settings)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(params: &[(&str, &str)]) -> StartupParams {
        let mut packet: Vec<u8> = (params.iter())
            .flat_map(|(name, value)| format!("{name}\0{value}\0").into_bytes())
            .collect();
        packet.push(0);
        StartupParams::parse(&packet)
    }

    fn settings(params: &[(&str, &str)]) -> Vec<(String, String)> {
        parse(params).settings.unwrap()
    }

    fn pairs(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        let owned = |(a, b): &(&str, &str)| (a.to_string(), b.to_string());
        pairs.iter().map(owned).collect()
    }

    #[test]
    fn settings_come_from_options_and_then_from_parameters() {
        let packet = [
            ("user", "u"),
            ("TimeZone", "UTC"),
            (
                "options",
                r"-c a=1 -cb=2=3 --work-mem=4MB  -c d=repeatable\ read -c e= ",
            ),
            ("replication", "false"),
            ("application_name", ""),
        ];
        let expected = pairs(&[
            ("a", "1"),
            ("b", "2=3"),
            ("work_mem", "4MB"),
            ("d", "repeatable read"),
            ("e", ""),
            ("TimeZone", "UTC"),
            ("application_name", ""),
        ]);
        assert_eq!(settings(&packet), expected);
    }

    #[test]
    fn options_that_are_not_settings_are_errors() {
        for (options, message) in [
            ("-c foo", "-c foo requires a value"),
            ("-cfoo", "-c foo requires a value"),
            ("--foo", "--foo requires a value"),
            ("-c", "invalid command-line argument for server process: -c"),
            ("--", "invalid command-line argument for server process: --"),
            (
                "-c a=1 -z",
                "invalid command-line argument for server process: -z",
            ),
            (
                "bogus",
                "invalid command-line argument for server process: bogus",
            ),
        ] {
            let e = parse(&[("options", options)]).settings.unwrap_err();
            assert_eq!((e.sqlstate(), e.to_string().as_str()), ("42601", message));
        }
        let e = parse(&[("replication", "database")]).settings.unwrap_err();
        assert_eq!(e.sqlstate(), "0A000");
    }

    #[test]
    fn the_branch_is_taken_out_of_the_options() {
        for options in [
            "endpoint=acme/a",
            "-cendpoint=acme/a",
            "--endpoint=acme/a",
            "-c endpoint=acme/a",
            "-ckvist.branch=acme/a",
            "--kvist.branch=acme/a",
            "-c kvist.branch=acme/a",
        ] {
            let options = format!(r"-c a=b\ c {options} -c d=1");
            let params = parse(&[("user", "u@other"), ("options", &options)]);
            assert_eq!(params.route.as_deref(), Some("acme/a"), "{options}");
            assert_eq!(
                params.settings.unwrap(),
                pairs(&[("a", "b c"), ("d", "1")]),
                "{options}"
            );
            let (_, rest) = take_route(&options);
            assert_eq!(join_options(&rest), r"-c a=b\ c -c d=1", "{options}");
        }
        assert_eq!(
            parse(&[("user", "u@other")]).route.as_deref(),
            Some("other")
        );
        // Not a branch, but the value of another setting.
        assert_eq!(take_route("-c application_name=endpoint=x").0, None);
    }

    #[test]
    fn options_survive_being_joined() {
        let args = pairs(&[(r"a\b", " c\td "), ("--x=y", "\u{b}å")]);
        let args: Vec<String> = args.into_iter().flat_map(|(a, b)| [a, b]).collect();
        assert_eq!(split_options(&join_options(&args)), args);
        assert_eq!(split_options("  "), Vec::<String>::new());
        assert_eq!(split_options(r"a\"), ["a"]);
    }
}

use std::net::IpAddr;
use std::path::PathBuf;

use mbx_types::MbxError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalEndpoint {
    Unix(PathBuf),
    LoopbackHttp(String),
    LoopbackWs(String),
}

/// Validates that an endpoint string targets strictly a local Unix Domain Socket
/// (`unix://...`) or loopback TCP address (`127.0.0.1`, `[::1]`, `localhost`).
/// Rejects remote IPs, non-loopback hostnames, credentials-in-URL, and unsupported schemes.
pub fn parse_local_endpoint(raw: &str) -> Result<LocalEndpoint, MbxError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(MbxError::InvalidInput(
            "wake endpoint must not be empty".into(),
        ));
    }

    if let Some(path_str) = trimmed.strip_prefix("unix://") {
        if path_str.is_empty() || !path_str.starts_with('/') {
            return Err(MbxError::InvalidInput(
                "unix:// wake endpoint must specify an absolute socket path".into(),
            ));
        }
        return Ok(LocalEndpoint::Unix(PathBuf::from(path_str)));
    }

    let (is_ws, rest) = if let Some(r) = trimmed.strip_prefix("http://") {
        (false, r)
    } else if let Some(r) = trimmed.strip_prefix("ws://") {
        (true, r)
    } else {
        return Err(MbxError::InvalidInput(
            "wake endpoint must use unix://, http://, or ws:// (strictly local)".into(),
        ));
    };

    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty() {
        return Err(MbxError::InvalidInput(
            "wake endpoint missing host authority".into(),
        ));
    }
    if authority.contains('@') {
        return Err(MbxError::InvalidInput(
            "wake endpoint must not embed credentials in URL authority".into(),
        ));
    }

    let host = extract_host(authority)?;
    if !is_loopback_host(host) {
        return Err(MbxError::InvalidInput(format!(
            "wake endpoint host '{host}' is not loopback (SSRF guard: only 127.0.0.1, ::1, localhost, or unix:// allowed)"
        )));
    }

    if is_ws {
        Ok(LocalEndpoint::LoopbackWs(trimmed.to_owned()))
    } else {
        Ok(LocalEndpoint::LoopbackHttp(trimmed.to_owned()))
    }
}

fn extract_host(authority: &str) -> Result<&str, MbxError> {
    if let Some(after_open) = authority.strip_prefix('[') {
        let Some((ipv6, rest)) = after_open.split_once(']') else {
            return Err(MbxError::InvalidInput(
                "unclosed IPv6 bracket in host".into(),
            ));
        };
        if !rest.is_empty() {
            let port_str = rest
                .strip_prefix(':')
                .ok_or_else(|| MbxError::InvalidInput("invalid port syntax after IPv6".into()))?;
            port_str
                .parse::<u16>()
                .map_err(|_| MbxError::InvalidInput("invalid TCP port in wake endpoint".into()))?;
        }
        return Ok(ipv6);
    }

    if let Some((host, port_str)) = authority.rsplit_once(':') {
        port_str
            .parse::<u16>()
            .map_err(|_| MbxError::InvalidInput("invalid TCP port in wake endpoint".into()))?;
        Ok(host)
    } else {
        Ok(authority)
    }
}

fn is_loopback_host(host: &str) -> bool {
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return ip.is_loopback();
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_accept_unix_and_loopback_http_or_ws_endpoints() {
        assert_eq!(
            parse_local_endpoint("unix:///tmp/mbx/pty.sock").unwrap(),
            LocalEndpoint::Unix(PathBuf::from("/tmp/mbx/pty.sock"))
        );
        assert_eq!(
            parse_local_endpoint("http://127.0.0.1:4096").unwrap(),
            LocalEndpoint::LoopbackHttp("http://127.0.0.1:4096".into())
        );
        assert_eq!(
            parse_local_endpoint("http://[::1]:8080/wake").unwrap(),
            LocalEndpoint::LoopbackHttp("http://[::1]:8080/wake".into())
        );
        assert_eq!(
            parse_local_endpoint("ws://localhost:9001").unwrap(),
            LocalEndpoint::LoopbackWs("ws://localhost:9001".into())
        );
    }

    #[test]
    fn should_reject_remote_hosts_ssrf_and_invalid_schemes() {
        assert!(parse_local_endpoint("http://169.254.169.254/latest/meta-data").is_err());
        assert!(parse_local_endpoint("http://192.168.1.10:8080").is_err());
        assert!(parse_local_endpoint("https://example.com/wake").is_err());
        assert!(parse_local_endpoint("ws://evil.com:9000").is_err());
        assert!(parse_local_endpoint("http://127.0.0.1@evil.com/wake").is_err());
        assert!(parse_local_endpoint("unix://relative/path.sock").is_err());
    }
}

use crate::cli::client::*;

pub fn run(addr: &str, token: Option<String>) {
    let client = DaemonClient::new(addr, token);
    match client.journal_verify() {
        Ok(resp) => {
            print!("{}", format_audit(&resp));
            if !resp.chain_intact {
                std::process::exit(1);
            }
        }
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(1);
        }
    }
}

pub fn format_audit(resp: &VerifyResponse) -> String {
    if let Some(ref msg) = resp.message {
        return format!("{msg}\n");
    }
    if resp.chain_intact {
        format!(
            "Hash chain: intact\nEntries verified: {}\n",
            resp.entries_checked
        )
    } else {
        format!(
            "Hash chain: BROKEN\n{}\n",
            resp.error.as_deref().unwrap_or("unknown error")
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::client::VerifyResponse;

    #[test]
    fn test_format_intact() {
        let resp = VerifyResponse {
            entries_checked: 512,
            chain_intact: true,
            error: None,
            message: None,
        };
        let out = format_audit(&resp);
        assert!(out.contains("intact"));
        assert!(out.contains("512"));
    }

    #[test]
    fn test_format_broken() {
        let resp = VerifyResponse {
            entries_checked: 346,
            chain_intact: false,
            error: Some("chain broken at entry 347".into()),
            message: None,
        };
        let out = format_audit(&resp);
        assert!(out.contains("BROKEN"));
        assert!(out.contains("chain broken at entry 347"));
    }

    #[test]
    fn test_format_durability_disabled() {
        let resp = VerifyResponse {
            entries_checked: 0,
            chain_intact: true,
            error: None,
            message: Some("durability is not enabled; verification skipped".into()),
        };
        let out = format_audit(&resp);
        assert!(out.contains("not enabled"));
    }
}

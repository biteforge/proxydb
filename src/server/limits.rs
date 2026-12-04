//! Callers that may write only some tables (works-storefront
//! docs/plan/web-builder-to-nine.md N7.1).
//!
//! `PROXYDB_LIMITED_CLIENTS` names a caller (its certificate's first URI SAN,
//! as for `PROXYDB_ADMIN_CLIENTS`) and the tables it may write:
//!
//! ```text
//! PROXYDB_LIMITED_CLIENTS="spiffe://worksh.io/works-storefront=txn_orders,txn_order_items,bld_poll_*"
//! ```
//!
//! Several callers are separated by `;`. A name ending in `*` is a prefix.
//! For a limited caller every statement is looked at, whichever method
//! carries it (a write can ride `execute_query` as `INSERT … RETURNING`):
//! a write to a table not on its list is refused, and so is anything that is
//! not plain data (`CREATE`, `DROP`, `ALTER`, `PRAGMA`, `ATTACH`, …), a
//! script, and provisioning a tenant. Reads are not limited.
//!
//! `PROXYDB_LIMITS_MODE=report` logs what would have been refused and lets
//! it through: how a new list is checked against real traffic before it is
//! enforced. Any other value, or none, enforces.
//!
//! What it does not see: writes a trigger makes (the ledger's), which follow
//! from a write that was allowed.

use std::collections::HashMap;

/// Who is limited, to what, and whether refusals are only reported.
#[derive(Debug, Clone, Default)]
pub struct WriteLimits {
    pub clients: HashMap<String, Vec<String>>,
    pub report_only: bool,
}

impl WriteLimits {
    /// Parses `PROXYDB_LIMITED_CLIENTS` and `PROXYDB_LIMITS_MODE`.
    pub fn parse(clients: &str, mode: &str) -> Result<Self, String> {
        let mut out = HashMap::new();
        for entry in clients.split(';').map(str::trim).filter(|e| !e.is_empty()) {
            let (who, tables) = entry.split_once('=').ok_or_else(|| format!("PROXYDB_LIMITED_CLIENTS: `{entry}` has no `=`"))?;
            let tables: Vec<String> = tables.split(',').map(|t| t.trim().to_ascii_lowercase()).filter(|t| !t.is_empty()).collect();
            if who.trim().is_empty() || tables.is_empty() {
                return Err(format!("PROXYDB_LIMITED_CLIENTS: `{entry}` needs a caller and at least one table"));
            }
            out.insert(who.trim().to_string(), tables);
        }
        Ok(WriteLimits { clients: out, report_only: mode.trim().eq_ignore_ascii_case("report") })
    }

    /// The tables `caller` may write, or `None` when it is not limited.
    pub fn for_caller(&self, caller: Option<&str>) -> Option<&[String]> {
        caller.and_then(|c| self.clients.get(c)).map(Vec::as_slice)
    }
}

/// Why a limited caller may not run `sql`, or `None` when it may.
pub fn refusal(allowed: &[String], sql: &str) -> Option<String> {
    let targets = match write_targets(sql) {
        Ok(t) => t,
        Err(word) => return Some(format!("`{word}` is not allowed for this client")),
    };
    targets
        .into_iter()
        .find(|t| !allowed.iter().any(|a| a.strip_suffix('*').map_or(a == t, |p| t.starts_with(p))))
        .map(|t| format!("this client may not write `{t}`"))
}

/// The tables `sql` writes, lowercased; `Err(word)` for a statement that is
/// not plain data (DDL, PRAGMA, ATTACH, …).
pub fn write_targets(sql: &str) -> Result<Vec<String>, String> {
    let words = words(sql);
    let mut out = Vec::new();
    let mut statement_start = true;
    let mut i = 0;
    while i < words.len() {
        let w = words[i].as_str();
        if w == ";" {
            statement_start = true;
            i += 1;
            continue;
        }
        if statement_start {
            statement_start = false;
            if matches!(
                w,
                "create" | "drop" | "alter" | "pragma" | "attach" | "detach" | "vacuum" | "reindex" | "analyze" | "grant" | "revoke" | "truncate" | "copy" | "set" | "reset" | "do" | "call" | "lock" | "comment" | "security" | "load" | "listen" | "notify"
            ) {
                return Err(w.to_ascii_uppercase());
            }
        }
        // INSERT [OR x] INTO t | REPLACE INTO t | UPDATE [OR x] t | DELETE FROM t
        let mut j = i + 1;
        let target = match w {
            "insert" | "update" => {
                if words.get(j).map(String::as_str) == Some("or") {
                    j += 2;
                }
                if w == "insert" {
                    (words.get(j).map(String::as_str) == Some("into")).then(|| j + 1)
                } else {
                    Some(j)
                }
            }
            "replace" => (words.get(j).map(String::as_str) == Some("into")).then(|| j + 1),
            "delete" => (words.get(j).map(String::as_str) == Some("from")).then(|| j + 1),
            _ => None,
        };
        if let Some(k) = target {
            // `DO UPDATE SET` and `FOR UPDATE` name no table.
            if let Some(name) = words.get(k).filter(|n| is_name(n) && !matches!(n.as_str(), "set" | "of" | "nowait" | "skip")) {
                let bare = name.rsplit('.').next().unwrap_or(name).to_string();
                out.push(bare);
            }
        }
        i += 1;
    }
    Ok(out)
}

fn is_name(w: &str) -> bool {
    w.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_') && w.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
}

/// Lowercased words and `;`, with string literals, quoted names' quotes,
/// and comments taken out.
fn words(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let chars: Vec<char> = sql.chars().collect();
    let flush = |cur: &mut String, out: &mut Vec<String>| {
        if !cur.is_empty() {
            out.push(cur.to_ascii_lowercase());
            cur.clear();
        }
    };
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        match c {
            '\'' => {
                flush(&mut cur, &mut out);
                i += 1;
                while i < chars.len() {
                    if chars[i] == '\'' {
                        if chars.get(i + 1) == Some(&'\'') {
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
            }
            '"' | '`' | '[' => {
                let close = if c == '[' { ']' } else { c };
                i += 1;
                while i < chars.len() && chars[i] != close {
                    cur.push(chars[i]);
                    i += 1;
                }
            }
            '-' if chars.get(i + 1) == Some(&'-') => {
                flush(&mut cur, &mut out);
                while i < chars.len() && chars[i] != '\n' {
                    i += 1;
                }
            }
            '/' if chars.get(i + 1) == Some(&'*') => {
                flush(&mut cur, &mut out);
                i += 2;
                while i + 1 < chars.len() && !(chars[i] == '*' && chars[i + 1] == '/') {
                    i += 1;
                }
                i += 1;
            }
            ';' => {
                flush(&mut cur, &mut out);
                out.push(";".into());
            }
            c if c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '$' => cur.push(c),
            _ => flush(&mut cur, &mut out),
        }
        i += 1;
    }
    flush(&mut cur, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allowed() -> Vec<String> {
        vec!["txn_orders".into(), "stk_reservations".into(), "bld_poll_*".into()]
    }

    #[test]
    fn finds_what_a_statement_writes() {
        assert_eq!(write_targets("SELECT * FROM txn_orders").unwrap(), Vec::<String>::new());
        assert_eq!(write_targets("insert into TXN_ORDERS (id) values (?)").unwrap(), vec!["txn_orders"]);
        assert_eq!(write_targets("INSERT OR IGNORE INTO \"stk_reservations\" VALUES (1)").unwrap(), vec!["stk_reservations"]);
        assert_eq!(write_targets("UPDATE OR ROLLBACK t SET a = 1").unwrap(), vec!["t"]);
        assert_eq!(write_targets("DELETE FROM main.acc_journal_lines WHERE id = ?").unwrap(), vec!["acc_journal_lines"]);
        assert_eq!(
            write_targets("INSERT INTO a (k) VALUES (1) ON CONFLICT (k) DO UPDATE SET v = 2").unwrap(),
            vec!["a"],
            "DO UPDATE names no table"
        );
        assert_eq!(write_targets("SELECT id FROM t FOR UPDATE").unwrap(), Vec::<String>::new());
        assert_eq!(
            write_targets("WITH x AS (SELECT 1) UPDATE stf_staff SET role = 'owner'").unwrap(),
            vec!["stf_staff"],
            "a write inside WITH"
        );
        assert_eq!(write_targets("SELECT 'DELETE FROM stf_staff' -- UPDATE stf_staff\n").unwrap(), Vec::<String>::new());
        assert_eq!(write_targets("SELECT 1; DELETE FROM stf_staff").unwrap(), vec!["stf_staff"]);
        assert_eq!(write_targets("DROP TABLE txn_orders").unwrap_err(), "DROP");
        assert_eq!(write_targets("select 1; pragma writable_schema = 1").unwrap_err(), "PRAGMA");
        assert_eq!(write_targets("  /* c */ ATTACH 'x.db' AS y").unwrap_err(), "ATTACH");
    }

    #[test]
    fn a_limited_client_writes_only_its_tables() {
        let a = allowed();
        assert_eq!(refusal(&a, "INSERT INTO txn_orders (id) VALUES (?)"), None);
        assert_eq!(refusal(&a, "INSERT INTO bld_poll_votes (id) VALUES (?)"), None, "a prefix");
        assert_eq!(refusal(&a, "SELECT * FROM stf_staff"), None, "reads are not limited");
        assert!(refusal(&a, "UPDATE stf_staff SET password_hash = ?").unwrap().contains("stf_staff"));
        assert!(refusal(&a, "INSERT INTO bld_pollx (id) VALUES (1)").is_some(), "the prefix is bld_poll_, underscore included");
        assert!(refusal(&a, "INSERT INTO bld_polls (id) VALUES (1)").is_some());
        assert!(refusal(&a, "CREATE TABLE z (a)").is_some());
    }

    #[test]
    fn the_setting_is_read_strictly() {
        let l = WriteLimits::parse("spiffe://w/shop = txn_orders, bld_poll_* ; spiffe://w/x=a", "report").unwrap();
        assert_eq!(l.for_caller(Some("spiffe://w/shop")).unwrap(), ["txn_orders", "bld_poll_*"]);
        assert!(l.for_caller(Some("spiffe://w/server")).is_none());
        assert!(l.for_caller(None).is_none());
        assert!(l.report_only);
        assert!(!WriteLimits::parse("", "").unwrap().report_only);
        assert!(WriteLimits::parse("spiffe://w/shop", "").is_err());
        assert!(WriteLimits::parse("spiffe://w/shop=", "").is_err());
    }
}

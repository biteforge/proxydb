// ---------------------------------------------------------
// SQLite → Postgres SQL bridge (docs/plan/postgres.md §5)
// ---------------------------------------------------------
// works-core still sends SQLite-flavoured SQL. The placeholder rewrite is
// permanent: works-core will keep writing `?`. Every other rule is a bridge
// that shrinks as works-core moves to portable SQL, counted per rule
// (`proxydb_translate_total{rule}`) so the counters show what is left.
//
// Rules only ever touch *code*: string literals, quoted identifiers and
// comments pass through untouched, so a `?` or an `IFNULL` inside a literal
// is never rewritten.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Code,
    // '…' strings, "…" identifiers, comments, $tag$…$tag$ bodies.
    Opaque,
}

// Splits SQL into alternating code and opaque spans, in order.
fn spans(sql: &str) -> Vec<(Kind, &str)> {
    let b = sql.as_bytes();
    let mut out = Vec::new();
    let (mut i, mut start) = (0, 0);
    while i < b.len() {
        let opaque_end = match b[i] {
            b'\'' | b'"' => {
                // A doubled quote inside is an escaped quote, not the end.
                let q = b[i];
                let mut j = i + 1;
                loop {
                    match b.get(j) {
                        None => break b.len(),
                        Some(&c) if c == q && b.get(j + 1) == Some(&q) => j += 2,
                        Some(&c) if c == q => break j + 1,
                        _ => j += 1,
                    }
                }
            }
            b'-' if b.get(i + 1) == Some(&b'-') => sql[i..].find('\n').map_or(b.len(), |n| i + n),
            b'/' if b.get(i + 1) == Some(&b'*') => sql[i + 2..].find("*/").map_or(b.len(), |n| i + 2 + n + 2),
            b'$' => match dollar_tag(&sql[i..]) {
                Some(tag) => sql[i + tag.len()..].find(tag).map_or(b.len(), |n| i + tag.len() + n + tag.len()),
                None => {
                    i += 1;
                    continue;
                }
            },
            _ => {
                i += 1;
                continue;
            }
        };
        if start < i {
            out.push((Kind::Code, &sql[start..i]));
        }
        out.push((Kind::Opaque, &sql[i..opaque_end]));
        i = opaque_end;
        start = i;
    }
    if start < b.len() {
        out.push((Kind::Code, &sql[start..]));
    }
    out
}

// `$$` or `$tag$` opening a dollar-quoted body; not `$1`.
fn dollar_tag(s: &str) -> Option<&str> {
    let rest = &s[1..];
    let end = rest.find('$')?;
    let tag = &rest[..end];
    if tag.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') && !tag.starts_with(|c: char| c.is_ascii_digit()) {
        Some(&s[..end + 2])
    } else {
        None
    }
}

/// `?` → `$1, $2, …` in order; SQLite's `?NNN` keeps its number. Returns the
/// SQL unchanged when it has no placeholder.
pub(crate) fn placeholders(sql: &str) -> String {
    if !sql.contains('?') {
        return sql.to_string();
    }
    let mut out = String::with_capacity(sql.len() + 8);
    let mut n = 0;
    for (kind, text) in spans(sql) {
        if kind == Kind::Opaque {
            out.push_str(text);
            continue;
        }
        let mut chars = text.char_indices().peekable();
        while let Some((_, c)) = chars.next() {
            if c != '?' {
                out.push(c);
                continue;
            }
            let mut digits = String::new();
            while let Some(&(_, d)) = chars.peek() {
                if !d.is_ascii_digit() {
                    break;
                }
                digits.push(d);
                chars.next();
            }
            if digits.is_empty() {
                n += 1;
                out.push_str(&format!("${n}"));
            } else {
                out.push('$');
                out.push_str(&digits);
            }
        }
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tok<'a> {
    Word(&'a str),
    Space(&'a str),
    Punct(&'a str),
    // A literal, quoted identifier or comment: emitted as it is.
    Opaque(&'a str),
}

fn tokens(sql: &str) -> Vec<Tok<'_>> {
    let mut out = Vec::new();
    for (kind, text) in spans(sql) {
        if kind == Kind::Opaque {
            out.push(Tok::Opaque(text));
            continue;
        }
        let b = text.as_bytes();
        let mut i = 0;
        while i < b.len() {
            let start = i;
            let c = b[i];
            if is_word(c) {
                while i < b.len() && is_word(b[i]) {
                    i += 1;
                }
                out.push(Tok::Word(&text[start..i]));
            } else if c.is_ascii_whitespace() {
                while i < b.len() && b[i].is_ascii_whitespace() {
                    i += 1;
                }
                out.push(Tok::Space(&text[start..i]));
            } else {
                i += text[i..].chars().next().map_or(1, char::len_utf8);
                out.push(Tok::Punct(&text[start..i]));
            }
        }
    }
    out
}

// Index of the next token that is not whitespace.
fn next_solid(t: &[Tok], from: usize) -> Option<usize> {
    (from..t.len()).find(|&k| !matches!(t[k], Tok::Space(_)))
}

fn prev_solid<'a>(t: &[Tok<'a>], before: usize) -> Option<Tok<'a>> {
    (0..before).rev().map(|k| t[k]).find(|x| !matches!(x, Tok::Space(_)))
}

// The index of the `)` closing the `(` at `open`.
fn closing(t: &[Tok], open: usize) -> Option<usize> {
    let mut depth = 0i32;
    for (k, tok) in t.iter().enumerate().skip(open) {
        match tok {
            Tok::Punct("(") => depth += 1,
            Tok::Punct(")") => {
                depth -= 1;
                if depth == 0 {
                    return Some(k);
                }
            }
            _ => {}
        }
    }
    None
}

fn is_kw(tok: Tok, kw: &str) -> bool {
    matches!(tok, Tok::Word(w) if w.eq_ignore_ascii_case(kw))
}

/// SQLite's scalar functions that proxydb_fn reimplements (sql/sqlite_compat.sql).
/// Calls are schema-qualified: Postgres reads `date('…')` with one literal as
/// a cast to its own `date` type, before looking for a function.
const QUALIFIED: &[&str] = &["date", "datetime", "time", "julianday", "strftime", "unixepoch"];

fn rewrite(t: &[Tok], fired: &mut Vec<&'static str>, insert_or_ignore: &mut bool) -> String {
    let mut out = String::new();
    let mut i = 0;
    while i < t.len() {
        let tok = t[i];
        let Tok::Word(w) = tok else {
            out.push_str(match tok {
                Tok::Space(s) | Tok::Punct(s) | Tok::Opaque(s) => s,
                Tok::Word(_) => unreachable!(),
            });
            i += 1;
            continue;
        };
        let lw = w.to_ascii_lowercase();
        let after_dot = matches!(prev_solid(t, i), Some(Tok::Punct(".")));
        let call_open = next_solid(t, i + 1).filter(|&k| t[k] == Tok::Punct("("));

        // INSERT OR IGNORE INTO -> INSERT INTO … ON CONFLICT DO NOTHING
        if lw == "insert" {
            if let Some(o) = next_solid(t, i + 1).filter(|&k| is_kw(t[k], "or")) {
                if let Some(g) = next_solid(t, o + 1).filter(|&k| is_kw(t[k], "ignore")) {
                    out.push_str(w);
                    i = g + 1;
                    *insert_or_ignore = true;
                    fired.push("insert_or_ignore");
                    continue;
                }
            }
        }
        // strftime('%s', …) is epoch seconds, which SQLite uses as a number
        // (subtracted, compared); unixepoch(…) is that number as a bigint.
        if !after_dot && lw == "strftime" {
            if let Some(open) = call_open {
                let fmt = next_solid(t, open + 1);
                let comma = fmt.and_then(|f| next_solid(t, f + 1));
                if let (Some(f), Some(c)) = (fmt, comma) {
                    if t[f] == Tok::Opaque("'%s'") && t[c] == Tok::Punct(",") {
                        out.push_str("proxydb_fn.unixepoch(");
                        fired.push("strftime_epoch");
                        i = c + 1;
                        continue;
                    }
                }
            }
        }
        if !after_dot && call_open.is_some() && QUALIFIED.contains(&lw.as_str()) {
            out.push_str("proxydb_fn.");
            out.push_str(w);
            fired.push("qualify_function");
            i += 1;
            continue;
        }
        if !after_dot && call_open.is_none() && lw == "current_timestamp" {
            // Postgres's current_timestamp is a timestamptz whose text is not
            // SQLite's 'YYYY-MM-DD HH:MM:SS'.
            out.push_str("proxydb_fn.proxydb_now_text()");
            fired.push("current_timestamp");
            i += 1;
            continue;
        }
        if !after_dot && call_open.is_none() && lw == "current_date" {
            out.push_str("proxydb_fn.date('now')");
            fired.push("current_timestamp");
            i += 1;
            continue;
        }
        // SQLite's `a IS b` compares any two values, NULL as a value;
        // Postgres's IS takes only NULL/TRUE/FALSE/UNKNOWN.
        if lw == "is" {
            let mut k = next_solid(t, i + 1);
            let negated = k.is_some_and(|k| is_kw(t[k], "not"));
            if negated {
                k = next_solid(t, k.unwrap() + 1);
            }
            let keeps = k.is_none_or(|k| {
                ["null", "true", "false", "unknown", "distinct", "of", "json", "document", "normalized"]
                    .iter()
                    .any(|kw| is_kw(t[k], kw))
            });
            if !keeps {
                out.push_str(if negated { "IS DISTINCT FROM" } else { "IS NOT DISTINCT FROM" });
                fired.push("is_comparison");
                i = k.unwrap();
                // Keep the space before the operand.
                if let Some(Tok::Space(sp)) = t.get(i - 1) {
                    out.push_str(sp);
                }
                continue;
            }
        }
        if lw == "cast" {
            if let Some(open) = call_open {
                if let Some(close) = closing(t, open) {
                    // The last `AS` at the top level of the parentheses.
                    let mut depth = 0;
                    let mut as_at = None;
                    for k in open + 1..close {
                        match t[k] {
                            Tok::Punct("(") => depth += 1,
                            Tok::Punct(")") => depth -= 1,
                            x if depth == 0 && is_kw(x, "as") => as_at = Some(k),
                            _ => {}
                        }
                    }
                    if let Some(as_at) = as_at {
                        let expr = rewrite(&t[open + 1..as_at], fired, insert_or_ignore);
                        let expr = expr.trim();
                        let ty: String = t[as_at + 1..close]
                            .iter()
                            .map(|x| match x {
                                Tok::Word(s) | Tok::Space(s) | Tok::Punct(s) | Tok::Opaque(s) => *s,
                            })
                            .collect();
                        let base = ty.trim().split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("").to_ascii_lowercase();
                        match base.as_str() {
                            // SQLite truncates (and reads text's leading integer);
                            // Postgres would round.
                            "integer" | "int" | "bigint" => {
                                out.push_str(&format!("proxydb_fn.sqlite_int({expr})"));
                                fired.push("cast_integer");
                            }
                            // Postgres's REAL is a 4-byte float.
                            "real" | "float" | "double" => {
                                out.push_str(&format!("CAST({expr} AS double precision)"));
                                fired.push("cast_real");
                            }
                            _ => out.push_str(&format!("CAST({expr} AS{ty})")),
                        }
                        i = close + 1;
                        continue;
                    }
                }
            }
        }
        out.push_str(w);
        i += 1;
    }
    out
}

/// The bridge rules. Returns the rewritten SQL and the names of the rules
/// that fired, once each, for the metric.
pub(crate) fn bridge(sql: &str) -> (String, Vec<&'static str>) {
    let t = tokens(sql);
    let mut fired = Vec::new();
    let mut insert_or_ignore = false;
    let mut out = rewrite(&t, &mut fired, &mut insert_or_ignore);
    fired.sort_unstable();
    fired.dedup();
    if insert_or_ignore {
        // `ON CONFLICT DO NOTHING` goes at the end of the statement, before
        // a trailing semicolon.
        let trimmed = out.trim_end();
        let body = trimmed.strip_suffix(';').unwrap_or(trimmed).trim_end();
        out = format!("{body} ON CONFLICT DO NOTHING");
    }
    (out, fired)
}

/// The bridge rules applied statement by statement to a multi-statement
/// script, since some rules (ON CONFLICT DO NOTHING) end a statement.
pub(crate) fn bridge_script(sql: &str) -> String {
    let mut statements = Vec::new();
    let mut current = String::new();
    for (kind, text) in spans(sql) {
        if kind == Kind::Opaque {
            current.push_str(text);
            continue;
        }
        let mut parts = text.split(';').peekable();
        while let Some(part) = parts.next() {
            current.push_str(part);
            if parts.peek().is_some() {
                statements.push(std::mem::take(&mut current));
            }
        }
    }
    statements.push(current);
    statements
        .iter()
        .filter(|s| !s.trim().is_empty())
        .map(|s| bridge(s).0)
        .collect::<Vec<_>>()
        .join(";\n")
}

fn is_word(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_'
}


// Whether `execute_query` SQL only reads: its first keyword, past comments
// and whitespace, is SELECT, WITH or VALUES (§4's non-SELECT guard).
pub(crate) fn reads_only(sql: &str) -> bool {
    let mut rest = sql.trim_start();
    loop {
        if let Some(r) = rest.strip_prefix("--") {
            rest = r.split_once('\n').map_or("", |(_, r)| r).trim_start();
        } else if let Some(r) = rest.strip_prefix("/*") {
            rest = r.split_once("*/").map_or("", |(_, r)| r).trim_start();
        } else {
            break;
        }
    }
    let word: String = rest.chars().take_while(|c| c.is_ascii_alphabetic()).collect::<String>().to_ascii_uppercase();
    matches!(word.as_str(), "SELECT" | "WITH" | "VALUES")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_placeholders_in_order() {
        assert_eq!(placeholders("SELECT * FROM t WHERE a = ? AND b = ?"), "SELECT * FROM t WHERE a = $1 AND b = $2");
    }

    #[test]
    fn leaves_placeholders_in_literals_and_comments_alone() {
        assert_eq!(
            placeholders("SELECT '?', \"a?\", x -- ?\n FROM t /* ? */ WHERE y = ?"),
            "SELECT '?', \"a?\", x -- ?\n FROM t /* ? */ WHERE y = $1"
        );
        assert_eq!(placeholders("SELECT 'it''s ?' , ?"), "SELECT 'it''s ?' , $1");
    }

    #[test]
    fn keeps_numbered_placeholders_and_dollar_bodies() {
        assert_eq!(placeholders("SELECT ?2, ?1"), "SELECT $2, $1");
        assert_eq!(placeholders("SELECT $$ ? $$, ?"), "SELECT $$ ? $$, $1");
    }

    #[test]
    fn sqlite_functions_are_qualified_outside_literals() {
        let (sql, fired) = bridge("SELECT date('now', '-7 days'), 'date(x)', t.date, julianday (d) FROM t WHERE date >= date(?)");
        assert_eq!(
            sql,
            "SELECT proxydb_fn.date('now', '-7 days'), 'date(x)', t.date, proxydb_fn.julianday (d) FROM t WHERE date >= proxydb_fn.date(?)"
        );
        assert_eq!(fired, vec!["qualify_function"]);
    }

    #[test]
    fn current_timestamp_reads_as_sqlite_text() {
        let (sql, _) = bridge("UPDATE t SET updated_at = CURRENT_TIMESTAMP, d = current_date WHERE x = 'current_timestamp'");
        assert_eq!(
            sql,
            "UPDATE t SET updated_at = proxydb_fn.proxydb_now_text(), d = proxydb_fn.date('now') WHERE x = 'current_timestamp'"
        );
    }

    #[test]
    fn casts_truncate_like_sqlite_and_real_is_a_double() {
        let (sql, fired) = bridge("SELECT CAST((julianday(a) - julianday('now')) * 1440 + 0.999 AS INTEGER), CAST(x AS REAL), CAST(y AS TEXT)");
        assert_eq!(
            sql,
            "SELECT proxydb_fn.sqlite_int((proxydb_fn.julianday(a) - proxydb_fn.julianday('now')) * 1440 + 0.999), CAST(x AS double precision), CAST(y AS TEXT)"
        );
        assert_eq!(fired, vec!["cast_integer", "cast_real", "qualify_function"]);
        // Nested, and an AS inside a subquery does not confuse it.
        let (sql, _) = bridge("SELECT CAST(CAST(s AS REAL) AS INT), CAST((SELECT v AS w FROM t) AS INTEGER)");
        assert_eq!(sql, "SELECT proxydb_fn.sqlite_int(CAST(s AS double precision)), proxydb_fn.sqlite_int((SELECT v AS w FROM t))");
    }

    #[test]
    fn insert_or_ignore_becomes_on_conflict_do_nothing() {
        let (sql, fired) = bridge("INSERT OR IGNORE INTO t (a) VALUES (?);");
        assert_eq!(sql, "INSERT INTO t (a) VALUES (?) ON CONFLICT DO NOTHING");
        assert_eq!(fired, vec!["insert_or_ignore"]);
    }

    #[test]
    fn is_compares_values_as_sqlite_does() {
        let (sql, fired) = bridge("SELECT 1 FROM t WHERE a IS ? AND b IS NOT c AND d IS NULL AND e IS NOT NULL AND f IS TRUE");
        assert_eq!(
            sql,
            "SELECT 1 FROM t WHERE a IS NOT DISTINCT FROM ? AND b IS DISTINCT FROM c AND d IS NULL AND e IS NOT NULL AND f IS TRUE"
        );
        assert_eq!(fired, vec!["is_comparison"]);
    }

    #[test]
    fn epoch_strftime_is_a_number() {
        let (sql, _) = bridge("SELECT (strftime('%s', 'now') - strftime('%s', last_seen_at)) <= ?, strftime('%Y', d)");
        assert_eq!(sql, "SELECT (proxydb_fn.unixepoch( 'now') - proxydb_fn.unixepoch( last_seen_at)) <= ?, proxydb_fn.strftime('%Y', d)");
    }

    #[test]
    fn whole_words_only() {
        let (sql, fired) = bridge("SELECT mydate(a), date_col FROM insert_or_ignore_log");
        assert_eq!(sql, "SELECT mydate(a), date_col FROM insert_or_ignore_log");
        assert!(fired.is_empty());
    }
}

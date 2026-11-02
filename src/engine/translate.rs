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

/// The bridge rules. Each returns the rewritten SQL and the names of the
/// rules that fired, for the metric.
pub(crate) fn bridge(sql: &str) -> (String, Vec<&'static str>) {
    let mut fired = Vec::new();
    let mut out = String::with_capacity(sql.len() + 24);
    let mut insert_or_ignore = false;
    for (kind, text) in spans(sql) {
        if kind == Kind::Opaque {
            out.push_str(text);
            continue;
        }
        let mut t = text.to_string();
        if let Some(r) = replace_words(&t, &["IFNULL", "("], "COALESCE(") {
            t = r;
            fired.push("ifnull");
        }
        if let Some(r) = replace_words(&t, &["INSERT", "OR", "IGNORE", "INTO"], "INSERT INTO") {
            t = r;
            insert_or_ignore = true;
            fired.push("insert_or_ignore");
        }
        out.push_str(&t);
    }
    // Once per statement, however many spans a rule fired in.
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

// Replaces every occurrence of the word sequence `words` (case-insensitive,
// any whitespace between words, whole words only) with `with`. `None` when
// nothing matched.
fn replace_words(text: &str, words: &[&str], with: &str) -> Option<String> {
    let lower = text.to_ascii_lowercase();
    let mut out = String::new();
    let mut i = 0;
    let mut hit = false;
    'scan: while i < text.len() {
        let at_word_start = i == 0 || !is_word(text.as_bytes()[i - 1]);
        if at_word_start {
            let mut j = i;
            for (k, w) in words.iter().enumerate() {
                if k > 0 {
                    let ws = text[j..].len() - text[j..].trim_start().len();
                    if ws == 0 && is_word(w.as_bytes()[0]) {
                        out.push_str(&text[i..i + 1]);
                        i += 1;
                        continue 'scan;
                    }
                    j += ws;
                }
                let wl = w.to_ascii_lowercase();
                let ends_word = !is_word(wl.as_bytes()[wl.len() - 1]) || text.as_bytes().get(j + wl.len()).is_none_or(|c| !is_word(*c));
                if !lower[j..].starts_with(&wl) || !ends_word {
                    let next = text[i..].chars().next().map_or(1, char::len_utf8);
                    out.push_str(&text[i..i + next]);
                    i += next;
                    continue 'scan;
                }
                j += wl.len();
            }
            out.push_str(with);
            i = j;
            hit = true;
        } else {
            let next = text[i..].chars().next().map_or(1, char::len_utf8);
            out.push_str(&text[i..i + next]);
            i += next;
        }
    }
    hit.then_some(out)
}

fn is_word(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_'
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
    fn ifnull_becomes_coalesce_outside_literals() {
        let (sql, fired) = bridge("SELECT IFNULL(a, 0), 'IFNULL(x)', ifnull (b,1) FROM t");
        assert_eq!(sql, "SELECT COALESCE(a, 0), 'IFNULL(x)', COALESCE(b,1) FROM t");
        assert_eq!(fired, vec!["ifnull"]);
    }

    #[test]
    fn insert_or_ignore_becomes_on_conflict_do_nothing() {
        let (sql, fired) = bridge("INSERT OR IGNORE INTO t (a) VALUES (?);");
        assert_eq!(sql, "INSERT INTO t (a) VALUES (?) ON CONFLICT DO NOTHING");
        assert_eq!(fired, vec!["insert_or_ignore"]);
    }

    #[test]
    fn whole_words_only() {
        let (sql, fired) = bridge("SELECT myifnull(a) FROM insert_or_ignore_log");
        assert_eq!(sql, "SELECT myifnull(a) FROM insert_or_ignore_log");
        assert!(fired.is_empty());
    }
}

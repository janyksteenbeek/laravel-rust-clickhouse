//! SQL text: quoting identifiers, splitting a migration into statements, and reducing a
//! statement to what's safe to put in a log line.

use crate::error::{Error, Result};

/// Quotes one identifier, such as a column or a table, so it can't be read as anything else.
///
/// ```
/// use laravel_rust_clickhouse::sql::identifier;
///
/// assert_eq!(identifier("posted_at").unwrap(), "`posted_at`");
/// assert_eq!(identifier("odd`name").unwrap(), "`odd\\`name`");
/// assert!(identifier("").is_err());
/// ```
///
/// # Errors
///
/// Fails when the identifier is empty or contains a control character.
pub fn identifier(name: &str) -> Result<String> {
    if name.is_empty() {
        return Err(Error::statement("an identifier is empty"));
    }
    if name.chars().any(char::is_control) {
        return Err(Error::statement(
            "an identifier contains a control character",
        ));
    }

    let mut quoted = String::with_capacity(name.len() + 2);
    quoted.push('`');
    for character in name.chars() {
        if matches!(character, '`' | '\\') {
            quoted.push('\\');
        }
        quoted.push(character);
    }
    quoted.push('`');

    Ok(quoted)
}

/// Quotes a dotted path, such as `ledger.entries` or `e.amount`, one segment at a time.
///
/// ```
/// use laravel_rust_clickhouse::sql::path;
///
/// assert_eq!(path("ledger.entries").unwrap(), "`ledger`.`entries`");
/// ```
///
/// # Errors
///
/// Fails when a segment is empty or contains a control character.
pub fn path(name: &str) -> Result<String> {
    name.split('.')
        .map(identifier)
        .collect::<Result<Vec<_>>>()
        .map(|segments| segments.join("."))
}

/// One piece of a statement, as the lexer sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Segment<'a> {
    /// SQL outside any quote, comment or placeholder.
    Code(&'a str),
    /// A `'string literal'`, with its quotes.
    Literal(&'a str),
    /// A `` `quoted` `` or `"quoted"` identifier, with its quotes.
    Quoted(&'a str),
    /// A `{name:Type}` server-side parameter.
    Placeholder(&'a str),
    /// A `-- line` or `/* block */` comment.
    Comment(&'a str),
}

/// Cuts a statement into [`Segment`]s. Unterminated quotes and comments run to the end.
fn segments(sql: &str) -> Vec<Segment<'_>> {
    let bytes = sql.as_bytes();
    let mut segments = Vec::new();
    let mut code_start = 0;
    let mut index = 0;

    while index < bytes.len() {
        let end = match bytes[index] {
            quote @ (b'\'' | b'`' | b'"') => Some(quoted_end(bytes, index, quote)),
            b'-' if bytes.get(index + 1) == Some(&b'-') => Some(line_end(bytes, index)),
            b'/' if bytes.get(index + 1) == Some(&b'*') => Some(block_end(bytes, index)),
            b'{' => placeholder_end(bytes, index),
            _ => None,
        };
        let Some(end) = end else {
            index += 1;
            continue;
        };

        if code_start < index {
            segments.push(Segment::Code(&sql[code_start..index]));
        }
        let text = &sql[index..end];
        segments.push(match bytes[index] {
            b'\'' => Segment::Literal(text),
            b'`' | b'"' => Segment::Quoted(text),
            b'{' => Segment::Placeholder(text),
            _ => Segment::Comment(text),
        });
        index = end;
        code_start = end;
    }
    if code_start < bytes.len() {
        segments.push(Segment::Code(&sql[code_start..]));
    }

    segments
}

/// The index after a quoted run that starts at `start`. A backslash escapes the next byte, and a
/// doubled quote stays inside the run.
fn quoted_end(bytes: &[u8], start: usize, quote: u8) -> usize {
    let mut index = start + 1;
    while index < bytes.len() {
        match bytes[index] {
            b'\\' => index += 2,
            byte if byte == quote => {
                if bytes.get(index + 1) == Some(&quote) {
                    index += 2;
                } else {
                    return index + 1;
                }
            }
            _ => index += 1,
        }
    }

    bytes.len()
}

fn line_end(bytes: &[u8], start: usize) -> usize {
    bytes[start..]
        .iter()
        .position(|byte| *byte == b'\n')
        .map_or(bytes.len(), |offset| start + offset)
}

fn block_end(bytes: &[u8], start: usize) -> usize {
    bytes[start + 2..]
        .windows(2)
        .position(|window| window == b"*/")
        .map_or(bytes.len(), |offset| start + 2 + offset + 2)
}

/// The index after a `{name:Type}` placeholder, or `None` when the brace opens something else,
/// such as a map literal.
fn placeholder_end(bytes: &[u8], start: usize) -> Option<usize> {
    let close = start + bytes[start..].iter().position(|byte| *byte == b'}')?;
    let inner = &bytes[start + 1..close];
    let colon = inner.iter().position(|byte| *byte == b':')?;
    let name = inner[..colon].trim_ascii();
    let is_name = !name.is_empty()
        && !name[0].is_ascii_digit()
        && name
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'_');

    (is_name && !inner.contains(&b'{')).then_some(close + 1)
}

/// Splits a migration file into its statements, on the semicolons outside quotes and comments.
///
/// ClickHouse's HTTP interface runs one statement per request, so a migration with several
/// statements is sent one at a time. Statements that hold only whitespace and comments are
/// dropped, and each statement is returned without its semicolon.
///
/// ```
/// use laravel_rust_clickhouse::sql::split_statements;
///
/// let statements = split_statements(
///     "-- the ledger\nCREATE TABLE a (s String DEFAULT ';') ENGINE = Memory;\n\nDROP TABLE b;",
/// );
///
/// assert_eq!(statements.len(), 2);
/// assert!(statements[0].ends_with("ENGINE = Memory"));
/// assert_eq!(statements[1], "DROP TABLE b");
/// ```
#[must_use]
pub fn split_statements(sql: &str) -> Vec<String> {
    let mut statements = Vec::new();
    let mut current = String::new();
    let mut has_code = false;

    let mut finish = |current: &mut String, has_code: &mut bool| {
        if *has_code {
            statements.push(current.trim().to_owned());
        }
        current.clear();
        *has_code = false;
    };

    for segment in segments(sql) {
        match segment {
            Segment::Code(code) => {
                let mut parts = code.split(';');
                if let Some(first) = parts.next() {
                    has_code |= !first.trim().is_empty();
                    current.push_str(first);
                }
                for part in parts {
                    finish(&mut current, &mut has_code);
                    has_code |= !part.trim().is_empty();
                    current.push_str(part);
                }
            }
            Segment::Comment(comment) => {
                // A leading comment isn't worth sending; one inside a statement stays where it is.
                if has_code {
                    current.push_str(comment);
                }
            }
            Segment::Literal(text) | Segment::Quoted(text) | Segment::Placeholder(text) => {
                has_code = true;
                current.push_str(text);
            }
        }
    }
    finish(&mut current, &mut has_code);

    statements
}

/// Reduces a statement to what may be logged: comments are dropped, and every string and number
/// literal becomes `?`. Identifiers and `{name:Type}` placeholders stay as written.
///
/// Parameters bound with `param` never appear in a statement's text, so they aren't here either.
///
/// ```
/// use laravel_rust_clickhouse::sql::sanitize;
///
/// assert_eq!(
///     sanitize("SELECT * FROM entries WHERE iban = 'NL91ABNA0417164300' AND amount > 100.50 AND t = {t:UInt64}"),
///     "SELECT * FROM entries WHERE iban = ? AND amount > ? AND t = {t:UInt64}"
/// );
/// ```
#[must_use]
pub fn sanitize(sql: &str) -> String {
    let mut sanitized = String::with_capacity(sql.len());

    for segment in segments(sql) {
        match segment {
            Segment::Code(code) => sanitize_numbers(code, &mut sanitized),
            Segment::Literal(_) => sanitized.push('?'),
            Segment::Quoted(text) | Segment::Placeholder(text) => sanitized.push_str(text),
            Segment::Comment(_) => sanitized.push(' '),
        }
    }

    sanitized.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Copies `code`, replacing each number literal with `?`. A digit that continues a name, such as
/// the `64` of `toDecimal64`, isn't a literal.
fn sanitize_numbers(code: &str, sanitized: &mut String) {
    let bytes = code.as_bytes();
    let mut index = 0;
    let mut previous_is_word = sanitized
        .as_bytes()
        .last()
        .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_');

    while index < bytes.len() {
        let byte = bytes[index];
        if byte.is_ascii_digit() && !previous_is_word {
            while index < bytes.len()
                && (bytes[index].is_ascii_alphanumeric()
                    || bytes[index] == b'.'
                    || bytes[index] == b'_')
            {
                index += 1;
            }
            sanitized.push('?');
            previous_is_word = true;
            continue;
        }

        // `code` is valid UTF-8, and only ASCII bytes are inspected, so copy whole characters.
        let character_end = (index + 1..=bytes.len())
            .find(|end| code.is_char_boundary(*end))
            .unwrap_or(bytes.len());
        sanitized.push_str(&code[index..character_end]);
        previous_is_word = byte.is_ascii_alphanumeric() || byte == b'_';
        index = character_end;
    }
}

/// A statement's operation, such as `SELECT`, and the table it names first, if any. This is what
/// a span is named by, as in `SELECT entries`.
#[must_use]
pub fn summarize(sql: &str) -> (String, Option<String>) {
    // Quoted names are unquoted in place, so `` `ledger`.`entries` `` reads as one word.
    let mut text = String::new();
    for segment in segments(sql) {
        match segment {
            Segment::Code(code) => text.push_str(code),
            Segment::Quoted(name) => {
                text.push_str(name.trim_matches(|character| character == '`' || character == '"'));
            }
            Segment::Literal(_) => text.push('?'),
            Segment::Placeholder(_) | Segment::Comment(_) => text.push(' '),
        }
        if text.len() > 2_048 {
            break;
        }
    }
    let words: Vec<&str> = text
        .split(|character: char| {
            character.is_whitespace() || matches!(character, '(' | ')' | ',' | ';')
        })
        .filter(|word| !word.is_empty())
        .take(64)
        .collect();

    let Some(operation) = words.first().map(|word| word.to_ascii_uppercase()) else {
        return (String::new(), None);
    };

    let keyword = match operation.as_str() {
        "SELECT" | "WITH" | "DELETE" => "FROM",
        "INSERT" => "INTO",
        "CREATE" | "ALTER" | "DROP" | "TRUNCATE" | "OPTIMIZE" | "RENAME" | "EXCHANGE" => "TABLE",
        _ => return (operation, None),
    };
    let target = words
        .iter()
        .position(|word| word.eq_ignore_ascii_case(keyword))
        .and_then(|position| {
            words[position + 1..].iter().find(|word| {
                !["IF", "NOT", "EXISTS", "TEMPORARY"]
                    .iter()
                    .any(|skip| word.eq_ignore_ascii_case(skip))
            })
        })
        .filter(|word| {
            word.chars()
                .all(|character| character.is_alphanumeric() || matches!(character, '_' | '.'))
        })
        .map(|word| (*word).to_owned());

    (operation, target)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_are_quoted_and_escaped() {
        assert_eq!(identifier("amount").unwrap(), "`amount`");
        assert_eq!(
            identifier("a`; DROP TABLE x --").unwrap(),
            "`a\\`; DROP TABLE x --`"
        );
        assert_eq!(identifier("back\\slash").unwrap(), "`back\\\\slash`");
        assert_eq!(path("db.table").unwrap(), "`db`.`table`");
        assert!(path("db..table").is_err());
        assert!(identifier("new\nline").is_err());
    }

    #[test]
    fn statements_split_on_semicolons_outside_quotes_and_comments() {
        let sql = "
            -- Leading comment; with a semicolon.
            CREATE TABLE a (s String DEFAULT 'x;y', `we;ird` UInt8) ENGINE = MergeTree ORDER BY s; /* block; */
            INSERT INTO a VALUES ('it''s; fine', 1);
            ;
            SELECT {p:String} -- trailing; comment
        ";
        let statements = split_statements(sql);

        assert_eq!(statements.len(), 3);
        assert!(statements[0].starts_with("CREATE TABLE a"));
        assert!(statements[0].contains("'x;y'"));
        assert!(statements[0].contains("`we;ird`"));
        assert_eq!(statements[1], "INSERT INTO a VALUES ('it''s; fine', 1)");
        assert!(statements[2].starts_with("SELECT {p:String}"));
        assert!(split_statements("  -- nothing here\n /* at all */ ;; ").is_empty());
    }

    #[test]
    fn sanitizing_removes_literals_and_keeps_names_and_placeholders() {
        assert_eq!(
            sanitize(
                "SELECT toDecimal64(amount, 4), 'secret' FROM t1 WHERE id = 42 AND x = {x:Decimal(18, 4)} -- note 7"
            ),
            "SELECT toDecimal64(amount, ?), ? FROM t1 WHERE id = ? AND x = {x:Decimal(18, 4)}"
        );
        assert_eq!(
            sanitize("SELECT `col 1`, \"col'2\" FROM t WHERE s = 'a\\'b' LIMIT 10"),
            "SELECT `col 1`, \"col'2\" FROM t WHERE s = ? LIMIT ?"
        );
        assert_eq!(sanitize("SELECT 1.5e3, 0x1F, -3"), "SELECT ?, ?, -?");
    }

    #[test]
    fn a_brace_that_isn_t_a_placeholder_is_code() {
        assert_eq!(sanitize("SELECT {'a': 1}"), "SELECT {?: ?}");
        assert_eq!(sanitize("SELECT {tenant:UInt64}"), "SELECT {tenant:UInt64}");
    }

    #[test]
    fn statements_are_summarized_by_operation_and_table() {
        assert_eq!(
            summarize("SELECT a FROM ledger.entries WHERE x = 'FROM y'"),
            ("SELECT".into(), Some("ledger.entries".into()))
        );
        assert_eq!(
            summarize("select count() from `entries` final"),
            ("SELECT".into(), Some("entries".into()))
        );
        assert_eq!(
            summarize("CREATE TABLE IF NOT EXISTS `ledger`.`entries` (a UInt8) ENGINE = Memory"),
            ("CREATE".into(), Some("ledger.entries".into()))
        );
        assert_eq!(
            summarize("INSERT INTO entries (a) VALUES"),
            ("INSERT".into(), Some("entries".into()))
        );
        assert_eq!(
            summarize("KILL QUERY WHERE query_id = 'x'"),
            ("KILL".into(), None)
        );
        assert_eq!(summarize("SELECT 1"), ("SELECT".into(), None));
        assert_eq!(summarize("  "), (String::new(), None));
    }
}

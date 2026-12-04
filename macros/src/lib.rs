//! The `migrations!` macro of `laravel-rust-clickhouse`.
//!
//! The macro has no dependencies of its own: it reads a directory when the crate that calls it
//! compiles, and writes one `include_str!` per `.sql` file, so Cargo rebuilds when a migration
//! changes.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use proc_macro::{Delimiter, TokenStream, TokenTree};

/// Embeds a directory of versioned SQL migrations in the binary.
///
/// ```ignore
/// laravel_rust_clickhouse::migrations!(pub fn clickhouse_migrations = "database/clickhouse");
/// ```
///
/// The path is relative to the calling crate's `Cargo.toml`. Every `.sql` file directly inside
/// the directory becomes one migration, named by its file name without the extension, and they
/// run in name order. Subdirectories and files whose names start with a dot are skipped.
///
/// The macro defines the named function, which returns `laravel_rust_clickhouse::Migrations`.
#[proc_macro]
pub fn migrations(input: TokenStream) -> TokenStream {
    match expand(input) {
        Ok(code) => code.parse().expect("the generated function parses"),
        Err(message) => format!("compile_error!({message:?});")
            .parse()
            .expect("compile_error! parses"),
    }
}

fn expand(input: TokenStream) -> Result<String, String> {
    const USAGE: &str = "expected `migrations!(fn name = \"path/to/directory\")`, optionally with a visibility before `fn`";

    let mut visibility = String::new();
    let mut tokens = input.into_iter().peekable();

    // An optional `pub` or `pub(...)`.
    if let Some(TokenTree::Ident(ident)) = tokens.peek()
        && ident.to_string() == "pub"
    {
        visibility.push_str("pub");
        tokens.next();
        if let Some(TokenTree::Group(group)) = tokens.peek()
            && group.delimiter() == Delimiter::Parenthesis
        {
            visibility.push_str(&group.to_string());
            tokens.next();
        }
    }

    match tokens.next() {
        Some(TokenTree::Ident(ident)) if ident.to_string() == "fn" => {}
        _ => return Err(USAGE.into()),
    }
    let name = match tokens.next() {
        Some(TokenTree::Ident(ident)) => ident.to_string(),
        _ => return Err(USAGE.into()),
    };
    match tokens.next() {
        Some(TokenTree::Punct(punct)) if punct.as_char() == '=' => {}
        _ => return Err(USAGE.into()),
    }
    let directory = match tokens.next() {
        Some(TokenTree::Literal(literal)) => string_literal(&literal.to_string()).ok_or(USAGE)?,
        _ => return Err(USAGE.into()),
    };
    // Allow one trailing comma, nothing else.
    match (tokens.next(), tokens.next()) {
        (None, _) => {}
        (Some(TokenTree::Punct(punct)), None) if punct.as_char() == ',' => {}
        _ => return Err(USAGE.into()),
    }

    let root = std::env::var("CARGO_MANIFEST_DIR")
        .map_err(|_| "`CARGO_MANIFEST_DIR` isn't set: `migrations!` needs Cargo".to_owned())?;
    let path = Path::new(&root).join(&directory);
    let files = sql_files(&path)?;

    let mut entries = String::new();
    for (migration, file) in &files {
        let file = file
            .to_str()
            .ok_or_else(|| format!("the path `{}` isn't valid UTF-8", file.display()))?;
        let _ = write!(entries, "({migration:?}, include_str!({file:?})),");
    }

    Ok(format!(
        "{visibility} fn {name}() -> ::laravel_rust_clickhouse::Migrations {{ \
            ::laravel_rust_clickhouse::Migrations::from_embedded(&[{entries}]) \
        }}"
    ))
}

/// The value of a plain `"..."` literal without escapes, which is all a directory path needs.
fn string_literal(literal: &str) -> Option<String> {
    let inner = literal.strip_prefix('"')?.strip_suffix('"')?;
    (!inner.contains('\\') && !inner.is_empty()).then(|| inner.to_owned())
}

/// The directory's `.sql` files as `(migration name, absolute path)`, in name order.
fn sql_files(directory: &Path) -> Result<Vec<(String, PathBuf)>, String> {
    let entries = std::fs::read_dir(directory).map_err(|error| {
        format!(
            "can't read the migrations directory `{}`: {error}",
            directory.display()
        )
    })?;

    let mut files = Vec::new();
    for entry in entries {
        let entry =
            entry.map_err(|error| format!("can't read `{}`: {error}", directory.display()))?;
        let path = entry.path();
        let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if file_name.starts_with('.') || !path.is_file() {
            continue;
        }
        let Some(migration) = file_name.strip_suffix(".sql") else {
            continue;
        };
        if migration.is_empty()
            || !migration
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || character == '_')
        {
            return Err(format!(
                "the migration `{file_name}` has a name that isn't letters, digits and underscores: rename it, \
                 such as `2026_12_01_000001_create_events.sql`"
            ));
        }
        files.push((migration.to_owned(), path));
    }
    files.sort();

    Ok(files)
}

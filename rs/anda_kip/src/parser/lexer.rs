//! The lexical layer: tokens, brackets, and the one error a parse can end in.
//!
//! KIP is predictive: the next character or keyword always decides which rule
//! applies, so a rule that has started never has to be undone. The parsers in
//! this module's siblings are plain functions built on that. Each looks at
//! what comes next, commits to one rule, and reports the first thing that rule
//! could not accept. Nothing is tried and thrown away, which is what keeps an
//! error at the place the author has to fix — and a parse free of the
//! allocations and stack frames that backtracking costs. The one ambiguity in
//! the grammar, `(` in a `FILTER`, is resolved where it occurs.
//!
//! White space and `//` comments may stand before any token. A parser is
//! called with them already skipped, and may leave them after its last token:
//! [`symbol`], [`eat`], [`list`] and [`block`] skip them on both sides.

use std::fmt;

use crate::ast::{KipValue, Number};
use crate::error::{KipError, syntax_error_at};

/// What a parser returns: the unread input and the value, or where it stopped.
pub(crate) type Parsed<'a, T> = Result<(&'a str, T), SyntaxError<'a>>;

/// Where a parse stopped, and what the grammar would have accepted there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SyntaxError<'a> {
    /// The unread input, starting at the offending token.
    pub at: &'a str,
    /// What was expected in its place.
    pub expected: Expected,
}

/// Completes the sentence "expected …" for whoever has to correct the command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Expected {
    /// A description.
    Text(&'static str),
    /// Protocol keywords, in order.
    Words(&'static [&'static str]),
    /// One punctuation character.
    Symbol(char),
    /// A `,` or the bracket that closes the list.
    CommaOr(char),
}

impl fmt::Display for Expected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Expected::Text(text) => f.write_str(text),
            Expected::Words(words) => f.write_str(&words.join(" ")),
            Expected::Symbol(c) => write!(f, "`{c}`"),
            Expected::CommaOr(c) => write!(f, "`,` or `{c}`"),
        }
    }
}

impl<'a> SyntaxError<'a> {
    /// Of two readings of one text, the one that got further explains more.
    pub(crate) fn or_further(self, other: Self) -> Self {
        if other.at.len() < self.at.len() {
            other
        } else {
            self
        }
    }

    /// The error a caller sees, located in the whole `input`.
    pub(crate) fn into_kip_error(self, input: &str) -> KipError {
        syntax_error_at(input, input.len() - self.at.len(), self.expected)
    }
}

/// The error of a parse that stopped at `at`.
pub(crate) fn stopped<'a>(at: &'a str, expected: &'static str) -> SyntaxError<'a> {
    SyntaxError {
        at,
        expected: Expected::Text(expected),
    }
}

/// Ends the parse at `at`.
pub(crate) fn fail<'a, T>(at: &'a str, expected: &'static str) -> Parsed<'a, T> {
    Err(stopped(at, expected))
}

/// Names what `input` should have started with. A rule that got past its first
/// token explains itself better than its caller can, so its error is kept.
pub(crate) fn expecting<'a, T>(
    expected: &'static str,
    input: &'a str,
    result: Parsed<'a, T>,
) -> Parsed<'a, T> {
    result.or_else(|err| {
        if err.at.len() == input.len() {
            fail(input, expected)
        } else {
            Err(err)
        }
    })
}

/// The next byte, or 0 at the end of the input.
pub(crate) fn first(input: &str) -> u8 {
    input.as_bytes().first().copied().unwrap_or(0)
}

/// Applies `f` to a parsed value.
pub(crate) fn map<'a, T, U>(result: Parsed<'a, T>, f: impl FnOnce(T) -> U) -> Parsed<'a, U> {
    result.map(|(rest, value)| (rest, f(value)))
}

// ---------------------------------------------------------------------------
// Trivia, punctuation and keywords
// ---------------------------------------------------------------------------

/// Skips white space and `//` comments.
pub(crate) fn trivia(input: &str) -> &str {
    let mut rest = input.trim_start();
    while let Some(comment) = rest.strip_prefix("//") {
        rest = match comment.find('\n') {
            Some(end) => comment[end + 1..].trim_start(),
            None => &comment[comment.len()..],
        };
    }
    rest
}

/// Reads one punctuation character.
pub(crate) fn symbol(input: &str, c: char) -> Parsed<'_, ()> {
    let at = trivia(input);
    match at.strip_prefix(c) {
        Some(rest) => Ok((trivia(rest), ())),
        None => Err(SyntaxError {
            at,
            expected: Expected::Symbol(c),
        }),
    }
}

/// Whether a word that ends where `rest` begins is a whole token.
///
/// It must not be glued to an identifier character (`FIND` is not the start of
/// `FINDX`), to a variable (`INTO?b`), or to a quoted string
/// (`WITH TYPE"Drug"`) — each of those is two tokens in the grammar.
pub(crate) fn at_boundary(rest: &str) -> bool {
    !rest
        .chars()
        .next()
        .is_some_and(|c| c.is_alphanumeric() || matches!(c, '_' | '?' | '"'))
}

/// Reads `keywords` if they come next, and returns the input after them.
///
/// KIP 2.0 keywords are ASCII case-insensitive with uppercase as the canonical
/// rendering, and they are *contextual*: `by`, `mode`, `key`, `name`, `type`
/// and `status` all appear as ordinary field names in the Spec's own examples.
/// That falls out of asking here — a keyword is only a keyword where a rule
/// looks for one. Between two of them white space or a comment is mandatory:
/// `DESCRIBE // why\n PRIMER` is one command and `ORDERBY` is not a keyword.
pub(crate) fn eat<'a>(input: &'a str, keywords: &[&str]) -> Option<&'a str> {
    let mut rest = trivia(input);
    for (index, word) in keywords.iter().enumerate() {
        if index > 0 {
            if !rest.starts_with([' ', '\t', '\r', '\n']) && !rest.starts_with("//") {
                return None;
            }
            rest = trivia(rest);
        }
        let head = rest.as_bytes().get(..word.len())?;
        if !head.eq_ignore_ascii_case(word.as_bytes()) {
            return None;
        }
        rest = &rest[word.len()..];
    }
    at_boundary(rest).then(|| trivia(rest))
}

/// Reads `keywords`, which must come next.
pub(crate) fn words<'a>(input: &'a str, keywords: &'static [&'static str]) -> Parsed<'a, ()> {
    match eat(input, keywords) {
        Some(rest) => Ok((rest, ())),
        None => Err(SyntaxError {
            at: trivia(input),
            expected: Expected::Words(keywords),
        }),
    }
}

/// Reads the value of the first table entry whose keywords come next.
pub(crate) fn eat_one_of<'a, T: Copy>(
    input: &'a str,
    table: &[(&[&str], T)],
) -> Option<(&'a str, T)> {
    table
        .iter()
        .find_map(|(keywords, value)| Some((eat(input, keywords)?, *value)))
}

/// `[ keywords value ]`
pub(crate) fn opt_after<'a, T>(
    input: &'a str,
    keywords: &[&str],
    value: impl FnOnce(&'a str) -> Parsed<'a, T>,
) -> Parsed<'a, Option<T>> {
    match eat(input, keywords) {
        Some(rest) => map(value(rest), Some),
        None => Ok((input, None)),
    }
}

// ---------------------------------------------------------------------------
// Bracketed groups
// ---------------------------------------------------------------------------

/// Whether a list may end in a comma. The grammar has none; model-written
/// objects and arrays do, so a value position forgives it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TrailingComma {
    Allowed,
    Refused,
}

/// `open [ item { "," item } ] close`
pub(crate) fn list<'a, T>(
    input: &'a str,
    (open, close): (char, char),
    trailing: TrailingComma,
    mut item: impl FnMut(&'a str) -> Parsed<'a, T>,
) -> Parsed<'a, Vec<T>> {
    let (mut input, ()) = symbol(input, open)?;
    let mut items = Vec::new();
    loop {
        if (items.is_empty() || trailing == TrailingComma::Allowed)
            && let Some(rest) = input.strip_prefix(close)
        {
            return Ok((trivia(rest), items));
        }
        let (rest, value) = item(input)?;
        items.push(value);
        let rest = trivia(rest);
        if let Some(next) = rest.strip_prefix(',') {
            input = trivia(next);
        } else if let Some(rest) = rest.strip_prefix(close) {
            return Ok((trivia(rest), items));
        } else {
            return Err(SyntaxError {
                at: rest,
                expected: Expected::CommaOr(close),
            });
        }
    }
}

/// `"{" { item } "}"`, whose items follow each other without a separator.
pub(crate) fn block<'a, T>(
    input: &'a str,
    mut item: impl FnMut(&'a str) -> Parsed<'a, T>,
) -> Parsed<'a, Vec<T>> {
    let (mut input, ()) = symbol(input, '{')?;
    let mut items = Vec::new();
    loop {
        if let Some(rest) = input.strip_prefix('}') {
            return Ok((trivia(rest), items));
        }
        let (rest, value) = item(input)?;
        items.push(value);
        input = trivia(rest);
    }
}

// ---------------------------------------------------------------------------
// Tokens
// ---------------------------------------------------------------------------

/// `identifier = identifier_start, { identifier_continue }`, in ASCII.
pub(crate) fn identifier(input: &str) -> Parsed<'_, &str> {
    let bytes = input.as_bytes();
    if !matches!(first(input), b'a'..=b'z' | b'A'..=b'Z' | b'_') {
        return fail(
            input,
            "an identifier (a letter or underscore, then letters, digits, underscores)",
        );
    }
    let end = bytes
        .iter()
        .position(|b| !b.is_ascii_alphanumeric() && *b != b'_')
        .unwrap_or(bytes.len());
    Ok((&input[end..], &input[..end]))
}

/// A double-quoted JSON string.
pub(crate) fn quoted_string(input: &str) -> Parsed<'_, String> {
    let Some(mut rest) = input.strip_prefix('"') else {
        return fail(input, "a double-quoted string");
    };
    let mut out = String::new();
    loop {
        // A run of plain characters is copied in one piece: Evidence payloads
        // written inline are long.
        let run = rest
            .bytes()
            .position(|b| matches!(b, b'"' | b'\\' | 0..=0x1f))
            .unwrap_or(rest.len());
        out.push_str(&rest[..run]);
        rest = &rest[run..];
        match first(rest) {
            b'"' => return Ok((&rest[1..], out)),
            b'\\' => {
                let (next, c) = escape(rest)?;
                out.push(c);
                rest = next;
            }
            _ if rest.is_empty() => return fail(rest, "a closing `\"` for this string"),
            _ => {
                return fail(
                    rest,
                    "a closing `\"`, or an escape such as \\n: a string holds no raw line break \
                     or other control character",
                );
            }
        }
    }
}

/// One `\` escape inside a string.
fn escape(input: &str) -> Parsed<'_, char> {
    const EXPECTED: &str =
        "a JSON escape: \\\" \\\\ \\/ \\b \\f \\n \\r \\t, or \\u and four hex digits";
    // Exactly four hex DIGITS: `from_str_radix` alone also takes a sign.
    fn unit(input: &str) -> Option<(&str, u32)> {
        let digits = input.strip_prefix("\\u")?.get(..4)?;
        let digits = digits
            .bytes()
            .all(|b| b.is_ascii_hexdigit())
            .then_some(digits)?;
        Some((&input[6..], u32::from_str_radix(digits, 16).ok()?))
    }
    let plain = match input.as_bytes().get(1) {
        Some(c @ (b'"' | b'\\' | b'/')) => char::from(*c),
        Some(b'b') => '\u{8}',
        Some(b'f') => '\u{c}',
        Some(b'n') => '\n',
        Some(b'r') => '\r',
        Some(b't') => '\t',
        _ => {
            let decoded = unit(input).and_then(|(rest, high)| match high {
                // A character above U+FFFF is written as a surrogate pair.
                0xD800..0xDC00 => {
                    let (rest, low) = unit(rest)?;
                    let low = (0xDC00..0xE000).contains(&low).then(|| low - 0xDC00)?;
                    let c = char::from_u32(((high - 0xD800) << 10) + low + 0x10000)?;
                    Some((rest, c))
                }
                _ => Some((rest, char::from_u32(high)?)),
            });
            return decoded.map_or_else(|| fail(input, EXPECTED), Ok);
        }
    };
    Ok((&input[2..], plain))
}

/// A JSON number that binary64 holds as written (§9.3).
pub(crate) fn number(input: &str) -> Parsed<'_, Number> {
    let decoded = crate::json::number_length(input.as_bytes()).and_then(|end| {
        Some((
            &input[end..],
            crate::json::decode_number(&input[..end]).ok()?,
        ))
    });
    match decoded {
        Some(token) => Ok(token),
        None => fail(
            input,
            "a JSON number that binary64 holds as written: finite, and whole only within \
             ±(2^53 - 1)",
        ),
    }
}

/// `literal = string | number | boolean | null`, where `expected` names every
/// kind of value that may stand here.
///
/// `true` / `false` / `null` are JSON literals, not protocol keywords, so
/// unlike keywords they stay case-sensitive.
pub(crate) fn literal<'a>(input: &'a str, expected: &'static str) -> Parsed<'a, KipValue> {
    match first(input) {
        b'"' => return map(quoted_string(input), KipValue::String),
        b'-' | b'0'..=b'9' => return map(number(input), KipValue::Number),
        _ => {}
    }
    for (word, value) in [
        ("true", KipValue::Bool(true)),
        ("false", KipValue::Bool(false)),
        ("null", KipValue::Null),
    ] {
        if let Some(rest) = input.strip_prefix(word)
            && at_boundary(rest)
        {
            return Ok((rest, value));
        }
    }
    fail(input, expected)
}

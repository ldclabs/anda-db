use frostem::{Algorithm, Stemmer};
use rustc_hash::FxHashMap;

pub use tantivy_tokenizer_api::*;

/// Tokens of this many bytes or more are not indexed.
const MAX_TOKEN_BYTES: usize = 32;

/// A type-erased [`Tokenizer`], optionally followed by [`TokenFilter`]s.
///
/// Most callers want [`default_tokenizer`] or `jieba_tokenizer`. Any other
/// implementation of the `tantivy-tokenizer-api` traits, such as the ones in
/// the `tantivy` crate, can be wrapped with [`TokenizerChain::builder`]:
///
/// ```ignore
/// use anda_db_tfs::TokenizerChain;
/// use tantivy::tokenizer::{LowerCaser, WhitespaceTokenizer};
///
/// let tokenizer = TokenizerChain::builder(WhitespaceTokenizer::default())
///     .filter(LowerCaser)
///     .build();
/// ```
pub struct TokenizerChain {
    tokenizer: Box<dyn BoxableTokenizer>,
}

impl TokenizerChain {
    /// Starts a chain with the given tokenizer.
    pub fn builder<T: Tokenizer>(tokenizer: T) -> TokenizerChainBuilder<T> {
        TokenizerChainBuilder { tokenizer }
    }
}

/// Builder for [`TokenizerChain`].
pub struct TokenizerChainBuilder<T> {
    tokenizer: T,
}

impl<T: Tokenizer> TokenizerChainBuilder<T> {
    /// Adds a token filter to the chain.
    pub fn filter<F: TokenFilter>(self, token_filter: F) -> TokenizerChainBuilder<F::Tokenizer<T>> {
        TokenizerChainBuilder {
            tokenizer: token_filter.transform(self.tokenizer),
        }
    }

    /// Builds the [`TokenizerChain`].
    pub fn build(self) -> TokenizerChain {
        TokenizerChain {
            tokenizer: Box::new(self.tokenizer),
        }
    }
}

impl Clone for TokenizerChain {
    fn clone(&self) -> Self {
        Self {
            tokenizer: self.tokenizer.box_clone(),
        }
    }
}

impl Tokenizer for TokenizerChain {
    type TokenStream<'a> = BoxTokenStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        self.tokenizer.box_token_stream(text)
    }
}

/// A [`Tokenizer`] with its stream type erased.
trait BoxableTokenizer: 'static + Send + Sync {
    fn box_token_stream<'a>(&'a mut self, text: &'a str) -> BoxTokenStream<'a>;
    fn box_clone(&self) -> Box<dyn BoxableTokenizer>;
}

impl<T: Tokenizer> BoxableTokenizer for T {
    fn box_token_stream<'a>(&'a mut self, text: &'a str) -> BoxTokenStream<'a> {
        BoxTokenStream::new(self.token_stream(text))
    }
    fn box_clone(&self) -> Box<dyn BoxableTokenizer> {
        Box::new(self.clone())
    }
}

/// Creates the default English-friendly tokenizer.
///
/// It splits text at everything that is not alphanumeric, drops words of 32
/// bytes or more, converts the rest to lower case and stems them as English.
/// It suits most text that puts spaces between words; for Chinese, Japanese
/// and Korean use `jieba_tokenizer` (enabled by the `jieba` feature).
///
/// The rules, including the stemmer's, are part of the index format: the text
/// of a query and of a removal must split into the tokens that were indexed.
pub fn default_tokenizer() -> TokenizerChain {
    TokenizerChain::builder(WordTokenizer { segment: None }).build()
}

/// Creates a tokenizer that also segments Chinese, Japanese and Korean words
/// with Jieba, and otherwise equals [`default_tokenizer`].
///
/// The dictionary is loaded once per process, by the first word that needs it.
#[cfg(feature = "jieba")]
pub fn jieba_tokenizer() -> TokenizerChain {
    static JIEBA: std::sync::LazyLock<jieba_rs::Jieba> =
        std::sync::LazyLock::new(jieba_rs::Jieba::new);

    TokenizerChain::builder(WordTokenizer {
        segment: Some(|word| {
            // The parts of a compound come before it: "北京", "京市", "北京市".
            let mut tokens = JIEBA.tokenize(word, jieba_rs::TokenizeMode::Search, true);
            tokens.sort_by_key(|token| token.byte_start);
            tokens.into_iter().map(|token| token.word).collect()
        }),
    })
    .build()
}

#[derive(Clone)]
struct WordTokenizer {
    /// Splits a word that contains CJK characters.
    segment: Option<fn(&str) -> Vec<&str>>,
}

impl Tokenizer for WordTokenizer {
    type TokenStream<'a> = WordStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> WordStream<'a> {
        WordStream {
            text,
            offset: 0,
            segment: self.segment,
            segments: Vec::new().into_iter(),
            stemmer: Stemmer::new(Algorithm::English),
            lower: String::new(),
            token: Token::default(),
        }
    }
}

struct WordStream<'a> {
    text: &'a str,
    /// Where the unread text begins.
    offset: usize,
    segment: Option<fn(&str) -> Vec<&str>>,
    /// Unread segments of the last word.
    segments: std::vec::IntoIter<&'a str>,
    stemmer: Stemmer,
    lower: String,
    token: Token,
}

impl<'a> WordStream<'a> {
    fn next_word(&mut self) -> Option<&'a str> {
        let unread = &self.text[self.offset..];
        let word = &unread[unread.find(char::is_alphanumeric)?..];
        let end = word.find(|c: char| !c.is_alphanumeric());
        let word = &word[..end.unwrap_or(word.len())];
        self.offset = self.offset_of(word) + word.len();
        self.token.position = self.token.position.wrapping_add(1);
        Some(word)
    }

    /// The offset of a part of `self.text`.
    fn offset_of(&self, part: &str) -> usize {
        part.as_ptr() as usize - self.text.as_ptr() as usize
    }
}

impl TokenStream for WordStream<'_> {
    fn advance(&mut self) -> bool {
        let word = loop {
            let word = match self.segments.next() {
                Some(segment) => segment,
                None => {
                    let Some(word) = self.next_word() else {
                        return false;
                    };
                    if let Some(segment) = self.segment
                        && word.chars().any(is_cjk)
                    {
                        self.segments = segment(word).into_iter();
                        continue;
                    }
                    word
                }
            };
            if word.len() < MAX_TOKEN_BYTES {
                break word;
            }
        };

        self.lower.clear();
        if word.is_ascii() {
            self.lower.push_str(word);
            self.lower.make_ascii_lowercase();
        } else {
            // Unlike `str::to_lowercase`, without its rule for a final sigma.
            self.lower.extend(word.chars().flat_map(char::to_lowercase));
        }
        self.token.offset_from = self.offset_of(word);
        self.token.offset_to = self.token.offset_from + word.len();
        self.token.text.clear();
        self.token.text.push_str(&self.stemmer.stem(&self.lower));
        true
    }

    fn token(&self) -> &Token {
        &self.token
    }

    fn token_mut(&mut self) -> &mut Token {
        &mut self.token
    }
}

/// Han, kana and Hangul, which are written without spaces between words or
/// are at least segmented better by a dictionary.
fn is_cjk(c: char) -> bool {
    matches!(c,
        // Han: unified ideographs, extension A, compatibility ideographs,
        // and extension B and beyond (supplementary planes).
        '\u{4e00}'..='\u{9fff}'
        | '\u{3400}'..='\u{4dbf}'
        | '\u{f900}'..='\u{faff}'
        | '\u{20000}'..='\u{2ebef}'
        // Japanese hiragana and katakana (incl. phonetic extensions).
        | '\u{3040}'..='\u{30ff}'
        | '\u{31f0}'..='\u{31ff}'
        // Hangul syllables and jamo.
        | '\u{ac00}'..='\u{d7af}'
        | '\u{1100}'..='\u{11ff}')
}

/// Splits `text` into tokens and counts them. With `only`, tokens that are not
/// among its keys are ignored.
///
/// Tokens of a single **byte** are dropped as noise: ASCII letters and digits
/// (`"a"`, `"5"`) are never indexed — and, since the same function tokenizes
/// queries, never searchable — while single CJK characters (3 bytes in UTF-8,
/// e.g. `"水"`) are kept.
pub fn collect_tokens<T: Tokenizer>(
    tokenizer: &mut T,
    text: &str,
    only: Option<&FxHashMap<String, usize>>,
) -> FxHashMap<String, usize> {
    let mut stream = tokenizer.token_stream(text);
    let mut tokens = FxHashMap::default();
    while let Some(token) = stream.next() {
        if token.text.len() <= 1 || only.is_some_and(|only| !only.contains_key(&token.text)) {
            continue;
        }
        if let Some(count) = tokens.get_mut(token.text.as_str()) {
            *count += 1;
        } else {
            tokens.insert(token.text.to_owned(), 1);
        }
    }
    tokens
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stream(mut tokenizer: TokenizerChain, text: &str) -> Vec<(String, &str, usize)> {
        let mut stream = tokenizer.token_stream(text);
        let mut tokens = Vec::new();
        while let Some(token) = stream.next() {
            let source = &text[token.offset_from..token.offset_to];
            tokens.push((token.text.clone(), source, token.position));
        }
        tokens
    }

    fn texts(tokenizer: TokenizerChain, text: &str) -> Vec<String> {
        let tokens = stream(tokenizer, text);
        tokens.into_iter().map(|(text, _, _)| text).collect()
    }

    /// These tokens are stored in existing indexes: a change here means that
    /// they have to be rebuilt.
    #[test]
    fn default_tokens_are_stable() {
        assert_eq!(
            stream(default_tokenizer(), "The Foxes' running-shoes"),
            [
                ("the".to_string(), "The", 0),
                ("fox".to_string(), "Foxes", 1),
                ("run".to_string(), "running", 2),
                ("shoe".to_string(), "shoes", 3),
            ]
        );
        assert_eq!(
            texts(
                default_tokenizer(),
                "generously international snake_case v1.27 Straße ΟΔΟΣ İstanbul Москва x"
            ),
            [
                "generous",
                "internat",
                "snake",
                "case",
                "v1",
                "27",
                "straße",
                "οδοσ",
                "i̇stanbul",
                "москва",
                "x"
            ]
        );
        let long = "x".repeat(MAX_TOKEN_BYTES);
        assert_eq!(
            stream(default_tokenizer(), &format!("a {long} {}", &long[1..])),
            [
                ("a".to_string(), "a", 0),
                (long[1..].to_string(), &long[1..], 2)
            ]
        );
        assert!(stream(default_tokenizer(), " ... ").is_empty());
    }

    #[cfg(feature = "jieba")]
    #[test]
    fn jieba_tokens_are_stable() {
        assert_eq!(
            texts(
                jieba_tokenizer(),
                "北京市东城区长安街。55 Rue Saint-Honoré, Paris. Красная площадь"
            ),
            [
                "北京",
                "北京市",
                "京市",
                "东城",
                "东城区",
                "城区",
                "长安",
                "长安街",
                "55",
                "rue",
                "saint",
                "honoré",
                "pari",
                "красная",
                "площадь"
            ]
        );
        let mixed = stream(jieba_tokenizer(), "Hello北京大学 World 東京한국");
        let sources: Vec<_> = mixed.iter().map(|(_, source, _)| *source).collect();
        assert!(sources.starts_with(&["Hello"]), "{sources:?}");
        assert!(sources.contains(&"北京大学") && sources.contains(&"World"));
        // Segments share the position of the word they are part of.
        assert_eq!(mixed[0].2, 0);
        assert_eq!(mixed.iter().find(|token| token.1 == "World").unwrap().2, 1);
        // Without CJK characters the two tokenizers are the same.
        let text = "Rust 1.95 releases: Größe, Ελλάδα";
        assert_eq!(
            stream(jieba_tokenizer(), text),
            stream(default_tokenizer(), text)
        );
    }

    /// Stems words that exercise the rules of the stemmer. If a new `frostem`
    /// changes the digest, indexes built before can no longer find some words.
    #[test]
    fn stems_are_stable() {
        let roots = "abil accept act adjust agre argu berr bless body care class commun \
                     control conflat creat cri dai deci defens depend die dictat digit easi \
                     electr ey feed form fli formal gener good hop hum intern know li lov \
                     nation necess oper own paper plaster ponder prob proc queri relat repl \
                     roll rust seem siz ski sky structur succ tann troubl univers use valu";
        let suffixes = " s es ed er ers ing ings ly ied ies y al ally ance ence ation ational \
                        ations ative ble bly e ee eed eedly edly ement ent ful fulness ibl ic \
                        ical icate icity iful iness ion ional ionally ism ist ity ive iveness \
                        ization ize izer less li ment ness ous ously ousness ogi ogist";
        let mut digest = 0xcbf2_9ce4_8422_2325_u64;
        let mut stem = default_tokenizer();
        for root in roots.split_whitespace() {
            for suffix in suffixes.split(' ') {
                let word = format!("{root}{suffix}");
                let mut stream = stem.token_stream(&word);
                while let Some(token) = stream.next() {
                    for byte in token.text.bytes().chain(*b" ") {
                        digest = (digest ^ byte as u64).wrapping_mul(0x100_0000_01b3);
                    }
                }
            }
        }
        assert_eq!(digest, 0x5120_bc51_4bdc_d867, "{digest:#018x}");
    }

    #[test]
    fn collect_tokens_counts_and_filters() {
        let counts = |only: Option<&[&str]>| {
            let only = only.map(|only| only.iter().map(|t| (t.to_string(), 1)).collect());
            let text = "The quick brown fox, foxes a 5 水";
            let mut tokens: Vec<_> = collect_tokens(&mut default_tokenizer(), text, only.as_ref())
                .into_iter()
                .collect();
            tokens.sort();
            tokens
        };
        let expected = |tokens: &[(&str, usize)]| {
            let tokens = tokens.iter().map(|(token, n)| (token.to_string(), *n));
            tokens.collect::<Vec<_>>()
        };
        assert_eq!(
            counts(None),
            expected(&[
                ("brown", 1),
                ("fox", 2),
                ("quick", 1),
                ("the", 1),
                ("水", 1)
            ])
        );
        assert_eq!(
            counts(Some(&["quick", "fox", "absent"])),
            expected(&[("fox", 2), ("quick", 1)])
        );
    }
}

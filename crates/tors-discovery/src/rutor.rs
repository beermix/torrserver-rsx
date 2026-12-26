//! RuTor search index, query parser, fuzzy Levenshtein ranking, and RU/EN stemming.
//!
//! Port of TorrServer `server/rutor/{rutor,utils/utils,torrsearch/{filter,index,tokenizer}}.go`.

use std::collections::HashMap;

use parking_lot::RwLock;
use rust_stemmers::{Algorithm, Stemmer};
use strsim::levenshtein;

use crate::models::TorrentDetails;

pub const DEFAULT_RUTOR_DB_URL: &str = "http://releases.yourok.ru/torr/rutor.ls";

const STOP_WORDS: &[&str] = &[
    "a", "am", "an", "and", "are", "as", "at", "be", "by", "did", "do", "is", "of", "or", "s",
    "so", "t", "и", "в", "с", "со", "а", "но", "к", "у", "же", "бы", "по", "от", "о", "из", "ну",
    "ли", "ни", "нибудь", "уж", "ведь", "ж", "об",
];

/// Keeps only ASCII digits, ASCII lowercase letters, and Cyrillic lowercase letters (`а..я`, `ё`).
/// Mirrors Go `rutor/utils.ClearStr`.
pub fn clear_str(s: &str) -> String {
    s.to_lowercase()
        .chars()
        .filter(|&r| {
            r.is_ascii_digit()
                || r.is_ascii_lowercase()
                || ('\u{0430}'..='\u{044F}').contains(&r)
                || r == 'ё'
        })
        .collect()
}

/// Splits text on any non-alphanumeric character.
pub fn tokenize(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

/// Lowercases tokens and normalizes `'ё'` to `'е'`.
pub fn lowercase_filter(tokens: Vec<String>) -> Vec<String> {
    tokens
        .into_iter()
        .map(|t| t.to_lowercase().replace('ё', "е"))
        .collect()
}

/// Removes English and Russian stop words.
pub fn stopword_filter(tokens: Vec<String>) -> Vec<String> {
    tokens
        .into_iter()
        .filter(|t| !STOP_WORDS.contains(&t.as_str()))
        .collect()
}

/// Applies Russian + English Snowball stemming (matching `rutor/torrsearch/filter.go`).
pub fn stemmer_filter(tokens: Vec<String>) -> Vec<String> {
    let en = Stemmer::create(Algorithm::English);
    let ru = Stemmer::create(Algorithm::Russian);
    let mut out = Vec::with_capacity(tokens.len());
    for token in tokens {
        let word_en = en.stem(&token);
        let word_ru = ru.stem(&token);
        if word_ru.is_empty() || word_en.is_empty() {
            continue;
        }
        if word_ru.as_ref() != token.as_str() {
            out.push(word_ru.into_owned());
        } else {
            out.push(word_en.into_owned());
        }
    }
    out
}

/// Tokenizes, lowercases, strips stop words, and optionally stems tokens.
pub fn analyze(text: &str, use_stemming: bool) -> Vec<String> {
    let tokens = tokenize(text);
    let tokens = lowercase_filter(tokens);
    let tokens = stopword_filter(tokens);
    if use_stemming {
        stemmer_filter(tokens)
    } else {
        tokens
    }
}

/// Inverted search index mapping analyzed tokens to sorted ascending document IDs.
#[derive(Debug, Clone, Default)]
pub struct SearchIndex {
    idx: HashMap<String, Vec<usize>>,
    use_stemming: bool,
}

impl SearchIndex {
    pub fn new(torrs: &[TorrentDetails], use_stemming: bool) -> Self {
        let mut s = Self {
            idx: HashMap::new(),
            use_stemming,
        };
        s.add(torrs);
        s
    }

    fn add(&mut self, torrs: &[TorrentDetails]) {
        for (id, torr) in torrs.iter().enumerate() {
            for token in analyze(&torr.title, self.use_stemming) {
                let ids = self.idx.entry(token).or_default();
                if ids.last().copied() != Some(id) {
                    ids.push(id);
                }
            }
        }
    }

    /// Queries the inverted index and returns matching document indices.
    pub fn search(&self, text: &str) -> Vec<usize> {
        let tokens = analyze(text, self.use_stemming);
        if tokens.is_empty() {
            return Vec::new();
        }
        let mut result: Option<Vec<usize>> = None;
        for token in tokens {
            let Some(ids) = self.idx.get(&token) else {
                return Vec::new();
            };
            result = Some(match result {
                None => ids.clone(),
                Some(prev) => intersection(&prev, ids),
            });
        }
        result.unwrap_or_default()
    }

    pub fn len(&self) -> usize {
        self.idx.len()
    }

    pub fn is_empty(&self) -> bool {
        self.idx.is_empty()
    }
}

/// Set intersection of two sorted ascending slices without duplicates.
pub fn intersection(a: &[usize], b: &[usize]) -> Vec<usize> {
    let mut r = Vec::with_capacity(a.len().min(b.len()));
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                r.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
    r
}

struct RutorInner {
    torrs: Vec<TorrentDetails>,
    index: SearchIndex,
}

/// Thread-safe RuTor search database and inverted index.
pub struct RutorStore {
    inner: RwLock<RutorInner>,
    use_stemming: bool,
}

impl Default for RutorStore {
    fn default() -> Self {
        Self::new(true)
    }
}

impl RutorStore {
    pub fn new(use_stemming: bool) -> Self {
        Self {
            inner: RwLock::new(RutorInner {
                torrs: Vec::new(),
                index: SearchIndex::new(&[], use_stemming),
            }),
            use_stemming,
        }
    }

    /// Replaces the in-memory index with the provided torrent records.
    pub fn load(&self, torrs: Vec<TorrentDetails>) {
        let index = SearchIndex::new(&torrs, self.use_stemming);
        let mut guard = self.inner.write();
        guard.torrs = torrs;
        guard.index = index;
    }

    /// Loads torrents from a UTF-8 JSON array (`[TorrentDetails, ...]`).
    ///
    /// Note: Go TorrServer stores `rutor.ls` as raw DEFLATE-compressed JSON; decompress
    /// it before calling this helper (or add `flate2` to `Cargo.toml`).
    pub fn load_from_json(&self, json_bytes: &[u8]) -> Result<usize, serde_json::Error> {
        let torrs: Vec<TorrentDetails> = serde_json::from_slice(json_bytes)?;
        let count = torrs.len();
        self.load(torrs);
        Ok(count)
    }

    /// Clears the database and releases indexed memory.
    pub fn clear(&self) {
        let mut guard = self.inner.write();
        guard.torrs.clear();
        guard.index = SearchIndex::new(&[], self.use_stemming);
    }

    pub fn torrent_count(&self) -> usize {
        self.inner.read().torrs.len()
    }

    pub fn indexed_word_count(&self) -> usize {
        self.inner.read().index.len()
    }

    /// Searches torrents matching `query`, ranked by Levenshtein distance then `CreateDate` desc.
    pub fn search(&self, query: &str) -> Vec<TorrentDetails> {
        self.search_with_category(query, None)
    }

    /// Searches torrents with an optional category filter (e.g. `Some("Movie")`).
    pub fn search_with_category(&self, query: &str, category: Option<&str>) -> Vec<TorrentDetails> {
        let guard = self.inner.read();
        let matched = guard.index.search(query);
        if matched.is_empty() {
            return Vec::new();
        }
        let cat_lower = category
            .map(|c| c.trim().to_ascii_lowercase())
            .filter(|c| !c.is_empty());

        let mut list: Vec<TorrentDetails> = matched
            .into_iter()
            .filter_map(|id| guard.torrs.get(id))
            .filter(|t| {
                cat_lower.as_ref().is_none_or(|c| {
                    t.categories
                        .split(',')
                        .any(|part| part.trim().eq_ignore_ascii_case(c))
                })
            })
            .cloned()
            .collect();
        drop(guard);

        let qhash = clear_str(query);
        list.sort_by(|a, b| {
            let la = format!(
                "{}{}",
                clear_str(&format!("{}{}", a.name, a.get_names())),
                a.year
            );
            let lb = format!(
                "{}{}",
                clear_str(&format!("{}{}", b.name, b.get_names())),
                b.year
            );
            let d1 = levenshtein(&qhash, &la);
            let d2 = levenshtein(&qhash, &lb);
            d1.cmp(&d2).then_with(|| b.create_date.cmp(&a.create_date))
        });

        list
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn sample(title: &str, name: &str, year: i32, cat: &str, day: u32) -> TorrentDetails {
        TorrentDetails {
            title: title.into(),
            name: name.into(),
            year,
            categories: cat.into(),
            create_date: chrono::Utc.with_ymd_and_hms(2025, 1, day, 0, 0, 0).unwrap(),
            ..Default::default()
        }
    }

    #[test]
    fn test_clear_str_and_tokenize() {
        assert_eq!(clear_str("Матрица: Перезагрузка (2003)!"), "матрицаперезагрузка2003");
        assert_eq!(clear_str("Hello, World 4K"), "helloworld4k");
        assert_eq!(
            lowercase_filter(stopword_filter(tokenize("Ёлка в лесу and trees"))),
            vec!["елка", "лесу", "trees"]
        );
    }

    #[test]
    fn test_stemmer_ru_en() {
        let out = stemmer_filter(vec!["running".into(), "фильмы".into()]);
        assert_eq!(out[0], "run");
        assert_eq!(out[1], "фильм");
    }

    #[test]
    fn test_search_levenshtein_and_category_filter() {
        let store = RutorStore::new(true);
        store.load(vec![
            sample("Матрица / The Matrix (1999) BDRip", "Матрица", 1999, "Movie", 1),
            sample("Матрица: Перезагрузка (2003) BDRip", "Матрица Перезагрузка", 2003, "Movie", 2),
            sample("Матрица (мультфильм) (2005)", "Матрица мульт", 2005, "CartoonMovie", 3),
        ]);

        assert_eq!(store.torrent_count(), 3);
        let hits = store.search("матрицы");
        assert_eq!(hits.len(), 3);
        assert_eq!(hits[0].year, 1999);

        let movies_only = store.search_with_category("матрица", Some("Movie"));
        assert_eq!(movies_only.len(), 2);

        let exact_en = store.search("matrix");
        assert_eq!(exact_en.len(), 1);
        assert_eq!(exact_en[0].year, 1999);
    }

    #[test]
    fn test_intersection_sorted() {
        assert_eq!(intersection(&[1, 3, 5, 7], &[2, 3, 6, 7, 8]), vec![3, 7]);
        assert!(intersection(&[1, 2], &[3, 4]).is_empty());
    }
}

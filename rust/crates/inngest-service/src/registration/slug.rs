//! Go `slug.Make` (gosimple/slug, English substitutions), which derives the ID
//! of a function registered without one.
//!
//! `unidecode` is the same Text::Unidecode table Go's `gosimple/unidecode`
//! carries for Latin, Greek, Cyrillic and CJK; a few rare blocks (CJK
//! extension A, symbols, private use) transliterate differently. The official
//! SDKs always send an ID.

pub(super) fn make(name: &str) -> String {
    let mut substituted = String::with_capacity(name.len());
    for character in name.trim().chars() {
        match character {
            '&' => substituted.push_str("and"),
            '@' => substituted.push_str("at"),
            '"' | '\'' | '’' => {}
            '‒' | '–' | '—' | '―' => substituted.push('-'),
            other => substituted.push(other),
        }
    }
    let mut slug = String::with_capacity(substituted.len());
    for character in unidecode::unidecode(&substituted).chars() {
        let character = if character.is_ascii_alphanumeric() || matches!(character, '-' | '_') {
            character.to_ascii_lowercase()
        } else {
            '-'
        };
        if !(character == '-' && slug.ends_with('-')) {
            slug.push(character);
        }
    }
    slug.trim_matches(['-', '_']).to_owned()
}

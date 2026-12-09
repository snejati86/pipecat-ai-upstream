// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

const MAX_ALIGNMENT_WORDS: usize = 256;

/// Projects provider word boundaries onto the original text displayed by RTVI.
/// A changed span advances together once all of its synthesized words arrive.
pub(crate) struct SpeechProgressMap(Vec<(usize, usize)>);

impl SpeechProgressMap {
    pub fn new(source: &str, speech: &str) -> Self {
        let source_words: Vec<_> = words(source).take(MAX_ALIGNMENT_WORDS + 1).collect();
        let speech_words: Vec<_> = words(speech).take(MAX_ALIGNMENT_WORDS + 1).collect();
        let mut checkpoints = if source_words.len().max(speech_words.len()) <= MAX_ALIGNMENT_WORDS {
            align_words(&source_words, &speech_words)
        } else {
            // A long request can still report completion once its last word arrives.
            Vec::new()
        };
        checkpoints.retain(|(_, source_end)| *source_end < source.len());
        checkpoints.push((speech.len(), source.len()));
        Self(checkpoints)
    }

    pub fn source_offset(&self, speech_offset: usize) -> usize {
        let next = self
            .0
            .partition_point(|&(speech, _)| speech <= speech_offset);
        next.checked_sub(1).map_or(0, |index| self.0[index].1)
    }
}

fn words(text: &str) -> impl Iterator<Item = (usize, &str)> {
    let mut end = 0;
    std::iter::from_fn(move || {
        let tail = text[end..].trim_start();
        let word = tail.split_whitespace().next()?;
        end = text.len() - tail.len() + word.len();
        Some((end, word))
    })
}

fn align_words(source: &[(usize, &str)], speech: &[(usize, &str)]) -> Vec<(usize, usize)> {
    // Longest common subsequence, bounded before allocation. Matching words
    // anchor each transformed span without estimating per-word timing inside it.
    let columns = speech.len() + 1;
    let index = |i: usize, j: usize| i * columns + j;
    let mut lengths = vec![0u16; (source.len() + 1) * columns];
    for (i, &(_, original)) in source.iter().enumerate().rev() {
        for (j, &(_, spoken)) in speech.iter().enumerate().rev() {
            lengths[index(i, j)] = if original.eq_ignore_ascii_case(spoken) {
                1 + lengths[index(i + 1, j + 1)]
            } else {
                lengths[index(i + 1, j)].max(lengths[index(i, j + 1)])
            };
        }
    }

    let (mut i, mut j) = (0, 0);
    let (mut source_start, mut speech_start) = (0, 0);
    let mut checkpoints = Vec::new();
    while i < source.len() && j < speech.len() {
        if source[i].1.eq_ignore_ascii_case(speech[j].1) {
            if i > source_start && j > speech_start {
                checkpoints.push((speech[j - 1].0, source[i - 1].0));
            }
            checkpoints.push((speech[j].0, source[i].0));
            i += 1;
            j += 1;
            source_start = i;
            speech_start = j;
        } else if lengths[index(i + 1, j)] >= lengths[index(i, j + 1)] {
            i += 1;
        } else {
            j += 1;
        }
    }
    checkpoints
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_replacements_at_their_ends_and_preserves_unicode_offsets() {
        let source = "Ça coûte 42 et 5 €";
        let speech = "Ça coûte forty two et five euros";
        let map = SpeechProgressMap::new(source, speech);
        for (spoken, original) in [
            ("Ça coûte forty", "Ça coûte"),
            ("Ça coûte forty two", "Ça coûte 42"),
            ("Ça coûte forty two et five", "Ça coûte 42 et"),
            (speech, source),
        ] {
            assert_eq!(map.source_offset(spoken.len()), original.len());
        }
    }

    #[test]
    fn waits_for_completion_when_the_synthesized_text_outlasts_the_source() {
        let map = SpeechProgressMap::new("Hello", "Hello to everyone");
        assert_eq!(map.source_offset("Hello".len()), 0);
        assert_eq!(map.source_offset("Hello to everyone".len()), "Hello".len());
    }
}

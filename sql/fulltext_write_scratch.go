package sql

import (
	"bytes"
	"fmt"
	"sync"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/cases"
	"golang.org/x/text/runes"
	"golang.org/x/text/transform"
	"golang.org/x/text/unicode/norm"
)

type fulltextWriteScratch struct {
	src, normalized []byte
	fold            transform.Transformer
	termIDs         map[string]int
	postings        []fulltextWritePosting
	positions       []fulltextWritePosition
	terms           []string
}

type fulltextWritePosting struct {
	first, last, count int
}

type fulltextWritePosition struct {
	position uint64
	next     int
}

const maxFulltextScratchBytes = 512 << 10
const maxFulltextScratchTerms = 4096

var fulltextWriteBuffers = sync.Pool{New: func() any {
	return &fulltextWriteScratch{termIDs: make(map[string]int)}
}}

func (w *fulltextWriteScratch) release() {
	if cap(w.src) > maxFulltextScratchBytes {
		w.src = nil
	}
	if cap(w.normalized) > maxFulltextScratchBytes {
		w.normalized = nil
	}
	if len(w.termIDs) > maxFulltextScratchTerms {
		w.termIDs = make(map[string]int)
		w.postings = nil
		w.terms = nil
	} else {
		clear(w.termIDs)
		w.postings = w.postings[:0]
		clear(w.terms)
		w.terms = w.terms[:0]
	}
	if cap(w.positions) > maxFulltextScratchBytes/16 {
		w.positions = nil
	} else {
		w.positions = w.positions[:0]
	}
	fulltextWriteBuffers.Put(w)
}

func (w *fulltextWriteScratch) addPosition(word []byte, id int, exists bool, position uint64) {
	next := len(w.positions)
	w.positions = append(w.positions, fulltextWritePosition{position: position, next: -1})
	if !exists {
		term := string(word)
		w.termIDs[term] = len(w.postings)
		w.terms = append(w.terms, term)
		w.postings = append(w.postings, fulltextWritePosting{first: next, last: next, count: 1})
		return
	}
	posting := &w.postings[id]
	w.positions[posting.last].next = next
	posting.last = next
	posting.count++
}

func (w *fulltextWriteScratch) normalize(a *fullTextAnalyzer, text string) ([]byte, error) {
	w.normalized = w.normalized[:0]
	if a.config.Normalization == "none" {
		w.normalized = append(w.normalized, text...)
		return w.normalized, nil
	}

	// ASCII folding is identical for both text normalizers. Avoid allocating
	// an input copy or invoking the Unicode transformer on this path.
	if cap(w.normalized) < len(text) {
		w.normalized = make([]byte, 0, len(text))
	}
	for i := 0; i < len(text); i++ {
		c := text[i]
		if c >= utf8.RuneSelf {
			if a.config.Normalization == "lower" {
				for _, r := range text[i:] {
					w.normalized = utf8.AppendRune(w.normalized, unicode.ToLower(r))
				}
				return w.normalized, nil
			}
			if w.fold == nil {
				w.fold = transform.Chain(cases.Fold(), norm.NFD, runes.Remove(runes.In(unicode.Mn)))
			}
			w.src = append(w.src[:0], text...)
			var err error
			w.normalized, _, err = transform.Append(w.fold, w.normalized[:0], w.src)
			return w.normalized, err
		}
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		w.normalized = append(w.normalized, c)
	}
	return w.normalized, nil
}

// Visit every token, including unindexed words. Position and field lengths
// still count short words and stopwords exactly as the query analyzer does.
func (w *fulltextWriteScratch) words(a *fullTextAnalyzer, text string, remaining int64, visit func([]byte) error) error {
	if int64(len(text)) > remaining/3 {
		return fmt.Errorf("fulltext document exceeds query memory budget")
	}
	data, err := w.normalize(a, text)
	if err != nil {
		return err
	}
	used := int64(len(data)) * 2
	if used > remaining {
		return fmt.Errorf("fulltext document exceeds query memory budget")
	}
	start := -1
	emit := func(end int) error {
		if used+16 > remaining {
			return fmt.Errorf("fulltext document exceeds query memory budget")
		}
		word := data[start:end]
		if a.config.Tokenizer == "unicode" {
			word = bytes.Trim(word, "'")
		}
		used += 16
		return visit(word)
	}
	for offset := 0; offset < len(data); {
		r, size := utf8.DecodeRune(data[offset:])
		if a.wordRune(r) {
			if start < 0 {
				start = offset
			}
		} else if start >= 0 {
			if err := emit(offset); err != nil {
				return err
			}
			start = -1
		}
		offset += size
	}
	if start >= 0 {
		return emit(len(data))
	}
	return nil
}

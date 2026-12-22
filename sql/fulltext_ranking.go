package sql

import (
	"encoding/binary"
	"fmt"
	"math"
	"strings"
)

// Field lengths count analyzer tokens before stop-word filtering, so word
// positions and field boundaries use the same units.
type fulltextFieldHits struct {
	counts   [][]uint64
	lastTerm int
	last     uint64
	field    int
	nearest  uint64
}

func newFulltextFieldHits(terms, fields int) fulltextFieldHits {
	h := fulltextFieldHits{counts: make([][]uint64, terms), lastTerm: -1, nearest: math.MaxUint64}
	for i := range h.counts {
		h.counts[i] = make([]uint64, fields)
	}
	return h
}

func (h *fulltextFieldHits) add(term, field int, position uint64) {
	h.counts[term][field]++
	if h.lastTerm >= 0 && h.lastTerm != term && h.field == field {
		h.nearest = min(h.nearest, position-h.last)
	}
	h.field, h.lastTerm, h.last = field, term, position
}

func (q *fulltextQuery) fieldScore(words []string, lengths []uint64, hits fulltextFieldHits) float64 {
	cfg := q.analysis.config
	normalizers := make([]float64, len(lengths))
	for i, length := range lengths {
		weight := 1.0
		if len(cfg.FieldWeights) != 0 {
			weight = cfg.FieldWeights[i]
		} else if i == 0 {
			weight = 3 // Default to a stronger first (typically title) field.
		}
		avg := q.fieldLengths[i] / float64(max(1, q.docs))
		if length != 0 && avg != 0 {
			normalizers[i] = weight / (1 - *cfg.BM25B + *cfg.BM25B*float64(length)/avg)
		}
	}
	matched := 0
	total := 0.0
	for i, word := range words {
		tf := 0.0
		for field, count := range hits.counts[i] {
			tf += normalizers[field] * float64(count)
		}
		if tf == 0 {
			continue
		}
		matched++
		df := min(q.docs, q.frequency[word])
		idf := math.Log1p((float64(q.docs-df) + 0.5) / (float64(df) + 0.5))
		total += idf * (tf * (cfg.BM25K1 + 1)) / (tf + cfg.BM25K1)
	}
	// Natural search remains OR. Coverage is a soft boost, with a second
	// bounded boost when different terms occur close together in one field.
	if matched > 1 {
		total *= 1.1
		if hits.nearest <= 8 {
			total *= 1 + 0.1*(9-float64(hits.nearest))/8
		}
	}
	return total
}

func fulltextTermPositions(q *fulltextQuery) ([]string, map[string]int) {
	positions := make(map[string]int)
	var words []string
	for _, term := range q.terms {
		word := term.words[0]
		if _, exists := positions[word]; !exists {
			positions[word] = len(words)
			words = append(words, word)
		}
	}
	return words, positions
}

func (s *Schema) scoreFulltextFields(q *fulltextQuery, binding fulltextBinding, f *FuncCallExpr, row map[string]Value) (score float64, err error) {
	finish := s.ProfileOperator("FulltextDocumentAnalyzer", binding.table.Name)
	if finish != nil {
		defer func() { finish(1, 1, err) }()
	}
	words, positions := fulltextTermPositions(q)
	fields := binding.index.columnNames()
	lengths := make([]uint64, len(fields))
	hits := newFulltextFieldHits(len(words), len(fields))
	refs := make(map[string]Expression, len(fields))
	for _, arg := range f.Args[:len(f.Args)-2] {
		ref := arg.(*ColumnRefExpr)
		name := ref.Name
		if i := strings.LastIndexByte(name, '.'); i >= 0 {
			name = name[i+1:]
		}
		refs[name] = ref
	}
	for i, field := range fields {
		value, err := s.evalExpr(refs[field], row)
		if err != nil {
			return 0, err
		}
		if value.Null {
			continue
		}
		tokens, err := q.analysis.words(value.String(), s.memoryBudget())
		if err != nil {
			return 0, err
		}
		lengths[i] = uint64(len(tokens))
		for p, token := range tokens {
			if term, ok := positions[token]; ok {
				hits.add(term, i, uint64(p))
			}
		}
	}
	return q.fieldScore(words, lengths, hits), nil
}

type fieldPosting struct {
	value     []byte
	position  uint64
	remaining uint64
}

func (p *fieldPosting) advance() error {
	if p.remaining == 0 {
		if len(p.value) != 0 {
			return fmt.Errorf("trailing FULLTEXT position data")
		}
		p.position = math.MaxUint64
		return nil
	}
	delta, n := binary.Uvarint(p.value)
	if n <= 0 || math.MaxUint64-p.position <= delta {
		return fmt.Errorf("malformed FULLTEXT position")
	}
	p.remaining--
	p.position += delta
	p.value = p.value[n:]
	return nil
}

// Version two keeps the legacy posting encoding. Its document marker supplies
// the field boundaries needed to recover per-field frequency and proximity.
func (s *Schema) scoreFulltextPostingFields(q *fulltextQuery, binding fulltextBinding, input fulltextInput, f *FuncCallExpr, key string, words []string, hits []uint64) (float64, error) {
	if _, changed := s.txLatest[key]; changed {
		return s.scoreChangedFulltextFields(q, binding, input, f, key)
	}
	marker, found, err := s.schemaGet(append(fulltextDocumentPrefix(binding.index), key...))
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, fmt.Errorf("FULLTEXT posting has no document marker")
	}
	lengths := make([]uint64, len(binding.index.columnNames()))
	if err := fulltextMarkerLengths(marker, lengths); err != nil {
		return 0, err
	}
	postings := make([]fieldPosting, len(words))
	var used int64
	for i, count := range hits {
		if count == 0 {
			postings[i].position = math.MaxUint64
			continue
		}
		data, found, err := s.schemaGet(append(fulltextPostingPrefix(binding.index, words[i]), key...))
		if err != nil {
			return 0, err
		}
		n, width := binary.Uvarint(data)
		if !found || width <= 0 || n != count {
			return 0, fmt.Errorf("missing or malformed FULLTEXT posting")
		}
		used += int64(len(data))
		if used > s.memoryBudget()/4 {
			return s.scoreChangedFulltextFields(q, binding, input, f, key)
		}
		postings[i] = fieldPosting{value: data[width:], remaining: count}
		if err := postings[i].advance(); err != nil {
			return 0, err
		}
	}
	fieldHits := newFulltextFieldHits(len(words), len(lengths))
	field, offset := 0, uint64(0)
	for n := 0; ; n++ {
		if n%256 == 0 {
			if err := s.checkInterrupt(); err != nil {
				return 0, err
			}
		}
		term, pos := -1, uint64(math.MaxUint64)
		for i, p := range postings {
			if p.position < pos {
				term, pos = i, p.position
			}
		}
		if term < 0 {
			break
		}
		for field < len(lengths) && pos-offset > lengths[field] {
			offset += lengths[field] + 1
			field++
		}
		if field == len(lengths) || pos-offset == lengths[field] {
			return 0, fmt.Errorf("FULLTEXT position outside its field")
		}
		fieldHits.add(term, field, pos-offset)
		if err := postings[term].advance(); err != nil {
			return 0, err
		}
	}
	return q.fieldScore(words, lengths, fieldHits), nil
}

func (s *Schema) scoreChangedFulltextFields(q *fulltextQuery, binding fulltextBinding, input fulltextInput, f *FuncCallExpr, key string) (float64, error) {
	data, found, err := s.schemaGet([]byte(key))
	if err != nil || !found {
		return 0, err
	}
	row := decodeRow(data, binding.table)
	qualifyAccessRow(row, input.info.Name, input.alias)
	return s.scoreFulltextFields(q, binding, f, row)
}

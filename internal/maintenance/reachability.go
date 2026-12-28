package maintenance

// Reachability counts incoming edges of live parents, not paths. A traversal
// crosses a block only when its incoming count crosses zero. The owner must
// discard the index on any failed traversal, before attempting retirement.
type Reachability struct {
	changed map[string]struct{}
	blocks  map[string]block
	zero    map[string]int
}
type block struct{ size, refs int }

func NewReachability() *Reachability {
	return &Reachability{blocks: map[string]block{}, zero: map[string]int{}}
}
func (g *Reachability) Add(key string, size int) error {
	if _, ok := g.blocks[key]; ok || size < 0 {
		return ErrInventory
	}
	g.blocks[key] = block{size: size}
	g.candidate(key, size)
	return nil
}
func (g *Reachability) Edge(key string, delta int) (bool, error) {
	b, ok := g.blocks[key]
	if !ok || delta != 1 && delta != -1 || b.refs+delta < 0 {
		return false, ErrInventory
	}
	b.refs += delta
	g.blocks[key] = b
	if g.changed != nil {
		g.changed[key] = struct{}{}
	}
	if b.refs == 0 {
		g.candidate(key, b.size)
		return true, nil
	}
	if b.refs == 1 && delta == 1 {
		delete(g.zero, key)
		return true, nil
	}
	return false, nil
}
func (g *Reachability) Has(key string) bool        { _, ok := g.blocks[key]; return ok }
func (g *Reachability) Len() int                   { return len(g.blocks) }
func (g *Reachability) Candidates() map[string]int { return g.zero }

// Commit removes the retired set in one pass. Drop the old candidate
// buckets after a cold build so a tiny future delta stays cheap to iterate.
func (g *Reachability) Commit() {
	for key := range g.zero {
		delete(g.blocks, key)
	}
	g.zero = nil
	g.changed = make(map[string]struct{})
}
func (g *Reachability) candidate(key string, size int) {
	if g.zero == nil {
		g.zero = map[string]int{}
	}
	g.zero[key] = size
}

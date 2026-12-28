package dependency

import "slices"

// Each leaf holds about 2 KiB of headers. The second level caps the
// directory copied for a sparse update to 128 page pointers per block.
const nodesPerPage = 64
const pagesPerBlock = 128

type nodePages [][][]node

func newNodePages(n int) nodePages {
	count := (n + nodesPerPage - 1) / nodesPerPage
	pages := make(nodePages, (count+pagesPerBlock-1)/pagesPerBlock)
	for block := range pages {
		pages[block] = make([][]node, min(pagesPerBlock, count-block*pagesPerBlock))
		for j := range pages[block] {
			pages[block][j] = make([]node, min(nodesPerPage, n))
			n -= len(pages[block][j])
		}
	}
	return pages
}

func (p nodePages) page(i int) []node { return p[i/pagesPerBlock][i%pagesPerBlock] }
func (p nodePages) at(i int) node     { return p.page(i / nodesPerPage)[i%nodesPerPage] }
func (p nodePages) set(i int, n node) { p.page(i / nodesPerPage)[i%nodesPerPage] = n }

// The root is already private. Topological order ensures that each block
// and page is detached at most once, even with sparse downstream edges.
func (p nodePages) detach(page, previous int) {
	block := page / pagesPerBlock
	if previous < 0 || previous/pagesPerBlock != block {
		p[block] = slices.Clone(p[block])
	}
	p[block][page%pagesPerBlock] = slices.Clone(p.page(page))
}

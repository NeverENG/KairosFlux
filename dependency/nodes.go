package dependency

// One page holds about 2 KiB of node headers on a 64-bit machine. Fields
// and read sets are immutable, so copying a header can share both payloads.
const nodesPerPage = 64

type nodePages [][]node

func newNodePages(n int) nodePages {
	pages := make(nodePages, (n+nodesPerPage-1)/nodesPerPage)
	for i := range pages {
		// Allocate pages independently. One shared page must not retain all the
		// superseded values of a previous branch.
		pages[i] = make([]node, min(nodesPerPage, n-i*nodesPerPage))
	}
	return pages
}

func (p nodePages) at(i int) node { return p[i/nodesPerPage][i%nodesPerPage] }

func (p nodePages) set(i int, n node) { p[i/nodesPerPage][i%nodesPerPage] = n }

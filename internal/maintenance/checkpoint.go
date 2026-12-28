package maintenance

import (
	"context"
	"encoding/binary"
	"math"
	"strconv"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

// Image names a checked base followed by bounded absolute replacements.
// Slot names are stable so ordinary LSM overwrite compaction frees old bytes.
type Image struct {
	Alternate bool
	Pages     []string
	Rounds    int
	Live      int
}
type Batch struct {
	Image Image
	first int
	data  [][]byte
}

// Prepare snapshots the post-retirement counts without modifying the index.
// Appends occupy unused slots. Consolidation alternates between two banks.
func (g *Reachability) Prepare(ctx context.Context, prev Image) (Batch, error) {
	full := len(prev.Pages) == 0 || prev.Rounds >= 32
	if full {
		prev = Image{Alternate: prev.Rounds != 0 && !prev.Alternate}
	}
	b := Batch{Image: prev, first: len(prev.Pages)}
	b.Image.Live = len(g.blocks) - len(g.zero)
	b.Image.Rounds++
	var buf []byte
	flush := func() {
		b.Image.Pages = append(b.Image.Pages, temporal.HashPayload(buf))
		b.data = append(b.data, buf)
		buf = nil
	}
	emit := func(k string, v block) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(k) == 0 || len(k) > math.MaxUint16 || v.size > math.MaxUint32 || v.refs > math.MaxUint32 {
			return ErrInventory
		}
		if len(buf)+10+len(k) > 512<<10 {
			flush()
		}
		buf = binary.LittleEndian.AppendUint16(buf, uint16(len(k)))
		buf = binary.LittleEndian.AppendUint32(buf, uint32(v.size))
		buf = binary.LittleEndian.AppendUint32(buf, uint32(v.refs))
		buf = append(buf, k...)
		return nil
	}
	if full {
		for k, v := range g.blocks {
			if v.refs != 0 {
				if err := emit(k, v); err != nil {
					return Batch{}, err
				}
			}
		}
	} else {
		for k := range g.changed {
			if err := emit(k, g.blocks[k]); err != nil {
				return Batch{}, err
			}
		}
	}
	if len(buf) > 0 {
		flush()
	}
	return b, nil
}

func (img Image) slot(n int) string {
	if img.Alternate {
		return "alternate/" + strconv.Itoa(n)
	}
	return "page/" + strconv.Itoa(n)
}

func (b Batch) Write(ctx context.Context, p *Port) error {
	for i, data := range b.data {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := p.Save(b.Image.slot(i+b.first), data); err != nil {
			return err
		}
	}
	return nil
}

func Restore(ctx context.Context, p *Port, img Image) (*Reachability, error) {
	if img.Live < 0 || img.Rounds < 1 || img.Rounds > 32 {
		return nil, ErrInventory
	}
	g := NewReachability()
	g.blocks = make(map[string]block, min(img.Live, 1<<20))
	for i, hash := range img.Pages {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		data, err := p.Load(img.slot(i))
		if err != nil {
			return nil, err
		}
		if len(data) == 0 || temporal.HashPayload(data) != hash {
			return nil, ErrInventory
		}
		for len(data) > 0 {
			if len(data) < 10 {
				return nil, ErrInventory
			}
			n := int(binary.LittleEndian.Uint16(data))
			size := int(binary.LittleEndian.Uint32(data[2:]))
			refs := int(binary.LittleEndian.Uint32(data[6:]))
			if n == 0 || n > len(data)-10 || refs < 0 || size < 0 {
				return nil, ErrInventory
			}
			k := string(data[10 : 10+n])
			if refs == 0 {
				delete(g.blocks, k)
			} else {
				g.blocks[k] = block{size, refs}
			}
			data = data[10+n:]
		}
	}
	if len(g.blocks) != img.Live {
		return nil, ErrInventory
	}
	g.Commit()
	return g, nil
}

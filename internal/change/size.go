package change

// What a change and each of its values take in memory besides their text,
// as measured for decoded changes.
const (
	changeOverhead  = 512
	valueOverhead   = 96
	messageOverhead = 64
)

// Size is about the memory c takes.
func (c *Change) Size() int64 {
	return changeOverhead + c.Key.Size() + c.OldRow.Size() + c.NewRow.Size()
}

// Size is about the memory the values of r take.
func (r Row) Size() int64 {
	var n int64
	for name, v := range r {
		n += valueOverhead + int64(len(name)+len(v.Text))
	}
	return n
}

// Size is about the memory m takes.
func (m *Message) Size() int64 {
	return messageOverhead + int64(len(m.Prefix)+len(m.Content))
}

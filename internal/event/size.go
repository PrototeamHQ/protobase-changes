package event

// MinSize is a lower bound of the bytes c takes as JSON: the column names
// and text values of its rows, without quotes, escapes or anything else.
func (c Change) MinSize() int {
	n := 0
	for _, row := range [3]map[string]any{c.Key, c.OldRow, c.NewRow} {
		for column, v := range row {
			n += len(column)
			if s, ok := v.(string); ok {
				n += len(s)
			}
		}
	}
	return n
}

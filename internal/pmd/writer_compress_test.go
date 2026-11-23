package pmd

// Compress is compress for tests, failing loudly instead of returning an error
func (w *Writer) Compress(dst, src []byte) []byte {
	out, err := w.compress(dst, src)
	if err != nil {
		panic(err)
	}
	return out
}

package wire

import "io"

// WriteAll writes a complete protocol frame or returns an error. Keeping this
// shared prevents the SQL and replication adapters from drifting on partial I/O.
func WriteAll(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := writer.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(data) {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

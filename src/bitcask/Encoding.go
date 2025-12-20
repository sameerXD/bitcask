package bitcask

import (
	"encoding/binary"
	"fmt"
	"io"
)

type Record struct {
	key       []byte
	value     []byte
	tombstone bool
}

func EncodeRecordAt(file io.Writer, rec *Record) (int64, error) {
	keyLen := uint32(len(rec.key))
	valueLen := uint32(len(rec.value))
	recordSize := 4 + 4 + 1 + int64(keyLen) + int64(valueLen)

	if err := binary.Write(file, binary.LittleEndian, keyLen); err != nil {
		fmt.Printf("error while converting keylen to binary %s \n", err)
		return 0, err
	}

	if err := binary.Write(file, binary.LittleEndian, valueLen); err != nil {
		fmt.Printf("error while converting valuelen to binary %s \n", err)
		return 0, err
	}

	tombstone := byte(0)
	if rec.tombstone {
		tombstone = 1
	}
	if err := binary.Write(file, binary.LittleEndian, tombstone); err != nil {
		fmt.Printf("error while writing tombstone bytes into the file %s \n", err)
		return 0, err
	}

	if _, err := file.Write(rec.key); err != nil {
		fmt.Printf("error while writing key bytes into the file %s \n", err)
		return 0, err
	}

	if _, err := file.Write(rec.value); err != nil {
		fmt.Printf("error while writing value bytes into the file %s \n", err)
		return 0, err
	}

	return recordSize, nil
}

func (r *Record) Encode(w io.Writer) error {
	keyLen := uint32(len(r.key))
	valueLen := uint32(len(r.value))

	if err := binary.Write(w, binary.LittleEndian, keyLen); err != nil {
		fmt.Printf("error while converting keylen to binary %s \n", err)
		return err
	}

	if err := binary.Write(w, binary.LittleEndian, valueLen); err != nil {
		fmt.Printf("error while converting valuelen to binary %s \n", err)
		return err
	}

	tombstone := byte(0)
	if r.tombstone {
		tombstone = 1
	}
	if err := binary.Write(w, binary.LittleEndian, tombstone); err != nil {
		fmt.Printf("error while writing tombstone bytes into the file %s \n", err)
		return err
	}

	if _, err := w.Write(r.key); err != nil {
		fmt.Printf("error while writing key bytes into the file %s \n", err)
		return err
	}

	if _, err := w.Write(r.value); err != nil {
		fmt.Printf("error while writing value bytes into the file %s \n", err)
		return err
	}
	return nil
}

func DecodedRecord(r io.Reader) (*Record, error) {
	var keyLen, valLen uint32
	var tombstone byte
	if err := binary.Read(r, binary.LittleEndian, &keyLen); err != nil {
		return nil, err
	}
	if err := binary.Read(r, binary.LittleEndian, &valLen); err != nil {
		return nil, err
	}
	if err := binary.Read(r, binary.LittleEndian, &tombstone); err != nil {
		return nil, err
	}

	isTombstone := (tombstone == 1)

	key := make([]byte, keyLen)

	if _, err := io.ReadFull(r, key); err != nil {
		return nil, err
	}

	val := make([]byte, valLen)

	if _, err := io.ReadFull(r, val); err != nil {
		return nil, err
	}

	fmt.Println("value ", string(val))

	return &Record{
		key:       key,
		value:     val,
		tombstone: isTombstone,
	}, nil
}

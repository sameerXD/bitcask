package bitcask

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
)

type Entry struct {
	Offset    int64
	Size      int64
	Tombstone bool
}

type Store struct {
	file  *os.File
	index map[string]Entry
}

func Open(path string) (*Store, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, err
	}

	// store the open file os.file and the index empty map
	s := &Store{
		file:  f,
		index: make(map[string]Entry),
	}

	if err := s.BuildIndex(); err != nil {
		return nil, err
	}

	return s, nil
}

func (s *Store) BuildIndex() error {
	fmt.Println("building index")
	// rewind the file pointer to the beginning of the file
	_, err := s.file.Seek(0, io.SeekStart)
	if err != nil {
		return err
	}

	offset := int64(0)

	for {
		var keyLen uint32
		err := binary.Read(s.file, binary.LittleEndian, &keyLen)

		if err != nil {
			fmt.Println(err)
			break //end of the file or corrupted
		}

		var valLen uint32
		if err := binary.Read(s.file, binary.LittleEndian, &valLen); err != nil {
			break
		}

		var tombstone byte
		if err := binary.Read(s.file, binary.LittleEndian, &tombstone); err != nil {
			break
		}

		isTombstone := tombstone == 1

		recordSize := 4 + 4 + 1 + int64(keyLen) + int64(valLen)

		key := make([]byte, keyLen)
		if _, err := io.ReadFull(s.file, key); err != nil {
			break
		}

		fmt.Println("found key ", string(key))

		if _, err := s.file.Seek(int64(valLen), io.SeekCurrent); err != nil {
			break
		}

		// update index (latest value)
		s.index[string(key)] = Entry{
			Offset:    offset,
			Size:      recordSize,
			Tombstone: isTombstone,
		}

		offset += recordSize
	}
	return nil
}

func (s *Store) Put(key, value []byte) error {
	offset, _ := s.file.Seek(0, io.SeekEnd)

	r := &Record{
		key:       key,
		value:     value,
		tombstone: false,
	}

	if err := r.Encode(s.file); err != nil {
		return err
	}

	size := 4 + 4 + 1 + int64(len(key)) + int64(len(value))

	s.index[string(key)] = Entry{
		Offset: offset,
		Size:   size,
	}

	return nil
}

func (s *Store) Get(key []byte) ([]byte, error) {
	ent, exists := s.index[string(key)]
	if !exists {
		return nil, os.ErrNotExist
	}

	if ent.Tombstone {
		return nil, fmt.Errorf("this key is deleted")
	}

	if _, err := s.file.Seek(ent.Offset, io.SeekStart); err != nil {
		fmt.Println("error while seeking the file")
		return nil, err
	}

	rec, err := DecodedRecord(s.file)
	if err != nil {
		return nil, err
	}

	return rec.value, nil

}

func (s *Store) Delete(key []byte) (uint8, error) {
	ent, exists := s.index[string(key)]

	if !exists {
		return 0, fmt.Errorf("key does not exists")
	}

	if ent.Tombstone {
		return 0, fmt.Errorf("key is already deleted")
	}
	offset, err := s.file.Seek(0, io.SeekEnd)

	if err != nil {
		return 0, fmt.Errorf("error whike seeking the file")
	}

	size := 4 + 4 + 1 + len(key)

	rec := &Record{
		key:       key,
		tombstone: true,
	}

	if err := rec.Encode(s.file); err != nil {
		return 0, fmt.Errorf("err while encoding tombstone")
	}

	s.index[string(key)] = Entry{
		Offset:    offset,
		Tombstone: true,
		Size:      int64(size),
	}

	return 1, nil
}

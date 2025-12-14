package bitcask

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
)

/*
*

	added tombstone to keep deleted keys in ram
	so that while any key while merging segments
	do not come back to life.

*
*/
type Entry struct {
	Offset    int64
	Size      int64
	Tombstone bool
	FileId    int
}

type Store struct {
	dir          string
	activeFile   *os.File
	activeFileId int
	index        map[string]Entry
	segments     []int
	mu           sync.RWMutex
}

func (s *Store) GetNextSegmentId() int {
	return s.activeFileId + 1
}

func segmentPath(dir string, id int) string {
	return filepath.Join(dir, fmt.Sprintf("data-%06d.data", id))
}

func Open(dir string) (*Store, error) {
	store := &Store{
		dir:      dir,
		segments: []int{},
		index:    map[string]Entry{},
	}

	manifest, err := ReadManifest(dir)
	if err != nil {
		return nil, err
	}

	if manifest.Active == 0 {
		activeId := 1
		activePath := segmentPath(dir, activeId)

		file, err := os.Create(activePath)
		if err != nil {
			return nil, err
		}

		store.activeFile = file
		store.activeFileId = activeId

		manifest.Active = activeId
		manifest.Segments = []int{activeId}
		WriteManifest(dir, manifest)
		return store, nil
	}

	for _, id := range manifest.Segments {
		path := segmentPath(dir, id)

		if id == manifest.Active {
			file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)

			if err != nil {
				return nil, err
			}

			store.activeFile = file
			store.activeFileId = id
		} else {
			store.segments = append(store.segments, id)
		}
	}

	if err := store.BuildIndex(); err != nil {
		return nil, err
	}
	return store, nil
}

func (s *Store) rotateActice() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	oldId := s.activeFileId
	s.activeFile.Sync()
	s.activeFile.Close()

	s.segments = slices.DeleteFunc(s.segments, func(segmentId int) bool {
		return segmentId != oldId
	})

	newId := s.GetNextSegmentId()
	newFile, err := os.Create(segmentPath(s.dir, newId))
	if err != nil {
		return err
	}

	s.activeFile = newFile
	s.activeFileId = newId

	manifest, _ := ReadManifest(s.dir)
	manifest.Active = newId
	manifest.Segments = append(manifest.Segments, newId)

	return WriteManifest(s.dir, manifest)
}

func (s *Store) BuildIndex() error {
	fmt.Println("building index")

	for _, id := range s.segments {
		var file *os.File
		var err error
		file, err = os.Open(segmentPath(s.dir, id))
		if err != nil {
			return err
		}

		_, err = file.Seek(0, io.SeekStart)
		if err != nil {
			return err
		}

		offset := int64(0)

		for {
			var keyLen uint32
			err := binary.Read(file, binary.LittleEndian, &keyLen)

			if err != nil {
				fmt.Println(err)
				break //end of the file or corrupted
			}

			var valLen uint32
			if err := binary.Read(file, binary.LittleEndian, &valLen); err != nil {
				break
			}

			var tombstone byte
			if err := binary.Read(file, binary.LittleEndian, &tombstone); err != nil {
				break
			}

			isTombstone := tombstone == 1

			recordSize := 4 + 4 + 1 + int64(keyLen) + int64(valLen)

			key := make([]byte, keyLen)
			if _, err := io.ReadFull(file, key); err != nil {
				break
			}

			fmt.Println("found key ", string(key))

			if _, err := file.Seek(int64(valLen), io.SeekCurrent); err != nil {
				break
			}

			s.index[string(key)] = Entry{
				Offset:    offset,
				Size:      recordSize,
				Tombstone: isTombstone,
				FileId:    id,
			}

			offset += recordSize
		}

	}

	// rewind the file pointer to the beginning of the file
	_, err := s.activeFile.Seek(0, io.SeekStart)
	if err != nil {
		return err
	}

	offset := int64(0)

	for {
		var keyLen uint32
		err := binary.Read(s.activeFile, binary.LittleEndian, &keyLen)

		if err != nil {
			fmt.Println(err)
			break //end of the file or corrupted
		}

		var valLen uint32
		if err := binary.Read(s.activeFile, binary.LittleEndian, &valLen); err != nil {
			break
		}

		var tombstone byte
		if err := binary.Read(s.activeFile, binary.LittleEndian, &tombstone); err != nil {
			break
		}

		isTombstone := tombstone == 1

		recordSize := 4 + 4 + 1 + int64(keyLen) + int64(valLen)

		key := make([]byte, keyLen)
		if _, err := io.ReadFull(s.activeFile, key); err != nil {
			break
		}

		fmt.Println("found key ", string(key))

		if _, err := s.activeFile.Seek(int64(valLen), io.SeekCurrent); err != nil {
			break
		}

		// update index (latest value)
		s.index[string(key)] = Entry{
			Offset:    offset,
			Size:      recordSize,
			Tombstone: isTombstone,
			FileId:    s.activeFileId,
		}

		offset += recordSize
	}

	return nil
}

func (s *Store) Put(key, value []byte) error {
	offset, _ := s.activeFile.Seek(0, io.SeekEnd)

	r := &Record{
		key:       key,
		value:     value,
		tombstone: false,
	}

	if err := r.Encode(s.activeFile); err != nil {
		return err
	}

	size := 4 + 4 + 1 + int64(len(key)) + int64(len(value))

	s.index[string(key)] = Entry{
		Offset: offset,
		Size:   size,
		FileId: s.activeFileId,
	}

	fileInfo, _ := s.activeFile.Stat()
	fmt.Printf("current size of file is ", fileInfo.Size())
	if fileInfo.Size() > 10 {
		s.rotateActice()
	}
	return nil
}

func (s *Store) Get(key []byte) ([]byte, error) {
	s.mu.RLock()
	ent, exists := s.index[string(key)]
	s.mu.RUnlock()

	println(exists, key)

	if !exists {
		return nil, os.ErrNotExist
	}

	if ent.Tombstone {
		return nil, fmt.Errorf("this key is deleted")
	}

	var file *os.File
	var err error

	if ent.FileId == s.activeFileId {
		file = s.activeFile
	} else {
		file, err = os.Open(segmentPath(s.dir, ent.FileId))
		if err != nil {
			return nil, err
		}
		defer file.Close()
	}

	if _, err := file.Seek(ent.Offset, io.SeekStart); err != nil {
		fmt.Println("error while seeking the file", err)
		return nil, err
	}

	rec, err := DecodedRecord(file)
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
	offset, err := s.activeFile.Seek(0, io.SeekEnd)

	if err != nil {
		return 0, fmt.Errorf("error whike seeking the file")
	}

	size := 4 + 4 + 1 + len(key)

	rec := &Record{
		key:       key,
		tombstone: true,
	}

	if err := rec.Encode(s.activeFile); err != nil {
		return 0, fmt.Errorf("err while encoding tombstone")
	}

	s.index[string(key)] = Entry{
		Offset:    offset,
		Tombstone: true,
		Size:      int64(size),
		FileId:    s.activeFileId,
	}

	fileInfo, _ := s.activeFile.Stat()
	fmt.Printf("current size of file is ", fileInfo.Size())

	if fileInfo.Size() > 10 {
		s.rotateActice()
	}
	return 1, nil
}

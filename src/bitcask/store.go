package bitcask

import (
	"encoding/binary"
	"fmt"
	"io"
	"maps"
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
	compacting   bool
	compMu       sync.Mutex
}

func (s *Store) GetNextSegmentId() int {
	var maxIndexOfSegment = -1

	for _, id := range s.segments {
		if id >= maxIndexOfSegment {
			maxIndexOfSegment = id
		}
	}
	return maxIndexOfSegment + 1
}

func segmentPath(dir string, id int) string {
	return filepath.Join(dir, fmt.Sprintf("data-%06d.data", id))
}

func CreateManifestAndActiveFile(store *Store, manifest *Manifest) error {
	newActiveSegemntId := 1
	newActiceSegmentPath := segmentPath(store.dir, newActiveSegemntId)

	newActiveSegment, err := os.Create(newActiceSegmentPath)
	if err != nil {
		return err
	}

	store.activeFile = newActiveSegment
	store.activeFileId = newActiveSegemntId
	store.segments = []int{newActiveSegemntId}
	manifest.Active = newActiveSegemntId
	manifest.Segments = []int{newActiveSegemntId}
	WriteManifest(store.dir, manifest)
	return nil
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
		if err := CreateManifestAndActiveFile(store, manifest); err != nil {
			return nil, err
		}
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
		}
		store.segments = append(store.segments, id)
	}

	if err := store.BuildIndex(); err != nil {
		return nil, err
	}
	return store, nil
}

func (s *Store) rotateActice() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// oldId := s.activeFileId
	s.activeFile.Sync()
	s.activeFile.Close()

	newId := s.GetNextSegmentId()
	newFile, err := os.Create(segmentPath(s.dir, newId))
	if err != nil {
		return err
	}

	s.activeFile = newFile
	s.activeFileId = newId
	s.segments = append(s.segments, newId)
	manifest, _ := ReadManifest(s.dir)
	manifest.Active = newId
	manifest.Segments = append(manifest.Segments, newId)
	if err := WriteManifest(s.dir, manifest); err != nil {
		return err
	}
	go s.tryCompact()
	return nil
}

func (s *Store) BuildIndexFromFile(file *os.File, fileId int) error {
	// rewind the file pointer to the beginning of the file
	_, err := file.Seek(0, io.SeekStart)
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
			FileId:    fileId,
		}

		offset += recordSize
	}
	return nil
}

func (s *Store) BuildIndex() error {
	fmt.Println("building index")

	for _, id := range s.segments {
		file, err := os.Open(segmentPath(s.dir, id))
		if err != nil {
			return err
		}
		if err := s.BuildIndexFromFile(file, id); err != nil {
			return err
		}
	}

	if err := s.BuildIndexFromFile(s.activeFile, s.activeFileId); err != nil {
		return err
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
		Offset:    offset,
		Size:      size,
		FileId:    s.activeFileId,
		Tombstone: false,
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

func (s *Store) Truncate() error {
	for _, id := range s.segments {
		fmt.Println("removing file := ", id)
		if err := os.Remove(segmentPath(s.dir, id)); err != nil {
			return err
		}
	}

	manifest, err := ReadManifest(s.dir)
	if err != nil {
		return err
	}

	s.index = map[string]Entry{}
	if err := CreateManifestAndActiveFile(s, manifest); err != nil {
		return err
	}

	return nil
}

/*
*

	filter out the non active segments and only loop through its keys.
	because lets say if u only loop keys which are not part of active segment
	and in the mean time there is a new segment created and you will accidently loop through it.
	so initially filter out the immutable segments bec at any perticular time there can be a new active segment.

*
*/
func (s *Store) Compaction() error {
	manifest, err := ReadManifest(s.dir)
	if err != nil {
		return err
	}

	// collect all immutable files
	compactSet := []int{}
	for _, fileId := range manifest.Segments {
		if fileId != s.activeFileId {
			compactSet = append(compactSet, fileId)
		}
	}

	if len(compactSet) == 0 {
		return nil
	}

	// create new segment which will have the compacted data
	newSegmentId := s.GetNextSegmentId()
	tempPath := segmentPath(s.dir, newSegmentId) + ".tmp"
	newSegmentFile, err := os.Create(tempPath)

	if err != nil {
		return err
	}

	newIndex := map[string]Entry{}
	offset := int64(0)

	// take snapshot of s.index
	s.mu.RLock()
	indexSnapshot := make(map[string]Entry, len(s.index))
	maps.Copy(indexSnapshot, s.index)
	s.mu.RUnlock()

	// compact the keys in immutable files into the new segment while ignoring the tombstone values
	// create data in new index file for the new compacted file
	for key, entry := range indexSnapshot {
		isFileIdActice := !slices.Contains(compactSet, entry.FileId)
		if isFileIdActice {
			continue
		}

		if entry.Tombstone {
			continue
		}

		oldFile, err := os.Open(segmentPath(s.dir, entry.FileId))
		if err != nil {
			return err
		}

		if _, err := oldFile.Seek(entry.Offset, io.SeekStart); err != nil {
			oldFile.Close()
			return err
		}

		rec, err := DecodedRecord(oldFile)
		oldFile.Close()
		if err != nil {
			return err
		}

		written, err := EncodeRecordAt(newSegmentFile, rec)
		if err != nil {
			return err
		}

		newIndex[key] = Entry{
			Offset:    offset,
			Size:      written,
			Tombstone: false,
			FileId:    newSegmentId,
		}
		offset += written
	}

	// sync and close the new compacted file
	newSegmentFile.Sync()
	newSegmentFile.Close()
	finalPath := segmentPath(s.dir, newSegmentId)
	os.Rename(tempPath, finalPath)

	// replace the new index keys with the ones in ram
	s.mu.Lock()
	for key, newEnt := range newIndex {
		cur := s.index[key]

		if slices.Contains(compactSet, cur.FileId) {
			s.index[key] = newEnt
		}
	}
	s.mu.Unlock()

	// update the manifest file and ram active segments
	newSegments := []int{manifest.Active, newSegmentId}

	s.mu.Lock()
	s.segments = newSegments
	s.mu.Unlock()

	manifest.Segments = newSegments
	if err := WriteManifest(s.dir, manifest); err != nil {
		return err
	}

	// remove the old segments
	for _, fileId := range compactSet {
		if err := os.Remove(segmentPath(s.dir, fileId)); err != nil {
			return err
		}
	}

	return nil
}

func (s *Store) tryCompact() {
	fmt.Println("Inside Compaction")
	s.compMu.Lock()
	if s.compacting {
		s.compMu.Unlock()
		fmt.Println("Compaction already going on :")
		return
	}
	s.compacting = true
	s.compMu.Unlock()

	defer func() {
		s.compMu.Lock()
		s.compacting = false
		s.compMu.Unlock()
	}()

	manifest, err := ReadManifest(s.dir)
	if err != nil {
		return
	}

	if len(manifest.Segments) < 5 {
		return
	}

	fmt.Println("Running Compaction")
	if err := s.Compaction(); err != nil {
		fmt.Println("Compaction error :", err)
	}
}

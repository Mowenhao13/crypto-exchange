package main

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	itchreplay "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/itch"
	itchpartition "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/partition"
)

type chunkWriter struct {
	id     int
	file   *os.File
	writer *bufio.Writer
	count  uint64
}

type manifest struct {
	Version        int      `json:"version"`
	Source         string   `json:"source"`
	Plan           string   `json:"plan"`
	PartitionCount int      `json:"partition_count"`
	Partitions     []uint64 `json:"partition_messages"`
	GeneratedAt    string   `json:"generated_at"`
}

func main() {
	source := flag.String("source", "", "NASDAQ ITCH gzip or plain source")
	planPath := flag.String("partition-plan", "", "static partition plan JSON")
	output := flag.String("output", "", "output directory")
	flag.Parse()
	if *source == "" || *planPath == "" || *output == "" {
		fmt.Fprintln(os.Stderr, "source, partition-plan, and output are required")
		os.Exit(64)
	}
	if err := split(*source, *planPath, *output); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func split(source, planPath, output string) error {
	plan, err := itchpartition.Load(planPath)
	if err != nil {
		return err
	}
	routes := plan.PartitionByStock()
	temp := output + ".tmp"
	if _, err := os.Stat(output); err == nil {
		return fmt.Errorf("output already exists: %s", output)
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := os.RemoveAll(temp); err != nil {
		return fmt.Errorf("reset temporary output: %w", err)
	}
	if err := os.MkdirAll(temp, 0o750); err != nil {
		return fmt.Errorf("create temporary output: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.RemoveAll(temp)
		}
	}()

	writers := make([]chunkWriter, plan.PartitionCount)
	for id := range writers {
		path := filepath.Join(temp, itchpartition.ChunkFilename(id))
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
		if err != nil {
			return fmt.Errorf("create partition %d: %w", id, err)
		}
		writers[id] = chunkWriter{
			id:     id,
			file:   file,
			writer: bufio.NewWriterSize(file, 1<<20),
		}
	}

	reader, err := itchreplay.Open(source)
	if err != nil {
		return err
	}
	defer reader.Close()
	for {
		frame, message, ok, err := reader.NextRaw()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
		if frame[0] == 'R' {
			for index := range writers {
				if err := writeFrame(writers[index].writer, frame); err != nil {
					return fmt.Errorf("write directory to partition %d: %w", index, err)
				}
			}
			continue
		}
		if !ok {
			continue
		}
		partitionID, found := routes[message.StockLocate]
		if !found {
			continue
		}
		if err := writeFrame(writers[partitionID].writer, frame); err != nil {
			return fmt.Errorf("write partition %d: %w", partitionID, err)
		}
		writers[partitionID].count++
	}

	counts := make([]uint64, len(writers))
	for index := range writers {
		counts[index] = writers[index].count
		if err := writers[index].writer.Flush(); err != nil {
			return fmt.Errorf("flush partition %d: %w", index, err)
		}
		if err := writers[index].file.Sync(); err != nil {
			return fmt.Errorf("sync partition %d: %w", index, err)
		}
		if err := writers[index].file.Close(); err != nil {
			return fmt.Errorf("close partition %d: %w", index, err)
		}
	}

	metadata := manifest{
		Version:        1,
		Source:         source,
		Plan:           planPath,
		PartitionCount: plan.PartitionCount,
		Partitions:     counts,
		GeneratedAt:    time.Now().UTC().Format(time.RFC3339Nano),
	}
	metadataFile, err := os.OpenFile(
		filepath.Join(temp, "manifest.json"),
		os.O_CREATE|os.O_EXCL|os.O_WRONLY,
		0o640,
	)
	if err != nil {
		return fmt.Errorf("create manifest: %w", err)
	}
	encoder := json.NewEncoder(metadataFile)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(metadata); err != nil {
		_ = metadataFile.Close()
		return fmt.Errorf("encode manifest: %w", err)
	}
	if err := metadataFile.Sync(); err != nil {
		_ = metadataFile.Close()
		return fmt.Errorf("sync manifest: %w", err)
	}
	if err := metadataFile.Close(); err != nil {
		return fmt.Errorf("close manifest: %w", err)
	}
	if err := os.Rename(temp, output); err != nil {
		return fmt.Errorf("publish partitioned source: %w", err)
	}
	committed = true
	return nil
}

func writeFrame(writer *bufio.Writer, frame []byte) error {
	if len(frame) > 0xffff {
		return fmt.Errorf("frame length %d exceeds uint16", len(frame))
	}
	var size [2]byte
	binary.BigEndian.PutUint16(size[:], uint16(len(frame)))
	if _, err := writer.Write(size[:]); err != nil {
		return err
	}
	_, err := writer.Write(frame)
	return err
}

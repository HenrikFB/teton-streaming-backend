package alarm

import (
	"encoding/json"
	"fmt"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

// Record tags in the alarm log. They are part of the file format.
const (
	tagAlarm      = 'a'
	tagCheckpoint = 'c'
)

// Log is the append-only alarm log. It holds every alarm in ID order and the
// lane's checkpoints between them. Both kinds share one log, so after a crash
// a surviving checkpoint always comes with every alarm written before it.
type Log struct {
	blobs *wal.Blobs
}

type storedAlarm struct {
	ID           int64   `json:"id"`
	EventID      string  `json:"event_id"`
	DeviceID     string  `json:"device_id"`
	RoomID       string  `json:"room_id"`
	TsMs         int64   `json:"ts_ms"`
	Confidence   float64 `json:"confidence"`
	ReceivedAtMs int64   `json:"received_at_ms"`
	Late         bool    `json:"late,omitempty"`
}

type storedCheckpoint struct {
	Offset int64 `json:"offset"`
}

// OpenLog recovers the alarm log in dir, creating it if needed.
func OpenLog(dir string, opts wal.Options) (*Log, wal.Recovery, error) {
	blobs, rec, err := wal.OpenBlobs(dir, opts)
	if err != nil {
		return nil, wal.Recovery{}, err
	}
	return &Log{blobs: blobs}, rec, nil
}

// AppendAlarms writes alarms as one commit. On error none of them are stored.
func (l *Log) AppendAlarms(alarms []Alarm) error {
	payloads := make([][]byte, len(alarms))
	for i, a := range alarms {
		p, err := encode(tagAlarm, storedAlarm(a))
		if err != nil {
			return err
		}
		payloads[i] = p
	}
	_, err := l.blobs.Append(payloads)
	return err
}

// AppendCheckpoint records that the lane has handled every fall below offset.
func (l *Log) AppendCheckpoint(offset int64) error {
	p, err := encode(tagCheckpoint, storedCheckpoint{Offset: offset})
	if err != nil {
		return err
	}
	_, err = l.blobs.Append([][]byte{p})
	return err
}

// Load reads the whole log: the alarms in ID order and the newest checkpoint,
// 0 when there is none.
func (l *Log) Load() (alarms []Alarm, checkpoint int64, err error) {
	it := l.blobs.ReadFrom(0)
	for {
		b, ok := it.Next()
		if !ok {
			break
		}
		if len(b.Payload) == 0 {
			return nil, 0, fmt.Errorf("alarm log: empty record at offset %d", b.Offset)
		}
		body := b.Payload[1:]
		switch b.Payload[0] {
		case tagAlarm:
			var a storedAlarm
			if err := json.Unmarshal(body, &a); err != nil {
				return nil, 0, fmt.Errorf("alarm log: offset %d: %w", b.Offset, err)
			}
			alarms = append(alarms, Alarm(a))
		case tagCheckpoint:
			var c storedCheckpoint
			if err := json.Unmarshal(body, &c); err != nil {
				return nil, 0, fmt.Errorf("alarm log: offset %d: %w", b.Offset, err)
			}
			checkpoint = max(checkpoint, c.Offset)
		default:
			return nil, 0, fmt.Errorf("alarm log: unknown record tag %q at offset %d", b.Payload[0], b.Offset)
		}
	}
	if err := it.Err(); err != nil {
		return nil, 0, err
	}
	return alarms, checkpoint, nil
}

// Close flushes and closes the log.
func (l *Log) Close() error {
	return l.blobs.Close()
}

func encode(tag byte, v any) ([]byte, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("alarm log: encode: %w", err)
	}
	return append([]byte{tag}, body...), nil
}

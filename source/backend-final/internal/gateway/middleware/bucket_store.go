package middleware

import (
	"hash/fnv"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

const bucketShards = 64

type userBucket struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

type bucketPartition struct {
	mu      sync.Mutex
	buckets map[int64]*userBucket
}

type bucketStore struct {
	rate    rate.Limit
	burst   int
	parts   [bucketShards]bucketPartition
	stop    chan struct{}
	closeMu sync.Once
}

func newBucketStore(perSecond float64, burst int) *bucketStore {
	if perSecond <= 0 {
		perSecond = 20
	}
	if burst <= 0 {
		burst = int(perSecond * 2)
	}
	if burst <= 0 {
		burst = 1
	}
	s := &bucketStore{
		rate:  rate.Limit(perSecond),
		burst: burst,
		stop:  make(chan struct{}),
	}
	for i := range s.parts {
		s.parts[i].buckets = make(map[int64]*userBucket)
	}
	go s.evictLoop()
	return s
}

func (s *bucketStore) allow(userID int64, now time.Time) bool {
	part := s.partition(userID)
	part.mu.Lock()
	b := part.buckets[userID]
	if b == nil {
		b = &userBucket{limiter: rate.NewLimiter(s.rate, s.burst)}
		part.buckets[userID] = b
	}
	b.lastSeen = now
	part.mu.Unlock()
	return b.limiter.AllowN(now, 1)
}

func (s *bucketStore) partition(userID int64) *bucketPartition {
	h := fnv.New32a()
	var buf [8]byte
	for i := 0; i < 8; i++ {
		buf[i] = byte(userID >> (8 * i))
	}
	_, _ = h.Write(buf[:])
	return &s.parts[h.Sum32()%bucketShards]
}

func (s *bucketStore) evictLoop() {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case now := <-ticker.C:
			s.evict(now.Add(-10 * time.Minute))
		}
	}
}

func (s *bucketStore) evict(before time.Time) {
	for i := range s.parts {
		p := &s.parts[i]
		p.mu.Lock()
		for uid, b := range p.buckets {
			if b.lastSeen.Before(before) {
				delete(p.buckets, uid)
			}
		}
		p.mu.Unlock()
	}
}

func (s *bucketStore) close() {
	s.closeMu.Do(func() { close(s.stop) })
}

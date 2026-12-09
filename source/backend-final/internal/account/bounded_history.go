package account

const defaultAccountHistoryLimit = 131_072

type boundedKeyQueue[K comparable] struct {
	keys []K
	next int
}

func (q *boundedKeyQueue[K]) add(key K, limit int, evict func(K)) {
	if limit <= 0 {
		return
	}
	if len(q.keys) < limit {
		q.keys = append(q.keys, key)
		return
	}
	evicted := q.keys[q.next]
	q.keys[q.next] = key
	q.next = (q.next + 1) % len(q.keys)
	if evict != nil {
		evict(evicted)
	}
}

func (q *boundedKeyQueue[K]) order() []K {
	if len(q.keys) == 0 {
		return nil
	}
	if q.next == 0 {
		return append([]K(nil), q.keys...)
	}
	result := make([]K, 0, len(q.keys))
	result = append(result, q.keys[q.next:]...)
	result = append(result, q.keys[:q.next]...)
	return result
}

func (q *boundedKeyQueue[K]) reset(keys []K, limit int) {
	q.keys = nil
	q.next = 0
	if limit <= 0 || len(keys) == 0 {
		return
	}
	if len(keys) > limit {
		keys = keys[len(keys)-limit:]
	}
	q.keys = append([]K(nil), keys...)
}

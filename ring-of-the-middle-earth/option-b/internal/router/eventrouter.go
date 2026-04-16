package router

// RouteKafkaTopicToSides implements information asymmetry for SSE fan-out (spec §30).
func RouteKafkaTopicToSides(topic string, payload []byte, lightCh, darkCh chan<- []byte) {
	switch topic {
	case "game.ring.position":
		select {
		case lightCh <- append([]byte(nil), payload...):
		default:
		}
	case "game.ring.detection":
		select {
		case darkCh <- append([]byte(nil), payload...):
		default:
		}
	case "game.broadcast":
		select {
		case lightCh <- append([]byte(nil), payload...):
		default:
		}
		stripped, err := StripRingBearerFromSnapshotBytes(payload)
		if err != nil {
			stripped = payload
		}
		select {
		case darkCh <- stripped:
		default:
		}
	case "game.events.unit", "game.events.region", "game.events.path":
		p := append([]byte(nil), payload...)
		select {
		case lightCh <- p:
		default:
		}
		select {
		case darkCh <- append([]byte(nil), payload...):
		default:
		}
	default:
		// unknown topics ignored
	}
}

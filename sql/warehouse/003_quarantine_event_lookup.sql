-- Replays re-deliver invalid events under new Kafka offsets (new bronze_id). The transformer looks
-- them up by event_id so a replayed invalid event counts as a duplicate, not a second quarantine entry.
CREATE INDEX ix_quarantine_event_id ON quarantine.events (event_id);

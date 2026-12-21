"""Enregistre la progression des requêtes (débit, watermark, lignes rejetées) dans query_progress."""
from __future__ import annotations

import logging

from pyspark.sql.streaming import StreamingQueryListener

from .sinks import execute

log = logging.getLogger("atc_stream.listener")

SQL = """
INSERT INTO query_progress (run_id, query_name, batch_id, num_input_rows, input_rows_per_sec,
  processed_rows_per_sec, trigger_ms, watermark, rows_dropped_by_watermark, state_rows)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s::timestamptz, %s, %s)
ON CONFLICT (run_id, query_name, batch_id) DO UPDATE SET
  num_input_rows = EXCLUDED.num_input_rows, watermark = EXCLUDED.watermark,
  rows_dropped_by_watermark = EXCLUDED.rows_dropped_by_watermark, state_rows = EXCLUDED.state_rows,
  recorded_at = now()"""


class ProgressListener(StreamingQueryListener):
    def __init__(self, pg_params: dict, run_id: str):
        super().__init__()
        self.pg_params, self.run_id = pg_params, run_id

    def onQueryStarted(self, event):
        log.info("requête démarrée : %s (id=%s)", event.name, event.id)

    def onQueryProgress(self, event):
        p = event.progress
        try:
            ops = p.stateOperators or []
            wm = (p.eventTime or {}).get("watermark")
            if wm == "1970-01-01T00:00:00.000Z":
                wm = None  # pas encore de watermark
            execute(self.pg_params, SQL, (
                self.run_id, p.name or str(p.id), p.batchId, p.numInputRows,
                p.inputRowsPerSecond, p.processedRowsPerSecond,
                (p.durationMs or {}).get("triggerExecution"), wm,
                sum(o.numRowsDroppedByWatermark for o in ops) if ops else None,
                sum(o.numRowsTotal for o in ops) if ops else None))
        except Exception:  # la supervision ne doit jamais arrêter le pipeline
            log.exception("écriture de query_progress impossible")

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        log.info("requête terminée : id=%s exception=%s", event.id, event.exception)

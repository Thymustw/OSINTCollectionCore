BEGIN READ ONLY;
COPY (
  SELECT json_build_object(
    'document_id', d.document_id,
    'chunks', (SELECT json_agg(json_build_object('id',c.id,'seq',c.seq,'start_char',c.start_char,'end_char',c.end_char,'strategy',c.strategy,'strategy_version',c.strategy_version) ORDER BY c.seq) FROM document_chunks c WHERE c.document_id=d.document_id),
    'mentions', COALESCE((SELECT json_agg(json_build_object('entity_id', COALESCE(en.merged_into, e.entity_id), 'offset', e.text_offset)) FROM entity_extractions e JOIN entities en ON en.id=e.entity_id WHERE e.object_id=d.document_id AND e.text_offset IS NOT NULL), '[]'::json)
  )::text
  FROM (SELECT DISTINCT document_id FROM document_chunks) d
) TO STDOUT;
ROLLBACK;

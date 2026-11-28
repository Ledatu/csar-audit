package store

// The digest is an audit storage contract, matching the JSONB equality used by
// BatchInsert. In particular, 1, 1.0 and 1e0 compare equal; SQL NULL is distinct
// from JSON null. The column projection deliberately excludes future columns.
const retirementIdentitySchema = `
SET LOCAL lock_timeout='3s';
CREATE TABLE audit_retired_events (
 id uuid PRIMARY KEY, fingerprint bytea NOT NULL CHECK(octet_length(fingerprint)=32),
 received_at timestamptz, job_id uuid NOT NULL
);
CREATE INDEX audit_retired_events_job ON audit_retired_events(job_id);
CREATE FUNCTION audit_identity_json_v1(v jsonb) RETURNS jsonb
 LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,__SCHEMA__,pg_temp AS $$
DECLARE result jsonb;
BEGIN
 CASE jsonb_typeof(v)
 WHEN 'number' THEN RETURN to_jsonb(trim_scale((v #>> '{}')::numeric));
 WHEN 'array' THEN
  SELECT coalesce(jsonb_agg(audit_identity_json_v1(value) ORDER BY ord),'[]'::jsonb)
  INTO result FROM jsonb_array_elements(v) WITH ORDINALITY AS a(value,ord);
 WHEN 'object' THEN
  SELECT coalesce(jsonb_object_agg(key,audit_identity_json_v1(value)),'{}'::jsonb)
  INTO result FROM jsonb_each(v);
 ELSE RETURN v;
 END CASE;
 RETURN result;
END $$;
CREATE FUNCTION audit_identity_v1(e audit_events) RETURNS bytea
 LANGUAGE sql IMMUTABLE SET search_path=pg_catalog,__SCHEMA__,pg_temp AS $$
 SELECT sha256(convert_to(audit_identity_json_v1(jsonb_build_array(
 e.service,e.actor,e.action,e.target_type,e.target_id,e.scope_type,e.scope_id,
 jsonb_build_array(e.before_state IS NULL,e.before_state),
 jsonb_build_array(e.after_state IS NULL,e.after_state),
 jsonb_build_array(e.metadata IS NULL,e.metadata),e.request_id,e.client_ip,
 extract(epoch FROM e.created_at),
 jsonb_build_array(e.caller IS NULL,e.caller),
 jsonb_build_array(e.origin_caller IS NULL,e.origin_caller),
 e.operation_id,e.parent_operation_id,e.trace_id))::text,'UTF8'))
$$;
-- UUID high bits preserve ID lock order even when two UUIDs share a lock key.
CREATE FUNCTION audit_identity_lock(id uuid) RETURNS void
 LANGUAGE sql VOLATILE SET search_path=pg_catalog AS $$
 SELECT pg_advisory_xact_lock(('x'||substr(replace(id::text,'-',''),1,16))::bit(64)::bigint)
$$;
CREATE FUNCTION audit_check_retired_insert() RETURNS trigger
 LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,__SCHEMA__,pg_temp AS $$
DECLARE existing bytea;
BEGIN
 PERFORM audit_identity_lock(NEW.id);
 SELECT fingerprint INTO existing FROM audit_retired_events WHERE id=NEW.id;
 IF FOUND THEN
  IF existing IS DISTINCT FROM audit_identity_v1(NEW) THEN
   RAISE EXCEPTION 'audit event conflicts with archived identity'
    USING ERRCODE='P4001',DETAIL=NEW.id::text;
  END IF;
  RETURN NULL;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER audit_check_retired_insert BEFORE INSERT ON audit_events
 FOR EACH ROW EXECUTE FUNCTION audit_check_retired_insert();
CREATE FUNCTION audit_check_retired_delete() RETURNS trigger
 LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,__SCHEMA__,pg_temp AS $$
BEGIN
 PERFORM audit_identity_lock(OLD.id);
 IF NOT EXISTS(SELECT 1 FROM audit_retired_events r WHERE r.id=OLD.id
  AND r.fingerprint=audit_identity_v1(OLD) AND r.received_at IS NOT DISTINCT FROM OLD.received_at) THEN
  RAISE EXCEPTION 'audit deletion requires matching retirement identity' USING ERRCODE='23514';
 END IF;
 RETURN OLD;
END $$;
CREATE TRIGGER audit_check_retired_delete BEFORE DELETE ON audit_events
 FOR EACH ROW EXECUTE FUNCTION audit_check_retired_delete();
REVOKE ALL ON FUNCTION audit_check_retired_insert(),audit_check_retired_delete(),audit_identity_lock(uuid),audit_identity_json_v1(jsonb),audit_identity_v1(audit_events) FROM PUBLIC;
`

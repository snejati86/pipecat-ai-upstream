-- Test-only implementation of Pipecat 1.18's five-function isolated PGMQ contract.
-- Run with psql -v fixture_role=... in a fresh fixture database with pgmq installed.
-- The application role receives only wrapper access. A deployment supplies its own
-- migrations and capability policy.
BEGIN;
CREATE SCHEMA pipecat_test_gateway;
CREATE TABLE pipecat_test_gateway.peers (
    queue_name text PRIMARY KEY,
    channel text NOT NULL
);
CREATE FUNCTION pipecat_test_gateway.assert_member(q text, ch text) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM 1 FROM pipecat_test_gateway.peers
        WHERE queue_name = q AND channel = ch FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'not a channel member'; END IF;
END
$$;

CREATE FUNCTION public.bus_join(ch text) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE q text := 'b_' || replace(gen_random_uuid()::text, '-', '');
BEGIN
    PERFORM pgmq.create(q);
    INSERT INTO pipecat_test_gateway.peers VALUES (q, ch);
    RETURN q;
END
$$;

CREATE FUNCTION public.bus_publish(ch text, q text, payload jsonb) RETURNS bigint[]
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE peer text; ids bigint[] := '{}';
BEGIN
    PERFORM pipecat_test_gateway.assert_member(q, ch);
    FOR peer IN SELECT queue_name FROM pipecat_test_gateway.peers
        WHERE channel = ch AND queue_name <> q ORDER BY queue_name FOR SHARE LOOP
        ids := array_append(ids, pgmq.send(peer, payload));
    END LOOP;
    RETURN ids;
END
$$;

CREATE FUNCTION public.bus_subscribe(q text, ch text, vt integer, qty integer, seconds integer)
RETURNS TABLE(msg_id bigint, message jsonb)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM pipecat_test_gateway.assert_member(q, ch);
    RETURN QUERY SELECT m.msg_id, m.message FROM pgmq.read_with_poll(q, vt, qty, seconds) AS m;
END
$$;

CREATE FUNCTION public.bus_archive(q text, ch text, id bigint) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM pipecat_test_gateway.assert_member(q, ch);
    RETURN pgmq.delete(q, id);
END
$$;

CREATE FUNCTION public.bus_leave(q text, ch text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    DELETE FROM pipecat_test_gateway.peers WHERE queue_name = q AND channel = ch;
    IF NOT FOUND THEN RAISE EXCEPTION 'not a channel member'; END IF;
    PERFORM pgmq.drop_queue(q);
END
$$;

REVOKE ALL ON FUNCTION public.bus_join(text), public.bus_publish(text,text,jsonb),
    public.bus_subscribe(text,text,integer,integer,integer), public.bus_archive(text,text,bigint),
    public.bus_leave(text,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.bus_join(text), public.bus_publish(text,text,jsonb),
    public.bus_subscribe(text,text,integer,integer,integer), public.bus_archive(text,text,bigint),
    public.bus_leave(text,text) TO :"fixture_role";
COMMIT;

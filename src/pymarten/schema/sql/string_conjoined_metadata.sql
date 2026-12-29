CREATE TABLE IF NOT EXISTS pg_temp.mt_doc_deadletterevent (
    id                  uuid                        NOT NULL,
    data                jsonb                       NOT NULL,
    mt_last_modified    timestamp with time zone    NULL DEFAULT (transaction_timestamp()),
    mt_version          uuid                        NOT NULL DEFAULT (md5(random()::text || clock_timestamp()::text)::uuid),
    mt_dotnet_type      varchar                     NULL,
CONSTRAINT pkey_mt_doc_deadletterevent_id PRIMARY KEY (id)
);
ALTER SEQUENCE IF EXISTS pg_temp.mt_events_sequence OWNED BY NONE;
CREATE TABLE IF NOT EXISTS pg_temp.mt_streams (
    tenant_id            varchar        NOT NULL DEFAULT '*DEFAULT*',
    id                   varchar        NOT NULL,
    type                 varchar        NULL,
    version              bigint         NULL,
    timestamp            timestamptz    NOT NULL DEFAULT (now()),
    created              timestamptz    NOT NULL DEFAULT (now()),
    compacted_version    bigint         NOT NULL DEFAULT 0,
    is_archived          bool           NULL DEFAULT FALSE,
CONSTRAINT pkey_mt_streams_tenant_id_id PRIMARY KEY (tenant_id, id)
);
CREATE TABLE IF NOT EXISTS pg_temp.mt_events (
    seq_id            bigint                      NOT NULL,
    id                uuid                        NOT NULL,
    stream_id         varchar                     NULL,
    version           bigint                      NOT NULL,
    data              jsonb                       NOT NULL,
    bdata             bytea                       NULL,
    type              varchar(500)                NOT NULL,
    timestamp         timestamp with time zone    NOT NULL DEFAULT '(now())',
    tenant_id         varchar                     NULL DEFAULT '*DEFAULT*',
    mt_dotnet_type    varchar                     NULL,
    correlation_id    varchar                     NULL,
    causation_id      varchar                     NULL,
    headers           jsonb                       NULL,
    user_name         varchar                     NULL,
    is_skipped        boolean                     NULL DEFAULT FALSE,
    is_archived       bool                        NULL DEFAULT FALSE,
CONSTRAINT pkey_mt_events_seq_id PRIMARY KEY (seq_id)
);

DO $do$
BEGIN
ALTER TABLE pg_temp.mt_events
ADD CONSTRAINT fkey_mt_events_stream_id_tenant_id FOREIGN KEY(tenant_id, stream_id)
REFERENCES pg_temp.mt_streams(tenant_id, id);
EXCEPTION
    WHEN duplicate_object THEN NULL;
END
$do$;

CREATE UNIQUE INDEX pk_mt_events_stream_and_version ON pg_temp.mt_events USING btree (tenant_id, stream_id, version);
CREATE SEQUENCE pg_temp.mt_events_sequence;
CREATE TABLE IF NOT EXISTS pg_temp.mt_event_progression (
    name                         varchar                     NOT NULL,
    last_seq_id                  bigint                      NULL,
    last_updated                 timestamp with time zone    NULL DEFAULT (transaction_timestamp()),
    mode                         varchar                     NULL DEFAULT 'none',
    rebuild_threshold            bigint                      NULL DEFAULT 0,
    assigned_node                bigint                      NULL DEFAULT 0,
    heartbeat                    timestamp with time zone    NULL,
    agent_status                 varchar(20)                 NULL,
    pause_reason                 text                        NULL,
    running_on_node              integer                     NULL,
    warning_behind_threshold     bigint                      NULL,
    critical_behind_threshold    bigint                      NULL,
    failure_category             varchar(50)                 NULL,
    failure_event_sequence       bigint                      NULL,
    failure_event_type           varchar(500)                NULL,
    failure_event_tenant_id      varchar(500)                NULL,
    parked_count                 integer                     NULL,
CONSTRAINT pk_mt_event_progression PRIMARY KEY (name)
);
CREATE TABLE IF NOT EXISTS pg_temp.mt_event_projection_floors (
    name            varchar                     NOT NULL,
    tenant_id       varchar                     NOT NULL,
    floor           bigint                      NOT NULL,
    last_updated    timestamp with time zone    NULL DEFAULT (transaction_timestamp()),
CONSTRAINT pkey_mt_event_projection_floors_name_tenant_id PRIMARY KEY (name, tenant_id)
);
CREATE TABLE IF NOT EXISTS pg_temp.mt_event_range_marks (
    name            varchar                     NOT NULL,
    tenant_id       varchar                     NOT NULL,
    mark            bigint                      NOT NULL,
    last_updated    timestamp with time zone    NULL DEFAULT (transaction_timestamp()),
CONSTRAINT pkey_mt_event_range_marks_name_tenant_id PRIMARY KEY (name, tenant_id)
);
CREATE TABLE IF NOT EXISTS pg_temp.mt_rebuild_plan (
    shard_name      varchar                     NOT NULL,
    tenant_id       varchar                     NOT NULL,
    ceiling         bigint                      NOT NULL,
    total           bigint                      NOT NULL DEFAULT 0,
    completed       bigint                      NOT NULL DEFAULT 0,
    failed          bigint                      NOT NULL DEFAULT 0,
    status          varchar(20)                 NOT NULL,
    started_at      timestamp with time zone    NOT NULL DEFAULT (transaction_timestamp()),
    last_page_at    timestamp with time zone    NULL,
CONSTRAINT pk_mt_rebuild_plan PRIMARY KEY (shard_name, tenant_id)
);
CREATE TABLE IF NOT EXISTS pg_temp.mt_rebuild_queue (
    shard_name    varchar        NOT NULL,
    tenant_id     varchar        NOT NULL,
    ordinal       bigint         NOT NULL,
    stream_id     varchar        NOT NULL,
    status        varchar(20)    NOT NULL DEFAULT 'pending',
    attempts      integer        NOT NULL DEFAULT 0,
    last_error    text           NULL,
CONSTRAINT pk_mt_rebuild_queue PRIMARY KEY (shard_name, tenant_id, ordinal)
);
CREATE TABLE IF NOT EXISTS pg_temp.mt_parked_identities (
    projection_name       varchar                     NOT NULL,
    projection_version    integer                     NOT NULL,
    shard_key             varchar                     NOT NULL,
    tenant_id             varchar                     NOT NULL,
    identity              varchar                     NOT NULL,
    identity_type         varchar(20)                 NOT NULL,
    first_failing_seq     bigint                      NOT NULL,
    resume_after          bigint                      NOT NULL,
    failure_category      varchar(50)                 NOT NULL,
    exception_type        varchar                     NULL,
    exception_message     text                        NULL,
    event_type            varchar                     NULL,
    event_id              uuid                        NULL,
    failing_stream        varchar                     NULL,
    parked_at             timestamp with time zone    NOT NULL DEFAULT (transaction_timestamp()),
    replay_attempts       integer                     NOT NULL DEFAULT 0,
    last_attempt_at       timestamp with time zone    NULL,
    last_attempt_error    text                        NULL,
    requested_action      varchar(20)                 NULL,
    requested_at          timestamp with time zone    NULL,
CONSTRAINT pk_mt_parked_identities PRIMARY KEY (projection_name, projection_version, shard_key, tenant_id, identity)
);
CREATE
OR REPLACE FUNCTION pg_temp.mt_mark_event_progression(name varchar, last_encountered bigint) RETURNS VOID LANGUAGE plpgsql AS
$function$
BEGIN
INSERT INTO pg_temp.mt_event_progression (name, last_seq_id, last_updated)
VALUES (name, last_encountered, transaction_timestamp())
ON CONFLICT ON CONSTRAINT pk_mt_event_progression
    DO
UPDATE SET last_seq_id = last_encountered, last_updated = transaction_timestamp();

END;

$function$;



CREATE OR REPLACE FUNCTION pg_temp.mt_archive_stream(streamid varchar, tenantid varchar) RETURNS VOID LANGUAGE plpgsql AS
$function$
BEGIN
  update pg_temp.mt_streams set is_archived = TRUE where id = streamid  and tenant_id = tenantid;
  update pg_temp.mt_events set is_archived = TRUE where stream_id = streamid  and tenant_id = tenantid;
END;
$function$;


CREATE OR REPLACE FUNCTION pg_temp.mt_unarchive_stream(streamid varchar, tenantid varchar) RETURNS VOID LANGUAGE plpgsql AS
$function$
BEGIN
  update pg_temp.mt_streams set is_archived = FALSE where id = streamid and is_archived = TRUE  and tenant_id = tenantid;
  update pg_temp.mt_events set is_archived = FALSE where stream_id = streamid and is_archived = TRUE  and tenant_id = tenantid;
END;
$function$;


CREATE OR REPLACE FUNCTION pg_temp.mt_quick_append_events(stream varchar, stream_type varchar, tenantid varchar, event_ids uuid[], event_types varchar[], dotnet_types varchar[], bodies jsonb[], bdatas bytea[], causation_ids varchar[], correlation_ids varchar[], headers jsonb[], user_names varchar[], timestamps timestamp with time zone[], expected_version bigint DEFAULT NULL::bigint) RETURNS bigint[] AS $$
DECLARE
	event_version bigint;
	stream_is_archived boolean;
	event_type varchar;
	event_id uuid;
	body jsonb;
	index int;
	seq bigint;
    actual_tenant varchar;
    is_new_stream boolean := false;
	return_value bigint[];
BEGIN
    if expected_version IS NOT NULL then
        -- COALESCE turns the NULL we get for a brand-new stream into 0, so a
        -- FetchForWriting against a non-existent stream (which sets
        -- ExpectedVersionOnServer = 0) and a StartStream(id, version: 0) both
        -- land on the new-stream branch instead of mis-firing the guard.
        select version, is_archived into event_version, stream_is_archived from pg_temp.mt_streams where id = stream AND tenant_id = tenantid for no key update;
        if COALESCE(event_version, 0) != expected_version then
            RAISE EXCEPTION 'Stream version mismatch on ''%'': expected %, actual %', stream, expected_version, COALESCE(event_version, 0) USING ERRCODE = 'MT003';
        end if;
    else
        select version, is_archived into event_version, stream_is_archived from pg_temp.mt_streams where id = stream AND tenant_id = tenantid for no key update;
    end if;

	if event_version IS NULL then
		event_version = 0;
		is_new_stream := true;
		-- #5456 follow-up: insert the FINAL version straight away rather than 0 plus a
		-- trailing UPDATE of the row we just wrote in this same transaction. That UPDATE
		-- is a second heap tuple + WAL record per stream creation for no observable gain
		-- -- nothing outside this transaction can see the intermediate 0. The trailing
		-- UPDATE below is skipped for this branch via is_new_stream.
		insert into pg_temp.mt_streams (id, type, version, timestamp, tenant_id) values (stream, stream_type, COALESCE(array_length(event_ids, 1), 0), now(), tenantid);
    else
        if stream_is_archived then
            RAISE EXCEPTION 'Attempted to append event to archived stream with Id ''%''.', stream USING ERRCODE = 'MT001';
        end if;
        if tenantid IS NOT NULL then
            select tenant_id into actual_tenant from pg_temp.mt_streams where id = stream AND tenant_id = tenantid;
            if actual_tenant != tenantid then
                RAISE EXCEPTION 'The tenantid does not match the existing stream';
            end if;
        end if;
	end if;

	index := 1;
	-- #5062: array_length('{}', 1) is NULL in PostgreSQL, not 0, so a call with an
	-- empty event array used to return ARRAY[NULL] -- a bigint[] whose only element
	-- is NULL, which Npgsql cannot read into long[] ('Cannot read a non-nullable
	-- collection of elements because the returned array contains nulls'). COALESCE
	-- makes the empty case mean what it says: zero events appended, so the final
	-- version is the stream's current version.
	return_value := ARRAY[event_version + COALESCE(array_length(event_ids, 1), 0)];

	foreach event_id in ARRAY event_ids
	loop
        seq := nextval('pg_temp.mt_events_sequence');
		return_value := array_append(return_value, seq);

	    event_version := event_version + 1;
		event_type = event_types[index];
		body = bodies[index];

		-- #4515 / #4578 / Phase 2: bdatas[index] carries the binary payload
		-- for events opted in to binary serialization (NULL otherwise).
		-- bodies[index] is the {} JSON placeholder for those events so the
		-- existing data jsonb NOT NULL constraint stays intact.
		insert into pg_temp.mt_events
			(seq_id, id, stream_id, version, data, bdata, type, tenant_id, timestamp, mt_dotnet_type, is_archived, causation_id, correlation_id, headers, user_name)
		values
			(seq, event_id, stream, event_version, body, bdatas[index], event_type, tenantid, timestamps[index], dotnet_types[index], FALSE, causation_ids[index], correlation_ids[index], headers[index], user_names[index]);

		index := index + 1;
	end loop;

	-- A brand-new stream already carries its final version from the insert above, so the
	-- UPDATE is only needed when we appended onto a stream that already existed.
	--
	-- #5539: and only when we actually appended something. With ZERO events this was a BLIND write-back
	-- of the version read at the top of the function, and under READ COMMITTED that is a lost update: the
	-- UPDATE waits on a concurrent appender's row lock, the winner commits, the WHERE clause is
	-- re-evaluated against the new row, and `set version = <the stale value>` lands -- leaving
	-- mt_streams.version BELOW the stream's own events. Every later append then computes a version that
	-- already exists and dies on pk_mt_events_stream_and_version, forever, until the row is repaired by
	-- hand. A non-empty call cannot do this: its first INSERT collides with the winner on that same
	-- primary key and rolls the whole thing back, which is why only the empty case was exposed.
	--
	-- Two independent guards, because either alone would have been enough and the cost of both is nil:
	--   * the append count -- appending nothing has nothing to write, so the correct number of statements
	--     is zero rather than one that happens to be harmless;
	--   * greatest(), so the write-back can never LOWER a stream's version whoever calls it. An append
	--     only ever moves a version forward, so this is a no-op on every correct path and a backstop on
	--     any future caller that reads the version and then writes it back.
	if not is_new_stream and COALESCE(array_length(event_ids, 1), 0) > 0 then
		update pg_temp.mt_streams set version = greatest(version, event_version), timestamp = now() where id = stream AND tenant_id = tenantid;
	end if;

	return return_value;
END
$$ LANGUAGE plpgsql;

CREATE TABLE IF NOT EXISTS pg_temp.mt_high_water_skips (
    ending_sequence      bigint                      NOT NULL,
    tenant_id            varchar                     NOT NULL DEFAULT '',
    starting_sequence    bigint                      NOT NULL,
    timestamp            timestamp with time zone    NULL DEFAULT (transaction_timestamp()),
    reason               varchar                     NULL,
    gaps                 bigint[]                    NULL,
    closed_at            timestamp with time zone    NULL,
CONSTRAINT pkey_mt_high_water_skips_ending_sequence_tenant_id PRIMARY KEY (ending_sequence, tenant_id)
);

CREATE INDEX idx_mt_high_water_skips_open ON pg_temp.mt_high_water_skips USING btree (closed_at) WHERE (closed_at is null);
CREATE TABLE IF NOT EXISTS pg_temp.mt_high_water_late_events (
    seq_id                    bigint                      NOT NULL,
    tenant_id                 varchar                     NOT NULL,
    stream_id                 varchar                     NOT NULL,
    event_type                varchar                     NOT NULL,
    skip_starting_sequence    bigint                      NOT NULL,
    skip_ending_sequence      bigint                      NOT NULL,
    skip_reason               varchar                     NULL,
    detected_at               timestamp with time zone    NULL DEFAULT (transaction_timestamp()),
    repaired_projections      varchar[]                   NULL,
CONSTRAINT pkey_mt_high_water_late_events_seq_id_tenant_id PRIMARY KEY (seq_id, tenant_id)
);
CREATE
OR REPLACE FUNCTION pg_temp.mt_mark_progression_with_skip(shard_name varchar, ending_sequence bigint, starting_sequence bigint) RETURNS bigint AS
$$
DECLARE
    current_value bigint;
BEGIN
    select last_seq_id into current_value from pg_temp.mt_event_progression where name = shard_name;

    IF current_value is null then
        -- Bootstrap the high-water row on first invocation. Previously this branch
        -- returned 0, which left HighWaterAgent.CheckNowAsync polling forever because
        -- statistics.CurrentMark never advanced. Issue #4425.
        INSERT INTO pg_temp.mt_event_progression (name, last_seq_id, last_updated)
        VALUES (shard_name, ending_sequence, transaction_timestamp())
        ON CONFLICT ON CONSTRAINT pk_mt_event_progression
            DO UPDATE SET last_seq_id = ending_sequence, last_updated = transaction_timestamp();
        IF ending_sequence > starting_sequence THEN
            -- Idempotent: a rebuild/replay re-marks the same skip (ending_sequence is the
            -- PK). Re-recording an existing gap is a no-op. Conflict target is the PK
            -- constraint (the bare column name collides with the function parameter). #4530.
            insert into pg_temp.mt_high_water_skips (ending_sequence, starting_sequence) values (ending_sequence, starting_sequence)
                on conflict on constraint pkey_mt_high_water_skips_ending_sequence_tenant_id do nothing;
        END IF;
        return ending_sequence;
    ELSIF current_value = starting_sequence THEN
        update pg_temp.mt_event_progression SET last_seq_id = ending_sequence, last_updated = transaction_timestamp() where shard_name = name;
        insert into pg_temp.mt_high_water_skips (ending_sequence, starting_sequence) values (ending_sequence, starting_sequence)
            on conflict on constraint pkey_mt_high_water_skips_ending_sequence_tenant_id do nothing;
        return ending_sequence;
    ELSE
        return current_value;
    END IF;
END
$$
LANGUAGE plpgsql;



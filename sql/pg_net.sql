create schema if not exists net;

create domain net.http_method as text
check (
  value ilike 'get'
  or value ilike 'post'
  or value ilike 'delete'
);

-- Store pending requests. The background worker reads from here
-- API: Private
create unlogged table net.http_request_queue(
    id bigserial,
    method net.http_method not null,
    url text not null,
    headers jsonb,
    body bytea,
    timeout_milliseconds int not null
);

create or replace function net.check_worker_is_up() returns void as $$
begin
  if not exists (select pid from pg_stat_activity where backend_type ilike '%pg_net%') then
    raise exception using
      message = 'the pg_net background worker is not up'
    , detail  = 'the pg_net background worker is down due to an internal error and cannot process requests'
    , hint    = 'make sure that you didn''t modify any of pg_net internal tables';
  end if;
end
$$ language plpgsql;
comment on function net.check_worker_is_up() is 'raises an exception if the pg_net background worker is not up, otherwise it doesn''t return anything';

-- Associates a response with a request
-- API: Private
create unlogged table net._http_response(
    id bigint,
    status_code integer,
    content_type text,
    headers jsonb,
    content text,
    timed_out bool,
    error_msg text,
    created timestamptz not null default now()
);

create index on net._http_response (created);

-- Blocks until an http_request is complete
-- API: Private
create or replace function net._await_response(
    request_id bigint
)
    returns bool
    language plpgsql
as $$
declare
    rec net._http_response;
begin
    while rec is null loop
        select *
        into rec
        from net._http_response
        where id = request_id;

        if rec is null then
            -- Wait 50 ms before checking again
            perform pg_sleep(0.05);
        end if;
    end loop;

    return true;
end;
$$;


-- url encode a string
-- API: Private
create or replace function net._urlencode_string(string varchar)
    -- url encoded string
    returns text
    language 'c'
    immutable
as 'MODULE_PATHNAME';

-- API: Private
create or replace function net._encode_url_with_params_array(url text, params_array text[])
    -- url encoded string
    returns text
    language 'c'
    immutable
as 'MODULE_PATHNAME';

create or replace function net.worker_restart()
  returns bool
  language 'c'
as 'MODULE_PATHNAME';

create or replace function net.wait_until_running()
  returns void
  language 'c'
as 'MODULE_PATHNAME';
comment on function net.wait_until_running() is 'waits until the worker is running';

create or replace function net.wake()
  returns void
  language 'c'
as 'MODULE_PATHNAME';

-- Interface to make an async request
-- API: Public
create or replace function net.http_get(
    -- url for the request
    url text,
    -- key/value pairs to be url encoded and appended to the `url`
    params jsonb default '{}'::jsonb,
    -- key/values to be included in request headers
    headers jsonb default '{}'::jsonb,
    -- the maximum number of milliseconds the request may take before being cancelled
    timeout_milliseconds int default 5000
)
    -- request_id reference
    returns bigint
    language plpgsql
as $$
declare
    request_id bigint;
    params_array text[];
begin
    select coalesce(array_agg(net._urlencode_string(key) || '=' || net._urlencode_string(value)), '{}')
    into params_array
    from jsonb_each_text(params);

    -- Add to the request queue
    insert into net.http_request_queue(method, url, headers, timeout_milliseconds)
    values (
        'GET',
        net._encode_url_with_params_array(url, params_array),
        headers,
        timeout_milliseconds
    )
    returning id
    into request_id;

    perform net.wake();

    return request_id;
end
$$;

-- Interface to make an async request
-- API: Public
create or replace function net.http_post(
    -- url for the request
    url text,
    -- body of the POST request
    body jsonb default '{}'::jsonb,
    -- key/value pairs to be url encoded and appended to the `url`
    params jsonb default '{}'::jsonb,
    -- key/values to be included in request headers
    headers jsonb default '{"Content-Type": "application/json"}'::jsonb,
    -- the maximum number of milliseconds the request may take before being cancelled
    timeout_milliseconds int DEFAULT 5000
)
    -- request_id reference
    returns bigint
    language plpgsql
as $$
declare
    request_id bigint;
    params_array text[];
    content_type text;
begin

    -- Exctract the content_type from headers
    select
        header_value into content_type
    from
        jsonb_each_text(coalesce(headers, '{}'::jsonb)) r(header_name, header_value)
    where
        lower(header_name) = 'content-type'
    limit
        1;

    -- If the user provided new headers and omitted the content type
    -- add it back in automatically
    if content_type is null then
        select headers || '{"Content-Type": "application/json"}'::jsonb into headers;
    end if;

    -- Confirm that the content-type is set as "application/json"
    if content_type <> 'application/json' then
        raise exception 'Content-Type header must be "application/json"';
    end if;

    select
        coalesce(array_agg(net._urlencode_string(key) || '=' || net._urlencode_string(value)), '{}')
    into
        params_array
    from
        jsonb_each_text(params);

    -- Add to the request queue
    insert into net.http_request_queue(method, url, headers, body, timeout_milliseconds)
    values (
        'POST',
        net._encode_url_with_params_array(url, params_array),
        headers,
        convert_to(body::text, 'UTF8'),
        timeout_milliseconds
    )
    returning id
    into request_id;

    perform net.wake();

    return request_id;
end
$$;

-- Interface to make an async request
-- API: Public
create or replace function net.http_delete(
    -- url for the request
    url text,
    -- key/value pairs to be url encoded and appended to the `url`
    params jsonb default '{}'::jsonb,
    -- key/values to be included in request headers
    headers jsonb default '{}'::jsonb,
    -- the maximum number of milliseconds the request may take before being cancelled
    timeout_milliseconds int default 5000,
    -- optional body of the request
    body jsonb default NULL
)
    -- request_id reference
    returns bigint
    language plpgsql
as $$
declare
    request_id bigint;
    params_array text[];
begin
    select coalesce(array_agg(net._urlencode_string(key) || '=' || net._urlencode_string(value)), '{}')
    into params_array
    from jsonb_each_text(params);

    -- Add to the request queue
    insert into net.http_request_queue(method, url, headers, body, timeout_milliseconds)
    values (
        'DELETE',
        net._encode_url_with_params_array(url, params_array),
        headers,
        convert_to(body::text, 'UTF8'),
        timeout_milliseconds
    )
    returning id
    into request_id;

    perform net.wake();

    return request_id;
end
$$;

-- Lifecycle states of a request (all protocols)
-- API: Public
create type net.request_status as enum ('PENDING', 'SUCCESS', 'ERROR');


-- A response from an HTTP server
-- API: Public
create type net.http_response AS (
    status_code integer,
    headers jsonb,
    body text
);

-- State wrapper around responses
-- API: Public
create type net.http_response_result as (
    status net.request_status,
    message text,
    response net.http_response
);


-- Collect respones of an http request
-- API: Private
create or replace function net._http_collect_response(
    -- request_id reference
    request_id bigint,
    -- when `true`, return immediately. when `false` wait for the request to complete before returning
    async bool default true
)
    -- http response composite wrapped in a result type
    returns net.http_response_result
    language plpgsql
as $$
declare
    rec net._http_response;
    req_exists boolean;
begin

    if not async then
        perform net._await_response(request_id);
    end if;

    select *
    into rec
    from net._http_response
    where id = request_id;

    if rec is null or rec.error_msg is not null then
        -- The request is either still processing or the request_id provided does not exist

        -- TODO: request in progress is indistinguishable from request that doesn't exist

        -- No request matching request_id found
        return (
            'ERROR',
            coalesce(rec.error_msg, 'request matching request_id not found'),
            null
        )::net.http_response_result;

    end if;

    -- Return a valid, populated http_response_result
    return (
        'SUCCESS',
        'ok',
        (
            rec.status_code,
            rec.headers,
            rec.content
        )::net.http_response
    )::net.http_response_result;
end;
$$;

create or replace function net.http_collect_response(
    -- request_id reference
    request_id bigint,
    -- when `true`, return immediately. when `false` wait for the request to complete before returning
    async bool default true
)
    -- http response composite wrapped in a result type
    returns net.http_response_result
    language plpgsql
as $$
begin
  raise notice 'The net.http_collect_response function is deprecated.';
  select net._http_collect_response(request_id, async);
end;
$$;

grant usage on schema net to PUBLIC;
grant all on all sequences in schema net to PUBLIC;
grant all on all tables in schema net to PUBLIC;

create schema if not exists rag;

CREATE TYPE rag.ai_provider_enum AS ENUM (
  'OPENAI', 'HUGGINGFACE', 'ANTHROPIC', 'COHERE', 'GOOGLE', 'AZURE', 'CUSTOM'
);

CREATE TABLE rag.pg_rag_source (
  source_id SERIAL PRIMARY KEY,
  source_uri TEXT,

  -- destination table name (default: pg_rag_default_store)
  rag_index_name VARCHAR(50) NOT NULL DEFAULT 'pg_rag_default_store',

  -- Provider and Embedding model (default: OPENAI)
  ai_provider rag.ai_provider_enum NOT NULL DEFAULT 'OPENAI',
  embedding_model_params JSONB NOT NULL DEFAULT '{}',

  -- refresh frequency (in seconds)
  refresh_frequency_seconds INTEGER NOT NULL DEFAULT 3600
);

CREATE TYPE rag.pipeline_status_enum AS ENUM (
  'PENDING', 'QUEUED', 'PROCESSING', 'COMPLETED', 'FAILED', 'RETRYING'
);

CREATE TABLE rag.pg_rag_pipeline (
  pipeline_id BIGSERIAL PRIMARY KEY,
  source_id INTEGER NOT NULL REFERENCES rag.pg_rag_source(source_id),
  
  -- Current state
  status rag.pipeline_status_enum NOT NULL DEFAULT 'PENDING',
  
  -- Timing
  created_at TIMESTAMP NOT NULL DEFAULT NOW(),
  started_at TIMESTAMP,
  completed_at TIMESTAMP,


  -- embedding generation tracking
  chunks_processed INTEGER,
  embeddings_generated INTEGER,
  
  -- Metadata (captured at pipeline start, never changes)
  rag_index_name VARCHAR(50) NOT NULL,
  metadata_snapshot JSONB NOT NULL, -- Contains all config at time of execution
  
  -- Progress tracking
  current_step VARCHAR(50),
  error_message TEXT,
  retry_count INTEGER DEFAULT 0
);


-- ============================================
-- METADATA SNAPSHOT (Immutable config at execution time)
-- ============================================
-- Example of what gets stored in metadata_snapshot JSONB:
-- {
--   "document_uri": "https://...",
--   "document_type": "PDF",
--   "partition_strategy": "semantic_chunking",
--   "chunk_size": 512,
--   "overlap": 50,
--   "vector_store_name": "main_store",
--   "embedding_model": "text-embedding-3-small",
--   "processing_config": {...}
-- }

-- CREATE TABLE rag.pg_rag_pipeline_progress_stats (
--   id BIGSERIAL PRIMARY KEY,
--   pipeline_id BIGINT NOT NULL,
  
--   chunks_processed INTEGER,
--   chunks_total INTEGER,
--   embeddings_created INTEGER,
  
--   last_update TIMESTAMP NOT NULL DEFAULT NOW(),
  
--   FOREIGN KEY (pipeline_id) REFERENCES rag.pg_rag_pipeline_active(pipeline_id)
-- );

CREATE TYPE rag.pipeline_event_type_enum AS ENUM (
  'CREATED', 'QUEUED', 'STARTED', 'STEP_COMPLETED', 
  'STEP_FAILED', 'COMPLETED', 'FAILED', 'RETRIED'
);
                                
CREATE TABLE rag.pg_rag_pipeline_hist (
  id BIGSERIAL PRIMARY KEY,
  pipeline_id BIGINT NOT NULL,
  document_id INTEGER NOT NULL,
  
  event_type rag.pipeline_event_type_enum NOT NULL,
  occurred_at TIMESTAMP NOT NULL DEFAULT NOW(),
  
  -- Immutable event data
  event_data JSONB, -- Contains step details, metrics, etc.
  
  -- For tracing
  event_source VARCHAR(100) -- 'pg_cron', 'api', 'trigger', 'retry_job'
);

CREATE TABLE pg_rag_default_store (
  id SERIAL PRIMARY KEY,
  chunk_text TEXT NOT NULL,
  embeddings vector(1536) NOT NULL,
  source_id INTEGER NOT NULL,
  metadata_filters JSONB NOT NULL
);

CREATE OR REPLACE FUNCTION rag._start_processing_rag_documents()
RETURNS TRIGGER AS
$$
BEGIN

  PERFORM net.http_get(
    'http://localhost:15434/embed?source_id=' || NEW.source_id ||
    '&source_uri=' || NEW.source_uri ||
    '&rag_index_name=' || NEW.rag_index_name ||
    '&ai_provider=' || NEW.ai_provider ||
    '&chunk_embedding_kwargs=' || NEW.embedding_model_params 
  );

  RETURN NEW;

END;
$$
LANGUAGE plpgsql;

CREATE TRIGGER _pg_rag_invoke_pipeline_trigger
  AFTER INSERT ON rag.pg_rag_source
  FOR EACH ROW
  EXECUTE PROCEDURE rag._start_processing_rag_documents();

grant usage on schema rag to PUBLIC;
grant all on all sequences in schema rag to PUBLIC;
grant all on all tables in schema rag to PUBLIC;
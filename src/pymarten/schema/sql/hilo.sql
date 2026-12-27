CREATE TABLE IF NOT EXISTS public.mt_hilo (
    entity_name    varchar    NOT NULL,
    hi_value       bigint     NULL DEFAULT 0,
CONSTRAINT pkey_mt_hilo_entity_name PRIMARY KEY (entity_name)
);
CREATE OR REPLACE FUNCTION public.mt_get_next_hi(entity varchar) RETURNS bigint AS
$$
DECLARE
    next_value bigint;
BEGIN
    -- #5938: one atomic increment. Concurrent callers queue on the row lock and each one gets a hi of
    -- its own. The old read-then-compare-and-set returned -1 to every caller that overlapped another
    -- and made it retry, and under load a caller could lose every one of its attempts.
    update public.mt_hilo
    set hi_value = hi_value + 1
    where entity_name = entity
    returning hi_value into next_value;

    IF NOT FOUND THEN
        -- The first block for this entity. A concurrent first call that inserted the row before this
        -- one could see it lands on the conflict and increments instead.
        insert into public.mt_hilo (entity_name, hi_value) values (entity, 0)
        on conflict (entity_name) do update set hi_value = public.mt_hilo.hi_value + 1
        returning hi_value into next_value;
    END IF;

    return next_value;
END
$$
LANGUAGE plpgsql;

-- Names planted outside pg_catalog that the read-only guard's shadow check
-- must catch (see test_security_readonly_integration).
--   public.md5(text)        exact shadow of a catalog function
--   public.upper(integer)   a different overload of a catalog function
--   public.@@@              a user operator
--   review_helper()         defined in two schemas, with "shadow" ahead of
--                           "public" on testuser's search_path
CREATE FUNCTION public.md5(text) RETURNS text LANGUAGE sql AS $$ SELECT 'shadowed' $$;
CREATE FUNCTION public.upper(integer) RETURNS text LANGUAGE sql AS $$ SELECT 'shadowed' $$;
CREATE FUNCTION public.shadow_op(int, int) RETURNS int LANGUAGE sql AS $$ SELECT 0 $$;
CREATE OPERATOR public.@@@ (LEFTARG = int, RIGHTARG = int, FUNCTION = public.shadow_op);
CREATE SCHEMA shadow;
CREATE FUNCTION public.review_helper() RETURNS text LANGUAGE sql AS $$ SELECT 'public' $$;
CREATE FUNCTION shadow.review_helper() RETURNS text LANGUAGE sql AS $$ SELECT 'shadow' $$;
-- Functions reachable through field notation, (value).name or alias.name:
--   field_probe(text)       a plain one-argument function
--   field_default(text,int) callable with one argument through its default
--   user_secret(users)      a "computed column" on a table
--   username(users)         same name as a real column, which must win
CREATE FUNCTION public.field_probe(text) RETURNS text LANGUAGE sql AS $$ SELECT 'called' $$;
CREATE FUNCTION public.field_default(text, int DEFAULT 1) RETURNS text LANGUAGE sql AS $$ SELECT 'called' $$;
CREATE FUNCTION public.user_secret(public.users) RETURNS text LANGUAGE sql SECURITY DEFINER AS $$ SELECT 'called' $$;
CREATE FUNCTION public.username(public.users) RETURNS text LANGUAGE sql AS $$ SELECT 'called' $$;
ALTER ROLE testuser SET search_path = shadow, public;

-- Harmless computed field, callable by explicit function or field notation.
CREATE FUNCTION public.review_label(public.users) RETURNS text
    LANGUAGE sql IMMUTABLE AS $$ SELECT 'reviewed'::text $$;

-- Real columns that happen to share the names of visible routines.
CREATE VIEW public.review_columns AS SELECT 1 AS review_label, 2 AS md5;
